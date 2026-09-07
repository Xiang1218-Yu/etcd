// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package txn

import (
	"context"
	"math"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/etcdserver/errors"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
)

// Explain evaluates the given transaction request as a dry run: it performs
// every read the transaction would perform (comparisons, range operations
// and previous key-value lookups) at a single pinned store revision, but it
// never writes anything, attaches or detaches leases, raises alarms or
// produces watch events. The returned response projects which branch the
// comparisons take, the read/write sets, the per-operation responses, the
// lease checks and the watch events a real execution at the same revision
// would observe.
//
// Note: range operations inside a write transaction normally observe the
// writes issued earlier within the same transaction. A dry run cannot apply
// those writes, so projected range responses reflect the store state at the
// pinned read revision only. Put/delete projections (revisions, previous
// key-values, affected counts and watch events) are not affected.
func Explain(ctx context.Context, lg *zap.Logger, rt *pb.TxnRequest, kv mvcc.KV, lessor lease.Lessor) (resp *pb.TxnExplainResponse, err error) {
	ctx, trace := traceutil.EnsureTrace(ctx, lg, "transaction explain")

	txnRead := kv.Read(mvcc.ConcurrentReadTxMode, trace)
	defer txnRead.End()

	st := &explainState{
		lg:       lg,
		txnRead:  txnRead,
		rv:       txnRead,
		lessor:   lessor,
		leaseSet: make(map[lease.LeaseID]int),
	}
	st.readRev = txnRead.Rev()

	// Evaluate the top-level guard. The comparison reads use the same
	// pinned read view a real transaction uses, so the branch decision
	// matches the one a real linearizable execution would make at this
	// revision.
	compareResults := make([]bool, 0, len(rt.Compare))
	for _, c := range rt.Compare {
		ok, matched := evaluateCompare(txnRead, c)
		compareResults = append(compareResults, ok)
		st.addRead(c.Key, c.RangeEnd, "compare", matched)
	}
	succeeded := allTrue(compareResults)

	responses := st.explainOps(ctx, rt, succeeded)

	writeRev := st.readRev
	if st.changesSeen > 0 {
		writeRev++
	}
	for _, w := range st.writes {
		rev := st.readRev
		if w.revBumped {
			rev = writeRev
		}
		w.op.Revision = rev
		if w.respHeader != nil {
			w.respHeader.Revision = rev
		}
	}
	for _, ev := range st.events {
		// All effective writes of a transaction commit at the same
		// revision, matching the watch event semantics of a real txn.
		if ev.Type == mvccpb.Event_PUT {
			ev.Kv.ModRevision = writeRev
			if ev.Kv.CreateRevision == 0 {
				ev.Kv.CreateRevision = writeRev
			}
		} else {
			ev.Kv.ModRevision = writeRev
		}
	}

	resp = &pb.TxnExplainResponse{
		Header:         &pb.ResponseHeader{Revision: st.readRev},
		Succeeded:      succeeded,
		CompareResults: compareResults,
		ReadRevision:   st.readRev,
		WriteRevision:  writeRev,
		ReadSet:        st.reads,
		WriteSet:       st.writeSet(),
		Responses:      responses,
		Leases:         st.leaseList(),
		WatchEvents:    st.events,
		Errors:         st.errors,
	}
	trace.AddField(
		traceutil.Field{Key: "succeeded", Value: succeeded},
		traceutil.Field{Key: "read_revision", Value: st.readRev},
		traceutil.Field{Key: "write_revision", Value: writeRev},
		traceutil.Field{Key: "read_set", Value: len(st.reads)},
		traceutil.Field{Key: "write_set", Value: len(st.writes)},
	)
	return resp, nil
}

// explainState accumulates the dry-run results while walking the taken
// branch of a (possibly nested) transaction.
type explainState struct {
	lg      *zap.Logger
	txnRead mvcc.TxnRead
	rv      mvcc.ReadView
	lessor  lease.Lessor

	readRev int64

	reads  []*pb.TxnExplainReadOp
	writes []*explainWrite
	events []*mvccpb.Event
	errors []string

	// changesSeen counts the effective writes (put operations and deleted
	// keys) already encountered while walking the taken branch in execution
	// order. It mirrors the in-transaction change counter a real write txn
	// uses to compute per-operation response revisions.
	changesSeen int

	leaseSet   map[lease.LeaseID]int // lease ID -> index in leaseOrder
	leaseOrder []*pb.TxnExplainLease
}

type explainWrite struct {
	op         *pb.TxnExplainWriteOp
	respHeader *pb.ResponseHeader
	revBumped  bool
}

func (st *explainState) addRead(key, rangeEnd []byte, source string, count int64) {
	st.reads = append(st.reads, &pb.TxnExplainReadOp{
		Key:      key,
		RangeEnd: rangeEnd,
		Source:   source,
		Count:    count,
	})
}

func (st *explainState) addError(err error) {
	if err == nil {
		return
	}
	st.errors = append(st.errors, err.Error())
}

func (st *explainState) writeSet() []*pb.TxnExplainWriteOp {
	out := make([]*pb.TxnExplainWriteOp, 0, len(st.writes))
	for _, w := range st.writes {
		out = append(out, w.op)
	}
	return out
}

// explainOps projects the responses for the branch of rt that would be
// taken (success when taken is true, failure otherwise). Nested
// transactions are evaluated recursively; their comparisons read the same
// pinned view and contribute to the read/write sets and watch events.
func (st *explainState) explainOps(ctx context.Context, rt *pb.TxnRequest, taken bool) []*pb.ResponseOp {
	reqs := rt.Failure
	if taken {
		reqs = rt.Success
	}
	resps := make([]*pb.ResponseOp, len(reqs))
	for i, req := range reqs {
		switch tv := req.Request.(type) {
		case *pb.RequestOp_RequestRange:
			resps[i] = st.explainRange(ctx, tv.RequestRange)
		case *pb.RequestOp_RequestPut:
			resps[i] = st.explainPut(ctx, tv.RequestPut, req)
		case *pb.RequestOp_RequestDeleteRange:
			resps[i] = st.explainDelete(ctx, tv.RequestDeleteRange, req)
		case *pb.RequestOp_RequestTxn:
			nestedTaken := st.evaluateNestedGuard(tv.RequestTxn)
			nestedResps := st.explainOps(ctx, tv.RequestTxn, nestedTaken)
			resps[i] = &pb.ResponseOp{Response: &pb.ResponseOp_ResponseTxn{
				ResponseTxn: &pb.TxnResponse{
					Header:    &pb.ResponseHeader{},
					Succeeded: nestedTaken,
					Responses: nestedResps,
				},
			}}
		default:
			// empty union
		}
	}
	return resps
}

// evaluateNestedGuard evaluates the comparisons of a nested transaction
// and records their reads, returning whether the nested guard holds.
func (st *explainState) evaluateNestedGuard(rt *pb.TxnRequest) bool {
	ok := true
	for _, c := range rt.Compare {
		cok, matched := evaluateCompare(st.rv, c)
		if !cok {
			ok = false
		}
		st.addRead(c.Key, c.RangeEnd, "compare", matched)
	}
	return ok
}

func (st *explainState) explainRange(ctx context.Context, r *pb.RangeRequest) *pb.ResponseOp {
	if err := checkRange(st.rv, r); err != nil {
		st.addError(err)
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{
			ResponseRange: &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: st.readRev}},
		}}
	}
	resp, err := executeRange(ctx, st.lg, st.txnRead, r, true)
	if err != nil {
		st.addError(err)
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{
			ResponseRange: &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: st.readRev}},
		}}
	}
	st.addRead(r.Key, r.RangeEnd, "range", resp.Count)
	return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: resp}}
}

func (st *explainState) explainPut(ctx context.Context, p *pb.PutRequest, reqOp *pb.RequestOp) *pb.ResponseOp {
	// Lease validation, identical to a real execution.
	leaseID := lease.LeaseID(p.Lease)
	if err := checkLease(st.lessor, p); err != nil {
		st.addError(err)
	}
	st.recordLease(leaseID)

	// Previous key-value lookup (only performed when requested by the
	// put flags), identical to getPrevKV on a real write txn.
	var prevKV *mvccpb.KeyValue
	if p.IgnoreValue || p.IgnoreLease || p.PrevKv {
		rr, err := st.rv.Range(ctx, p.Key, nil, mvcc.RangeOptions{})
		if err != nil {
			st.addError(err)
		} else {
			st.addRead(p.Key, nil, "prev_kv", int64(len(rr.KVs)))
			if len(rr.KVs) > 0 {
				prevKV = rr.KVs[0]
			}
		}
	}
	if (p.IgnoreValue || p.IgnoreLease) && prevKV == nil {
		// ignore_{lease,value} flag expects previous key-value pair
		st.addError(errors.ErrKeyNotFound)
	}

	value := p.Value
	attachedLease := leaseID
	if prevKV != nil {
		if p.IgnoreValue {
			value = prevKV.Value
		}
		if p.IgnoreLease {
			attachedLease = lease.LeaseID(prevKV.Lease)
		}
	}

	putResp := &pb.PutResponse{Header: &pb.ResponseHeader{}}
	if p.PrevKv && prevKV != nil {
		putResp.PrevKv = prevKV
	}

	// Project the key-value the put would create and the watch event a
	// real execution would emit. The revision is finalized once the whole
	// taken branch has been walked.
	createRev := int64(0)
	version := int64(1)
	var eventPrev *mvccpb.KeyValue
	if prevKV != nil {
		createRev = prevKV.CreateRevision
		version = prevKV.Version + 1
		eventPrev = cloneKV(prevKV)
	}
	projected := &mvccpb.KeyValue{
		Key:            p.Key,
		Value:          value,
		CreateRevision: createRev,
		Version:        version,
		Lease:          int64(attachedLease),
	}
	st.events = append(st.events, &mvccpb.Event{
		Type:   mvccpb.Event_PUT,
		Kv:     projected,
		PrevKv: eventPrev,
	})

	// A put always produces a new revision, even for an existing key.
	st.changesSeen++
	st.writes = append(st.writes, &explainWrite{
		op: &pb.TxnExplainWriteOp{
			Op:       reqOp,
			Affected: 1,
		},
		respHeader: putResp.Header,
		revBumped:  true,
	})
	return &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: putResp}}
}

func (st *explainState) explainDelete(ctx context.Context, dr *pb.DeleteRangeRequest, reqOp *pb.RequestOp) *pb.ResponseOp {
	end := mkGteRange(dr.RangeEnd)
	rr, err := st.rv.Range(ctx, dr.Key, end, mvcc.RangeOptions{})
	if err != nil {
		st.addError(err)
		rr = &mvcc.RangeResult{}
	}
	matched := rr.KVs
	n := int64(len(matched))
	if dr.PrevKv {
		st.addRead(dr.Key, dr.RangeEnd, "prev_kv", n)
	}

	delResp := &pb.DeleteRangeResponse{
		Header:  &pb.ResponseHeader{},
		Deleted: n,
	}
	if dr.PrevKv {
		delResp.PrevKvs = make([]*mvccpb.KeyValue, 0, len(matched))
		for _, kv := range matched {
			delResp.PrevKvs = append(delResp.PrevKvs, cloneKV(kv))
		}
	}

	// Watch events: one DELETE event per matched key, matching the
	// tombstone changes a real delete range emits.
	for _, kv := range matched {
		st.events = append(st.events, &mvccpb.Event{
			Type:   mvccpb.Event_DELETE,
			Kv:     &mvccpb.KeyValue{Key: kv.Key},
			PrevKv: cloneKV(kv),
		})
	}

	// The response revision bumps only when the delete actually removes
	// keys or follows earlier effective writes within the transaction.
	revBumped := n > 0 || st.changesSeen > 0
	st.changesSeen += int(n)
	st.writes = append(st.writes, &explainWrite{
		op: &pb.TxnExplainWriteOp{
			Op:       reqOp,
			Affected: n,
		},
		respHeader: delResp.Header,
		revBumped:  revBumped,
	})
	return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: delResp}}
}

// recordLease collects the validation information for a lease referenced
// by a put on the taken branch, deduplicated by lease ID.
func (st *explainState) recordLease(id lease.LeaseID) {
	if id == lease.NoLease {
		return
	}
	if _, ok := st.leaseSet[id]; ok {
		return
	}
	info := &pb.TxnExplainLease{LeaseId: int64(id)}
	if l := st.lessor.Lookup(id); l != nil {
		info.Exists = true
		info.Ttl = l.TTL()
		info.RemainingTtl = remainingTTLSeconds(l)
		info.Keys = int32(len(l.Keys()))
	}
	st.leaseSet[id] = len(st.leaseOrder)
	st.leaseOrder = append(st.leaseOrder, info)
}

func (st *explainState) leaseList() []*pb.TxnExplainLease {
	return st.leaseOrder
}

// remainingTTLSeconds reports the checkpointed remaining time-to-live of a
// lease in seconds. Leases without an expiry (e.g. test fakes or forever
// leases) report the granted TTL instead.
func remainingTTLSeconds(l *lease.Lease) int64 {
	remaining := l.Remaining()
	if remaining <= 0 {
		return 0
	}
	if remaining == time.Duration(math.MaxInt64) {
		return l.TTL()
	}
	return int64(math.Round(remaining.Seconds()))
}

// evaluateCompare evaluates a single compare against the read view and
// returns the result together with the number of keys the comparison read.
func evaluateCompare(rv mvcc.ReadView, c *pb.Compare) (bool, int64) {
	rr, err := rv.Range(context.TODO(), c.Key, mkGteRange(c.RangeEnd), mvcc.RangeOptions{})
	if err != nil || rr == nil {
		return false, 0
	}
	matched := int64(len(rr.KVs))
	if len(rr.KVs) == 0 {
		if c.Target == pb.Compare_VALUE {
			// Always fail if comparing a value on a key/keys that doesn't exist;
			// nil == empty string in grpc; no way to represent missing value
			return false, matched
		}
		return compareKV(c, &mvccpb.KeyValue{}), matched
	}
	for _, kv := range rr.KVs {
		if !compareKV(c, kv) {
			return false, matched
		}
	}
	return true, matched
}

func allTrue(vals []bool) bool {
	for _, v := range vals {
		if !v {
			return false
		}
	}
	return true
}

func cloneKV(kv *mvccpb.KeyValue) *mvccpb.KeyValue {
	if kv == nil {
		return nil
	}
	return proto.Clone(kv).(*mvccpb.KeyValue)
}
