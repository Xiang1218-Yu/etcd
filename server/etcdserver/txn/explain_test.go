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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/lease"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
)

// keysAt reads the keys at [key, end) from the store using a properly closed
// read transaction (an open read transaction blocks store close).
func keysAt(t *testing.T, s mvcc.KV, key, end []byte) []*mvccpb.KeyValue {
	t.Helper()
	tr := s.Read(mvcc.ConcurrentReadTxMode, traceutil.TODO())
	defer tr.End()
	rr, err := tr.Range(context.TODO(), key, end, mvcc.RangeOptions{})
	require.NoError(t, err)
	return rr.KVs
}

func TestExplainCompareBranch(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{key: []byte("foo")})
	// seed "foo"="bar" (setup writes value "b" for the key; rewrite it)
	s.Put([]byte("foo"), []byte("bar"), 0)
	revBefore := s.Rev()

	rt := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("foo"),
				TargetUnion: &pb.Compare_Value{Value: []byte("bar")},
			},
		},
		Success: []*pb.RequestOp{
			putOp("k1", "v1", 0),
		},
		Failure: []*pb.RequestOp{
			putOp("k2", "v2", 0),
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.True(t, resp.Succeeded)
	require.Equal(t, []bool{true}, resp.CompareResults)
	require.Equal(t, revBefore, resp.ReadRevision)
	require.Equal(t, revBefore+1, resp.WriteRevision)

	// success branch is projected, failure is not
	require.Len(t, resp.Responses, 1)
	require.Len(t, resp.WriteSet, 1)
	assert.Equal(t, []byte("k1"), resp.WriteSet[0].GetOp().GetRequestPut().Key)
	assert.Equal(t, int64(1), resp.WriteSet[0].Affected)
	assert.Equal(t, revBefore+1, resp.WriteSet[0].Revision)

	// compare read is reported
	require.NotEmpty(t, resp.ReadSet)
	assert.Equal(t, "compare", resp.ReadSet[0].Source)
	assert.Equal(t, []byte("foo"), resp.ReadSet[0].Key)
	assert.Equal(t, int64(1), resp.ReadSet[0].Count)

	// nothing was actually written
	assert.Equal(t, revBefore, s.Rev())
	assert.Empty(t, keysAt(t, s, []byte("k1"), nil))
}

func TestExplainFailureBranch(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{key: []byte("foo")})

	rt := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("foo"),
				TargetUnion: &pb.Compare_Value{Value: []byte("not-the-value")},
			},
		},
		Success: []*pb.RequestOp{putOp("k1", "v1", 0)},
		Failure: []*pb.RequestOp{putOp("k2", "v2", 0)},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.False(t, resp.Succeeded)
	require.Equal(t, []bool{false}, resp.CompareResults)
	require.Len(t, resp.WriteSet, 1)
	assert.Equal(t, []byte("k2"), resp.WriteSet[0].GetOp().GetRequestPut().Key)
	assert.Equal(t, s.Rev()+1, resp.WriteRevision)
}

func TestExplainRangeReadSetAndProjection(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{})
	s.Put([]byte("rng1"), []byte("v"), 0)
	s.Put([]byte("rng2"), []byte("v"), 0)
	rev := s.Rev()

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
				Key: []byte("rng1"), RangeEnd: []byte("rng3"),
			}}},
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.True(t, resp.Succeeded) // empty guard
	// read-only: no write revision bump
	assert.Equal(t, rev, resp.ReadRevision)
	assert.Equal(t, rev, resp.WriteRevision)
	assert.Empty(t, resp.WriteSet)

	// range is really executed against the pinned revision
	rr := resp.Responses[0].GetResponseRange()
	require.NotNil(t, rr)
	assert.Equal(t, int64(2), rr.Count)
	assert.Len(t, rr.Kvs, 2)

	// read set reports the range read
	var rangeReads []*pb.TxnExplainReadOp
	for _, r := range resp.ReadSet {
		if r.Source == "range" {
			rangeReads = append(rangeReads, r)
		}
	}
	require.Len(t, rangeReads, 1)
	assert.Equal(t, []byte("rng1"), rangeReads[0].Key)
	assert.Equal(t, []byte("rng3"), rangeReads[0].RangeEnd)
	assert.Equal(t, int64(2), rangeReads[0].Count)
}

func TestExplainPutProjectionAndWatchEvents(t *testing.T) {
	ctx := t.Context()
	s, lessor := setup(t, testSetup{})
	lessor.Grant(lease.LeaseID(77), 10)
	// existing key that will be overwritten
	s.Put([]byte("existing"), []byte("old"), 0)
	rev := s.Rev()

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			putOpWithPrevKv([]byte("existing"), []byte("new"), 0),
			putOp("fresh", "v", 77),
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, lessor)
	require.NoError(t, err)
	require.Len(t, resp.WatchEvents, 2)
	assert.Equal(t, rev+1, resp.WriteRevision)

	// update: version bumps, create revision preserved, prev kv returned
	updateEv := resp.WatchEvents[0]
	require.Equal(t, mvccpb.Event_PUT, updateEv.Type)
	assert.Equal(t, []byte("existing"), updateEv.Kv.Key)
	assert.Equal(t, []byte("new"), updateEv.Kv.Value)
	assert.Equal(t, rev, updateEv.Kv.CreateRevision) // created before the dry run
	assert.Equal(t, rev+1, updateEv.Kv.ModRevision)
	assert.Equal(t, int64(2), updateEv.Kv.Version)
	require.NotNil(t, updateEv.PrevKv)
	assert.Equal(t, []byte("old"), updateEv.PrevKv.Value)
	updateResp := resp.Responses[0].GetResponsePut()
	require.NotNil(t, updateResp)
	require.NotNil(t, updateResp.PrevKv)
	assert.Equal(t, []byte("old"), updateResp.PrevKv.Value)

	// create: version 1, create revision = projected write revision
	createEv := resp.WatchEvents[1]
	require.Equal(t, mvccpb.Event_PUT, createEv.Type)
	assert.Equal(t, int64(1), createEv.Kv.Version)
	assert.Equal(t, rev+1, createEv.Kv.CreateRevision)
	assert.Equal(t, int64(77), createEv.Kv.Lease)

	// prev kv lookup is in the read set
	var prevReads int
	for _, r := range resp.ReadSet {
		if r.Source == "prev_kv" {
			prevReads++
		}
	}
	assert.Equal(t, 1, prevReads)

	// lease is reported as existing
	require.Len(t, resp.Leases, 1)
	assert.Equal(t, int64(77), resp.Leases[0].LeaseId)
	assert.True(t, resp.Leases[0].Exists)
	assert.Empty(t, resp.Errors)

	// nothing was written
	assert.Equal(t, rev, s.Rev())
}

func TestExplainDeleteProjection(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{})
	s.Put([]byte("d1"), []byte("v"), 0)
	s.Put([]byte("d2"), []byte("v"), 0)
	rev := s.Rev()

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{
				Key: []byte("d1"), RangeEnd: []byte("d3"), PrevKv: true,
			}}},
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.Len(t, resp.WriteSet, 1)
	assert.Equal(t, int64(2), resp.WriteSet[0].Affected)
	assert.Equal(t, rev+1, resp.WriteSet[0].Revision)

	delResp := resp.Responses[0].GetResponseDeleteRange()
	require.NotNil(t, delResp)
	assert.Equal(t, int64(2), delResp.Deleted)
	require.Len(t, delResp.PrevKvs, 2)

	// two DELETE watch events, both at the projected revision
	var deletes int
	for _, ev := range resp.WatchEvents {
		if ev.Type == mvccpb.Event_DELETE {
			deletes++
			assert.Equal(t, rev+1, ev.Kv.ModRevision)
			require.NotNil(t, ev.PrevKv)
		}
	}
	assert.Equal(t, 2, deletes)

	// nothing was actually deleted
	assert.Len(t, keysAt(t, s, []byte("d1"), []byte("d3")), 2)
}

func TestExplainDeleteMissingDoesNotBumpRevision(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{})
	rev := s.Rev()

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{
				Key: []byte("absent"),
			}}},
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	assert.Equal(t, rev, resp.WriteRevision)
	require.Len(t, resp.WriteSet, 1)
	assert.Equal(t, int64(0), resp.WriteSet[0].Affected)
	assert.Equal(t, rev, resp.WriteSet[0].Revision)
	assert.Empty(t, resp.WatchEvents)
}

func TestExplainMissingLeaseReported(t *testing.T) {
	ctx := t.Context()
	s, lessor := setup(t, testSetup{})

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{putOp("k", "v", 404)},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, lessor)
	require.NoError(t, err)
	require.Len(t, resp.Leases, 1)
	assert.False(t, resp.Leases[0].Exists)
	assert.Equal(t, int64(404), resp.Leases[0].LeaseId)
	require.NotEmpty(t, resp.Errors)
	assert.Contains(t, resp.Errors[0], "lease not found")
}

func TestExplainNestedTransaction(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{})
	s.Put([]byte("foo"), []byte("bar"), 0)
	rev := s.Rev()

	innerFailure := &pb.TxnRequest{
		// guard fails: the key does not hold the compared value
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("foo"),
				TargetUnion: &pb.Compare_Value{Value: []byte("different")},
			},
		},
		Success: []*pb.RequestOp{putOp("inner-then", "v", 0)},
		Failure: []*pb.RequestOp{putOp("inner-else", "v", 0)},
	}
	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestTxn{RequestTxn: innerFailure}},
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.Len(t, resp.Responses, 1)
	innerResp := resp.Responses[0].GetResponseTxn()
	require.NotNil(t, innerResp)
	// empty inner guard evaluates to false -> failure branch
	assert.False(t, innerResp.Succeeded)

	// only the inner failure branch write is projected
	require.Len(t, resp.WriteSet, 1)
	assert.Equal(t, []byte("inner-else"), resp.WriteSet[0].GetOp().GetRequestPut().Key)
	assert.Equal(t, rev+1, resp.WriteRevision)
}

func TestExplainFutureRevisionRangeReportedAsError(t *testing.T) {
	ctx := t.Context()
	s, _ := setup(t, testSetup{})

	rt := &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
				Key:      []byte("foo"),
				Revision: 1000,
			}}},
		},
	}

	resp, err := Explain(ctx, zaptest.NewLogger(t), rt, s, &lease.FakeLessor{})
	require.NoError(t, err)
	require.NotEmpty(t, resp.Errors)
	assert.Contains(t, resp.Errors[0], "future revision")
	// no writes projected
	assert.Equal(t, s.Rev(), resp.WriteRevision)
}

func putOp(key, value string, leaseID int64) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
		Key:   []byte(key),
		Value: []byte(value),
		Lease: leaseID,
	}}}
}

func putOpWithPrevKv(key, value []byte, leaseID int64) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
		Key:    key,
		Value:  value,
		Lease:  leaseID,
		PrevKv: true,
	}}}
}
