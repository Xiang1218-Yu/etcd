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

package v3rpc

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/etcdserver"
)

// txnExplainKV is the server-side capability required to dry-run a
// transaction. It is satisfied by *etcdserver.EtcdServer.
type txnExplainKV interface {
	TxnExplain(ctx context.Context, r *pb.TxnRequest) (*pb.TxnExplainResponse, error)
}

type kvExplainServer struct {
	hdr header
	kv  txnExplainKV
	// maxTxnOps is the max operations per txn, matching the KV server limit.
	maxTxnOps uint
	// we want compile errors if new methods are added
	pb.UnsafeKVExplainServer
}

func NewKVExplainServer(s *etcdserver.EtcdServer) pb.KVExplainServer {
	return &kvExplainServer{hdr: newHeader(s), kv: s, maxTxnOps: s.Cfg.MaxTxnOps}
}

// TxnExplain accepts the same TxnRequest as KV.Txn but evaluates it without
// applying any write, returning the condition evaluation, read/write sets,
// projected responses and permission/quota check results.
func (s *kvExplainServer) TxnExplain(ctx context.Context, r *pb.TxnRequest) (*pb.TxnExplainResponse, error) {
	if err := checkTxnRequest(r, int(s.maxTxnOps)); err != nil {
		return nil, err
	}
	// check for forbidden put/del overlaps, same as KV.Txn
	if _, _, err := checkIntervals(r.Success); err != nil {
		return nil, err
	}
	if _, _, err := checkIntervals(r.Failure); err != nil {
		return nil, err
	}

	resp, err := s.kv.TxnExplain(ctx, r)
	if err != nil {
		return nil, togRPCError(err)
	}

	s.hdr.fill(resp.Header)
	return resp, nil
}
