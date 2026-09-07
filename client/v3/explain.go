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

package clientv3

import (
	"context"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
)

type retryKVExplainClient struct {
	kc pb.KVExplainClient
}

// RetryKVExplainClient implements a KVExplainClient.
func RetryKVExplainClient(c *Client) pb.KVExplainClient {
	return &retryKVExplainClient{
		kc: pb.NewKVExplainClient(c.conn),
	}
}

// TxnExplain evaluates the transaction without applying it and returns how
// the comparisons evaluate at the latest linearizable revision, which keys
// are read and written, the projected results and watch events, and whether
// the permission/quota checks pass. It never writes data, so it is safe to
// retry like an immutable RPC.
func (rkc *retryKVExplainClient) TxnExplain(ctx context.Context, in *pb.TxnRequest, opts ...grpc.CallOption) (resp *pb.TxnExplainResponse, err error) {
	return rkc.kc.TxnExplain(ctx, in, append(opts, withRepeatablePolicy())...)
}

// TxnExplain dry-runs a transaction request: it submits the same
// TxnRequest as KV.Txn but guarantees no write is applied, and returns the
// transaction explanation (condition evaluation, read/write sets, projected
// responses, watch events and permission/quota check results).
//
// Example:
//
//	explainResp, err := cli.TxnExplain(ctx, txnRequest)
func (c *Client) TxnExplain(ctx context.Context, r *pb.TxnRequest) (*pb.TxnExplainResponse, error) {
	return RetryKVExplainClient(c).TxnExplain(ctx, r)
}
