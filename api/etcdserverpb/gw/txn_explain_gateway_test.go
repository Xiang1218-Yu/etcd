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

package gw

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

type stubExplainServer struct {
	pb.UnimplementedKVExplainServer

	got *pb.TxnRequest
}

func (s *stubExplainServer) TxnExplain(_ context.Context, req *pb.TxnRequest) (*pb.TxnExplainResponse, error) {
	s.got = req
	return &pb.TxnExplainResponse{
		Header:         &pb.ResponseHeader{},
		Succeeded:      true,
		ReadRevision:   42,
		WriteRevision:  43,
		CompareResults: []bool{true},
		Auth:           &pb.TxnExplainCheck{Allowed: true, Detail: "permission check passed"},
		Quota:          &pb.TxnExplainCheck{Allowed: true},
	}, nil
}

// TestKVExplainGateway verifies POST /v3/kv/txn/explain is routed to the
// KVExplain service through the generated grpc-gateway handler.
func TestKVExplainGateway(t *testing.T) {
	srv := &stubExplainServer{}

	mux := runtime.NewServeMux()
	require.NoError(t, RegisterKVExplainHandlerServer(context.Background(), mux, srv))

	httpSrv := httptest.NewServer(mux)
	defer httpSrv.Close()

	resp, err := http.Post(httpSrv.URL+"/v3/kv/txn/explain", "application/json",
		bytes.NewReader([]byte(`{"success":[{"request_put":{"key":"azE=","value":"dg=="}}]}`)))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var explain pb.TxnExplainResponse
	require.NoError(t, protojson.Unmarshal(body, &explain))
	require.True(t, explain.Succeeded)
	require.Equal(t, int64(42), explain.ReadRevision)
	require.Equal(t, int64(43), explain.WriteRevision)
	require.Len(t, explain.CompareResults, 1)
	require.True(t, explain.CompareResults[0])
	require.True(t, explain.Auth.Allowed)

	// the same TxnRequest reached the service unchanged
	require.NotNil(t, srv.got)
	require.Len(t, srv.got.Success, 1)
	require.Equal(t, []byte("k1"), srv.got.Success[0].GetRequestPut().Key)
	require.Equal(t, []byte("v"), srv.got.Success[0].GetRequestPut().Value)
}
