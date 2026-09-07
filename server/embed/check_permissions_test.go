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

package embed

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3rpc"
)

// TestCheckPermissionsDryRun exercises the permission simulation end-to-end
// against an embedded server: it verifies authentication/authorization
// semantics, tenant prefix isolation, batch decisions and gRPC error mapping,
// and it confirms the dry-run never mutates the key-value store revision.
func TestCheckPermissionsDryRun(t *testing.T) {
	tdir := t.TempDir()
	cfg := NewConfig()
	applyTestURLConfig(cfg, newConfigTestURLs())
	cfg.Dir = tdir

	e, err := StartEtcd(cfg)
	require.NoError(t, err)
	defer e.Close()

	cli := v3client.New(e.Server)
	defer cli.Close()

	ctx := t.Context()

	// policy setup before enabling authentication
	_, err = cli.RoleAdd(ctx, "root")
	require.NoError(t, err)
	_, err = cli.UserAdd(ctx, "root", "root")
	require.NoError(t, err)
	_, err = cli.UserGrantRole(ctx, "root", "root")
	require.NoError(t, err)

	// reader: read access to the tenant-scoped book prefix
	_, err = cli.RoleAdd(ctx, "reader")
	require.NoError(t, err)
	_, err = cli.RoleGrantPermission(ctx, "reader", "tA/books/", "tA/books0", clientv3.PermissionType(authpb.Permission_READ))
	require.NoError(t, err)

	// auditor: read-write access to the secrets prefix
	_, err = cli.RoleAdd(ctx, "auditor")
	require.NoError(t, err)
	_, err = cli.RoleGrantPermission(ctx, "auditor", "secrets/", "secrets0", clientv3.PermissionType(authpb.Permission_READWRITE))
	require.NoError(t, err)

	_, err = cli.UserAdd(ctx, "bob", "bobpass")
	require.NoError(t, err)
	_, err = cli.UserGrantRole(ctx, "bob", "reader")
	require.NoError(t, err)

	_, err = cli.UserAdd(ctx, "sue", "suepass")
	require.NoError(t, err)
	_, err = cli.UserGrantRole(ctx, "sue", "auditor")
	require.NoError(t, err)

	_, err = cli.AuthEnable(ctx)
	require.NoError(t, err)

	rootResp, err := cli.Authenticate(ctx, "root", "root")
	require.NoError(t, err)
	bobResp, err := cli.Authenticate(ctx, "bob", "bobpass")
	require.NoError(t, err)
	sueResp, err := cli.Authenticate(ctx, "sue", "suepass")
	require.NoError(t, err)

	authSrv := v3rpc.NewAuthServer(e.Server)

	call := func(token string, req *pb.AuthCheckPermissionsRequest) (*pb.AuthCheckPermissionsResponse, error) {
		c := context.Background()
		if token != "" {
			c = metadata.NewIncomingContext(c, metadata.Pairs(rpctypes.TokenFieldNameGRPC, token))
		}
		return authSrv.CheckPermissions(c, req)
	}

	kvRevBefore := e.Server.KV().Rev()

	t.Run("root simulates tenant reader", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:         "bob",
			TenantPrefix: []byte("tA/"),
			Checks: []*pb.PermissionCheck{
				{Key: []byte("books/1"), PermType: authpb.Permission_READ},
				{Key: []byte("books/1"), PermType: authpb.Permission_WRITE},
				{Key: []byte("books/a"), RangeEnd: []byte("books/z"), PermType: authpb.Permission_READ},
			},
		}
		resp, err := call(rootResp.Token, req)
		require.NoError(t, err)
		require.Len(t, resp.Results, 3)

		// read point under the tenant prefix is allowed
		assert.True(t, resp.Results[0].Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, resp.Results[0].Coverage)
		assert.Equal(t, []byte("tA/books/1"), resp.Results[0].Key)
		require.Len(t, resp.Results[0].Matched, 1)
		assert.Equal(t, "reader", resp.Results[0].Matched[0].Role)
		assert.Equal(t, authpb.Permission_READ, resp.Results[0].Matched[0].Perm.PermType)

		// write point is denied: reader role only grants read
		assert.False(t, resp.Results[1].Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, resp.Results[1].Coverage)
		assert.Empty(t, resp.Results[1].Matched)
		assert.Contains(t, resp.Results[1].Reason, "permission denied")

		// bounded read range fully covered
		assert.True(t, resp.Results[2].Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, resp.Results[2].Coverage)
	})

	t.Run("tenant prefix isolation", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:         "bob",
			TenantPrefix: []byte("tB/"),
			Checks: []*pb.PermissionCheck{
				{Key: []byte("books/1"), PermType: authpb.Permission_READ},
			},
		}
		resp, err := call(rootResp.Token, req)
		require.NoError(t, err)
		assert.False(t, resp.Results[0].Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, resp.Results[0].Coverage)
		assert.Equal(t, []byte("tB/books/1"), resp.Results[0].Key)
	})

	t.Run("auditor readwrite", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name: "sue",
			Checks: []*pb.PermissionCheck{
				{Key: []byte("secrets/top"), PermType: authpb.Permission_READWRITE},
				{Key: []byte("books/1"), PermType: authpb.Permission_WRITE},
			},
		}
		resp, err := call(rootResp.Token, req)
		require.NoError(t, err)
		assert.True(t, resp.Results[0].Allowed)
		require.Len(t, resp.Results[0].Matched, 1)
		assert.Equal(t, "auditor", resp.Results[0].Matched[0].Role)
		assert.False(t, resp.Results[1].Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, resp.Results[1].Coverage)
	})

	t.Run("user may simulate itself", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "bob",
			Checks: []*pb.PermissionCheck{{Key: []byte("tA/books/1"), PermType: authpb.Permission_READ}},
		}
		resp, err := call(bobResp.Token, req)
		require.NoError(t, err)
		assert.True(t, resp.Results[0].Allowed)
	})

	t.Run("user cannot simulate another user", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "sue",
			Checks: []*pb.PermissionCheck{{Key: []byte("secrets/top"), PermType: authpb.Permission_READ}},
		}
		_, err := call(bobResp.Token, req)
		require.Error(t, err)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
	})

	t.Run("anonymous rejected", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "bob",
			Checks: []*pb.PermissionCheck{{Key: []byte("tA/books/1"), PermType: authpb.Permission_READ}},
		}
		_, err := call("", req)
		require.Error(t, err)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("unknown target user mapped to failed precondition", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "ghost",
			Checks: []*pb.PermissionCheck{{Key: []byte("k"), PermType: authpb.Permission_READ}},
		}
		_, err := call(rootResp.Token, req)
		require.Error(t, err)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	})

	t.Run("invalid token rejected", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "bob",
			Checks: []*pb.PermissionCheck{{Key: []byte("k"), PermType: authpb.Permission_READ}},
		}
		_, err := call("not-a-valid-token", req)
		require.Error(t, err)
		assert.Equal(t, codes.Unauthenticated, status.Code(err))
	})

	t.Run("empty key mapped to invalid argument", func(t *testing.T) {
		req := &pb.AuthCheckPermissionsRequest{
			Name:   "bob",
			Checks: []*pb.PermissionCheck{{Key: nil, PermType: authpb.Permission_READ}},
		}
		_, err := call(rootResp.Token, req)
		require.Error(t, err)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	// the dry-run must not mutate KV state: the reported revision equals the
	// live KV revision and did not change across the simulation calls.
	assert.Equal(t, kvRevBefore, e.Server.KV().Rev())
	hdrResp, err := call(sueResp.Token, &pb.AuthCheckPermissionsRequest{
		Name:   "sue",
		Checks: []*pb.PermissionCheck{{Key: []byte("secrets/top"), PermType: authpb.Permission_READ}},
	})
	require.NoError(t, err)
	require.NotNil(t, hdrResp.Header)
	assert.Equal(t, e.Server.KV().Rev(), hdrResp.Header.Revision)
	assert.NotZero(t, hdrResp.Header.ClusterId)
	assert.NotZero(t, hdrResp.Header.MemberId)
	assert.Equal(t, kvRevBefore, e.Server.KV().Rev())
}
