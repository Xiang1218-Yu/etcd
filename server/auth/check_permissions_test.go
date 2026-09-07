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

package auth

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"golang.org/x/crypto/bcrypt"

	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

func newCheckPermStore(t *testing.T) *authStore {
	tp, err := NewTokenProvider(zaptest.NewLogger(t), tokenTypeSimple, dummyIndexWaiter, simpleTokenTTLDefault)
	require.NoError(t, err)
	as := NewAuthStore(zaptest.NewLogger(t), newBackendMock(), tp, bcrypt.MinCost)
	t.Cleanup(func() { as.Close() })
	asImpl, ok := as.(*authStore)
	require.True(t, ok)
	return asImpl
}

func enableAuthWithRoot(t *testing.T, as *authStore) {
	require.NoError(t, enableAuthAndCreateRoot(as))
}

func TestCheckPermissionsAuthDisabled(t *testing.T) {
	as := newCheckPermStore(t)

	// With authentication disabled every simulated request is allowed, regardless
	// of the target user, following isOpPermitted()'s short-circuit.
	resp, err := as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name: "nonexistent-user",
		Checks: []*pb.PermissionCheck{
			{Key: []byte("k1"), PermType: authpb.Permission_WRITE},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	assert.True(t, resp.Results[0].Allowed)
	assert.Equal(t, pb.PermissionCheckResult_FULL, resp.Results[0].Coverage)
	assert.Empty(t, resp.Results[0].Reason)
}

func TestCheckPermissionsInvalidRequest(t *testing.T) {
	as := newCheckPermStore(t)
	enableAuthWithRoot(t, as)

	_, err := as.CheckPermissions(nil)
	assert.ErrorIs(t, err, ErrUserEmpty)

	_, err = as.CheckPermissions(&pb.AuthCheckPermissionsRequest{Name: "root"})
	assert.ErrorIs(t, err, ErrPermissionNotGiven)

	_, err = as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name:   "root",
		Checks: []*pb.PermissionCheck{{Key: nil, PermType: authpb.Permission_READ}},
	})
	assert.ErrorIs(t, err, ErrEmptyKey)

	_, err = as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name:   "root",
		Checks: []*pb.PermissionCheck{{Key: []byte("k"), PermType: authpb.Permission_Type(99)}},
	})
	assert.ErrorIs(t, err, ErrPermissionNotGiven)

	_, err = as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name:   "ghost",
		Checks: []*pb.PermissionCheck{{Key: []byte("k"), PermType: authpb.Permission_READ}},
	})
	assert.ErrorIs(t, err, ErrUserNotFound)
}

func TestCheckPermissionsRootUser(t *testing.T) {
	as := newCheckPermStore(t)
	enableAuthWithRoot(t, as)

	revBefore := as.Revision()
	resp, err := as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name: "root",
		Checks: []*pb.PermissionCheck{
			{Key: []byte("anything"), PermType: authpb.Permission_READ},
			{Key: []byte("anything"), RangeEnd: []byte{0}, PermType: authpb.Permission_WRITE},
			{Key: []byte("a"), RangeEnd: []byte("z"), PermType: authpb.Permission_READWRITE},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 3)
	for i, res := range resp.Results {
		assert.True(t, res.Allowed, "result %d should be allowed for root", i)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage, "result %d", i)
		require.Len(t, res.Matched, 1, "result %d", i)
		assert.Equal(t, rootRole, res.Matched[0].Role)
		assert.Equal(t, authpb.Permission_READWRITE, res.Matched[0].Perm.PermType)
	}
	// dry-run must not change the auth revision
	assert.Equal(t, revBefore, as.Revision())
}

func TestCheckPermissionsPointAndRange(t *testing.T) {
	as := newCheckPermStore(t)

	// reader role: READ on point "k-ro" and READ on range ["r-", "s-").
	_, err := as.RoleAdd(&pb.AuthRoleAddRequest{Name: "reader"})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "reader",
		Perm: &authpb.Permission{PermType: authpb.Permission_READ, Key: []byte("k-ro")},
	})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "reader",
		Perm: &authpb.Permission{PermType: authpb.Permission_READ, Key: []byte("r-"), RangeEnd: []byte("s-")},
	})
	require.NoError(t, err)

	// writer role: WRITE on open-ended range ["w-", 0x00).
	_, err = as.RoleAdd(&pb.AuthRoleAddRequest{Name: "writer"})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "writer",
		Perm: &authpb.Permission{PermType: authpb.Permission_WRITE, Key: []byte("w-"), RangeEnd: []byte{0}},
	})
	require.NoError(t, err)

	// rw role: READWRITE on point "k-rw".
	_, err = as.RoleAdd(&pb.AuthRoleAddRequest{Name: "rw"})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "rw",
		Perm: &authpb.Permission{PermType: authpb.Permission_READWRITE, Key: []byte("k-rw")},
	})
	require.NoError(t, err)

	for _, name := range []string{"reader-user", "writer-user", "rw-user"} {
		_, err = as.UserAdd(&pb.AuthUserAddRequest{Name: name, HashedPassword: encodePassword("p"), Options: &authpb.UserAddOptions{NoPassword: false}})
		require.NoError(t, err)
	}
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "reader-user", Role: "reader"})
	require.NoError(t, err)
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "writer-user", Role: "writer"})
	require.NoError(t, err)
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "rw-user", Role: "rw"})
	require.NoError(t, err)

	enableAuthWithRoot(t, as)

	check := func(t *testing.T, user string, c *pb.PermissionCheck) *pb.PermissionCheckResult {
		resp, err := as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
			Name:   user,
			Checks: []*pb.PermissionCheck{c},
		})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		return resp.Results[0]
	}

	t.Run("read point allowed", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("k-ro"), PermType: authpb.Permission_READ})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		require.Len(t, res.Matched, 1)
		assert.Equal(t, "reader", res.Matched[0].Role)
	})

	t.Run("write on read-only point denied", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("k-ro"), PermType: authpb.Permission_WRITE})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
		assert.Empty(t, res.Matched)
		assert.Contains(t, res.Reason, "permission denied")
	})

	t.Run("missing key denied", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("k-other"), PermType: authpb.Permission_READ})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
		assert.Empty(t, res.Matched)
	})

	t.Run("range fully covered", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("r-a"), RangeEnd: []byte("r-z"), PermType: authpb.Permission_READ})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		require.Len(t, res.Matched, 1)
		assert.Equal(t, "reader", res.Matched[0].Role)
	})

	t.Run("range partially covered denied", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("r-a"), RangeEnd: []byte("t"), PermType: authpb.Permission_READ})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_PARTIAL, res.Coverage)
		require.Len(t, res.Matched, 1)
		assert.Contains(t, res.Reason, "whole requested key range")
	})

	t.Run("write open range allowed", func(t *testing.T) {
		res := check(t, "writer-user", &pb.PermissionCheck{Key: []byte("w-a"), RangeEnd: []byte{0}, PermType: authpb.Permission_WRITE})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		require.Len(t, res.Matched, 1)
		assert.Equal(t, "writer", res.Matched[0].Role)
	})

	t.Run("write read-only range denied", func(t *testing.T) {
		res := check(t, "writer-user", &pb.PermissionCheck{Key: []byte("w-a"), PermType: authpb.Permission_READ})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
	})

	t.Run("readwrite point with readwrite grant allowed", func(t *testing.T) {
		res := check(t, "rw-user", &pb.PermissionCheck{Key: []byte("k-rw"), PermType: authpb.Permission_READWRITE})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		require.Len(t, res.Matched, 1)
		assert.Equal(t, "rw", res.Matched[0].Role)
		assert.Equal(t, authpb.Permission_READWRITE, res.Matched[0].Perm.PermType)
	})

	t.Run("readwrite with read-only grant denied", func(t *testing.T) {
		res := check(t, "reader-user", &pb.PermissionCheck{Key: []byte("k-ro"), PermType: authpb.Permission_READWRITE})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
	})
}

func TestCheckPermissionsTenantPrefix(t *testing.T) {
	as := newCheckPermStore(t)

	// tenant rule is granted on the real (prefixed) key range, as done by
	// multi-tenant setups using namespace prefixing. The range is bounded to
	// the prefix (prefix+1 upper bound, i.e. "tenantA0"), so it cannot leak
	// into other tenants' key ranges.
	_, err := as.RoleAdd(&pb.AuthRoleAddRequest{Name: "tenant-writer"})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "tenant-writer",
		Perm: &authpb.Permission{PermType: authpb.Permission_WRITE, Key: []byte("tenantA/"), RangeEnd: []byte("tenantA0")},
	})
	require.NoError(t, err)
	_, err = as.UserAdd(&pb.AuthUserAddRequest{Name: "tenant", HashedPassword: encodePassword("p"), Options: &authpb.UserAddOptions{NoPassword: false}})
	require.NoError(t, err)
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "tenant", Role: "tenant-writer"})
	require.NoError(t, err)
	enableAuthWithRoot(t, as)

	simulate := func(t *testing.T, prefix string, c *pb.PermissionCheck) *pb.PermissionCheckResult {
		resp, err := as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
			Name:         "tenant",
			TenantPrefix: []byte(prefix),
			Checks:       []*pb.PermissionCheck{c},
		})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		return resp.Results[0]
	}

	t.Run("prefixed request lands in tenant range", func(t *testing.T) {
		res := simulate(t, "tenantA/", &pb.PermissionCheck{Key: []byte("books/1"), PermType: authpb.Permission_WRITE})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		assert.Equal(t, []byte("tenantA/books/1"), res.Key)
		require.Len(t, res.Matched, 1)
		assert.Equal(t, "tenant-writer", res.Matched[0].Role)
	})

	t.Run("open-ended range edge prefixed correctly", func(t *testing.T) {
		res := simulate(t, "tenantA/", &pb.PermissionCheck{Key: []byte("books/"), RangeEnd: []byte{0}, PermType: authpb.Permission_WRITE})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		// prefix+1 edge of the open range
		assert.Equal(t, []byte("tenantA0"), res.RangeEnd)
	})

	t.Run("different tenant prefix is isolated", func(t *testing.T) {
		res := simulate(t, "tenantB/", &pb.PermissionCheck{Key: []byte("books/1"), PermType: authpb.Permission_WRITE})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
		assert.Equal(t, []byte("tenantB/books/1"), res.Key)
	})

	t.Run("no prefix cannot reach tenant rules via short key", func(t *testing.T) {
		res := simulate(t, "", &pb.PermissionCheck{Key: []byte("books/1"), PermType: authpb.Permission_WRITE})
		assert.False(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_NONE, res.Coverage)
	})

	t.Run("bounded range prefixed", func(t *testing.T) {
		res := simulate(t, "tenantA/", &pb.PermissionCheck{Key: []byte("books/a"), RangeEnd: []byte("books/z"), PermType: authpb.Permission_WRITE})
		assert.True(t, res.Allowed)
		assert.Equal(t, pb.PermissionCheckResult_FULL, res.Coverage)
		assert.Equal(t, []byte("tenantA/books/a"), res.Key)
		assert.Equal(t, []byte("tenantA/books/z"), res.RangeEnd)
	})
}

func TestCheckPermissionsBatchOrderAndKeys(t *testing.T) {
	as := newCheckPermStore(t)
	_, err := as.RoleAdd(&pb.AuthRoleAddRequest{Name: "reader"})
	require.NoError(t, err)
	_, err = as.RoleGrantPermission(&pb.AuthRoleGrantPermissionRequest{
		Name: "reader",
		Perm: &authpb.Permission{PermType: authpb.Permission_READ, Key: []byte("allowed")},
	})
	require.NoError(t, err)
	_, err = as.UserAdd(&pb.AuthUserAddRequest{Name: "u", HashedPassword: encodePassword("p"), Options: &authpb.UserAddOptions{NoPassword: false}})
	require.NoError(t, err)
	_, err = as.UserGrantRole(&pb.AuthUserGrantRoleRequest{User: "u", Role: "reader"})
	require.NoError(t, err)
	enableAuthWithRoot(t, as)

	resp, err := as.CheckPermissions(&pb.AuthCheckPermissionsRequest{
		Name: "u",
		Checks: []*pb.PermissionCheck{
			{Key: []byte("allowed"), PermType: authpb.Permission_READ},
			{Key: []byte("denied"), PermType: authpb.Permission_WRITE},
		},
	})
	require.NoError(t, err)
	require.Len(t, resp.Results, 2)
	// results preserve the request order
	assert.True(t, resp.Results[0].Allowed)
	assert.False(t, resp.Results[1].Allowed)
	assert.Equal(t, []byte("allowed"), resp.Results[0].Key)
	assert.Equal(t, []byte("denied"), resp.Results[1].Key)
}
