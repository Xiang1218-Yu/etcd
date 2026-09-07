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

package integration

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	authpb "go.etcd.io/etcd/api/v3/authpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/framework/integration"
)

// TestV3TxnExplain verifies the transaction dry run projects the branch,
// read/write sets, watch events and check results without writing data.
func TestV3TxnExplain(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)

	cli := clus.RandClient()

	putResp, err := cli.Put(t.Context(), "foo", "bar")
	require.NoError(t, err)

	txnReq := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("foo"),
				TargetUnion: &pb.Compare_Value{Value: []byte("bar")},
			},
		},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
				Key: []byte("k1"), Value: []byte("v1"),
			}}},
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
				Key: []byte("foo"),
			}}},
		},
		Failure: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{
				Key: []byte("foo"),
			}}},
		},
	}

	explain, err := cli.TxnExplain(t.Context(), txnReq)
	require.NoError(t, err)

	// condition evaluation: guard holds -> success branch
	assert.True(t, explain.Succeeded)
	require.Len(t, explain.CompareResults, 1)
	assert.True(t, explain.CompareResults[0])

	// revision semantics: read at current revision, write would commit at rev+1
	assert.Equal(t, putResp.Header.Revision, explain.ReadRevision)
	assert.Equal(t, putResp.Header.Revision+1, explain.WriteRevision)

	// write set only contains the put from the success branch
	require.Len(t, explain.WriteSet, 1)
	assert.Equal(t, []byte("k1"), explain.WriteSet[0].Op.GetRequestPut().Key)
	assert.Equal(t, int64(1), explain.WriteSet[0].Affected)
	assert.Equal(t, putResp.Header.Revision+1, explain.WriteSet[0].Revision)

	// read set contains both the compare read and the range read
	sources := map[string]int{}
	for _, r := range explain.ReadSet {
		sources[r.Source]++
	}
	assert.GreaterOrEqual(t, sources["compare"], 1)
	assert.GreaterOrEqual(t, sources["range"], 1)

	// projected responses: the range is really executed against the store
	require.Len(t, explain.Responses, 2)
	rngResp := explain.Responses[1].GetResponseRange()
	require.NotNil(t, rngResp)
	require.Len(t, rngResp.Kvs, 1)
	assert.Equal(t, []byte("bar"), rngResp.Kvs[0].Value)

	// watch events: one PUT event projected at the write revision
	require.Len(t, explain.WatchEvents, 1)
	assert.Equal(t, mvccpb.Event_PUT, explain.WatchEvents[0].Type)
	assert.Equal(t, putResp.Header.Revision+1, explain.WatchEvents[0].Kv.ModRevision)

	// permission and quota checks are reported as passing
	require.NotNil(t, explain.Auth)
	assert.True(t, explain.Auth.Allowed)
	require.NotNil(t, explain.Quota)
	assert.True(t, explain.Quota.Allowed)

	// the dry run must not have written anything or advanced the revision
	getResp, err := cli.Get(t.Context(), "k1")
	require.NoError(t, err)
	assert.Equal(t, int64(0), getResp.Count)
	fooResp, err := cli.Get(t.Context(), "foo")
	require.NoError(t, err)
	assert.Equal(t, putResp.Header.Revision, fooResp.Header.Revision,
		"explain must not advance the store revision")
}

// TestV3TxnExplainFailureBranch verifies the failure branch is projected
// when the guard does not hold (delete range projection).
func TestV3TxnExplainFailureBranch(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)
	cli := clus.RandClient()

	_, err := cli.Put(t.Context(), "foo", "bar")
	require.NoError(t, err)

	txnReq := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("foo"),
				TargetUnion: &pb.Compare_Value{Value: []byte("different")},
			},
		},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("then"), Value: []byte("x")}}},
		},
		Failure: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("foo")}}},
		},
	}

	explain, err := cli.TxnExplain(t.Context(), txnReq)
	require.NoError(t, err)
	assert.False(t, explain.Succeeded)
	require.Len(t, explain.WriteSet, 1)
	assert.NotNil(t, explain.WriteSet[0].Op.GetRequestDeleteRange())
	assert.Equal(t, int64(1), explain.WriteSet[0].Affected)
	require.Len(t, explain.WatchEvents, 1)
	assert.Equal(t, mvccpb.Event_DELETE, explain.WatchEvents[0].Type)

	// nothing actually deleted
	fooResp, err := cli.Get(t.Context(), "foo")
	require.NoError(t, err)
	require.Len(t, fooResp.Kvs, 1)
}

// TestV3TxnExplainPermissionDenied verifies a permission failure is reported
// in-band in the auth check while store-derived data is withheld.
func TestV3TxnExplainPermissionDenied(t *testing.T) {
	integration.BeforeTest(t)
	clus := integration.NewCluster(t, &integration.ClusterConfig{Size: 1})
	defer clus.Terminate(t)

	authClient := pb.NewAuthClient(clus.RandClient().ActiveConnection())
	_, err := authClient.UserAdd(t.Context(), &pb.AuthUserAddRequest{Name: "root", Password: "123", Options: &authpb.UserAddOptions{NoPassword: false}})
	require.NoError(t, err)
	_, err = authClient.RoleAdd(t.Context(), &pb.AuthRoleAddRequest{Name: "root"})
	require.NoError(t, err)
	_, err = authClient.UserGrantRole(t.Context(), &pb.AuthUserGrantRoleRequest{User: "root", Role: "root"})
	require.NoError(t, err)

	_, err = authClient.UserAdd(t.Context(), &pb.AuthUserAddRequest{Name: "rw", Password: "123", Options: &authpb.UserAddOptions{NoPassword: false}})
	require.NoError(t, err)
	_, err = authClient.RoleAdd(t.Context(), &pb.AuthRoleAddRequest{Name: "rw"})
	require.NoError(t, err)
	_, err = authClient.UserGrantRole(t.Context(), &pb.AuthUserGrantRoleRequest{User: "rw", Role: "rw"})
	require.NoError(t, err)
	// rw can only read/write under prefix "allowed/"
	_, err = authClient.RoleGrantPermission(t.Context(), &pb.AuthRoleGrantPermissionRequest{
		Name: "rw",
		Perm: &authpb.Permission{
			PermType: authpb.Permission_READWRITE,
			Key:      []byte("allowed/"),
			RangeEnd: []byte(clientv3.GetPrefixRangeEnd("allowed/")),
		},
	})
	require.NoError(t, err)
	_, err = authClient.AuthEnable(t.Context(), &pb.AuthEnableRequest{})
	require.NoError(t, err)

	rwClient, err := integration.NewClient(t, clientv3.Config{
		Endpoints: clus.Client(0).Endpoints(),
		Username:  "rw",
		Password:  "123",
	})
	require.NoError(t, err)
	defer rwClient.Close()

	txnReq := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{
				Result:      pb.Compare_EQUAL,
				Target:      pb.Compare_VALUE,
				Key:         []byte("secret"),
				TargetUnion: &pb.Compare_Value{Value: []byte("x")},
			},
		},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("secret"), Value: []byte("v")}}},
		},
	}

	explain, err := rwClient.TxnExplain(t.Context(), txnReq)
	require.NoError(t, err, "permission failure must be reported in-band, not as RPC error")
	require.NotNil(t, explain.Auth)
	assert.False(t, explain.Auth.Allowed)
	assert.Equal(t, "permission denied", explain.Auth.Summary)
	// store-derived results must be withheld from a caller without permission
	assert.Empty(t, explain.Responses)
	assert.Empty(t, explain.WatchEvents)
	assert.Empty(t, explain.CompareResults)

	// root sees the request as allowed
	rootClient, err := integration.NewClient(t, clientv3.Config{
		Endpoints: clus.Client(0).Endpoints(),
		Username:  "root",
		Password:  "123",
	})
	require.NoError(t, err)
	defer rootClient.Close()

	explainRoot, err := rootClient.TxnExplain(t.Context(), txnReq)
	require.NoError(t, err)
	require.NotNil(t, explainRoot.Auth)
	assert.True(t, explainRoot.Auth.Allowed)
	// nothing was written by any of the dry runs
	secret, err := rootClient.Get(t.Context(), "secret")
	require.NoError(t, err)
	assert.Equal(t, int64(0), secret.Count)
}

