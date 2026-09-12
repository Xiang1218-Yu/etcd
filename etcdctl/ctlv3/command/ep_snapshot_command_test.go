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

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func statusResult(ep string, memberID, leaderID, clusterID, applied uint64) *endpointSnapshot {
	return &endpointSnapshot{
		Endpoint:  ep,
		Available: true,
		Status: &snapshotStatusResult{
			snapshotProbe:  snapshotProbe{Revision: 2},
			MemberID:       fmt.Sprintf("%x", memberID),
			Leader:         fmt.Sprintf("%x", leaderID),
			RaftAppliedIdx: applied,
			clusterIDRaw:   clusterID,
			memberIDRaw:    memberID,
			leaderIDRaw:    leaderID,
		},
		Health: &snapshotHealthResult{snapshotProbe: snapshotProbe{Revision: 2}, Healthy: true},
		Alarms: &snapshotAlarmsResult{Alarms: []snapshotAlarm{}},
	}
}

func TestFinalizeClusterSnapshotSortsAggregatesAndComputesLag(t *testing.T) {
	// Input order is deliberately scrambled; ep-a is the leader and the
	// furthest along, ep-d could not be reached.
	epC := statusResult("ep-c", 0x0c, 0x0a, 0xdead, 95)
	epA := statusResult("ep-a", 0x0a, 0x0a, 0xdead, 100)
	epB := statusResult("ep-b", 0x0b, 0x0a, 0xdead, 90)
	epD := &endpointSnapshot{Endpoint: "ep-d", Reason: "dial failure"}

	snap := &clusterHealthSnapshot{
		Endpoints: []*endpointSnapshot{epC, epA, epB, epD},
	}
	finalizeClusterSnapshot(snap)

	// Stable ordering by endpoint.
	require.Equal(t, []string{"ep-a", "ep-b", "ep-c", "ep-d"},
		[]string{
			snap.Endpoints[0].Endpoint,
			snap.Endpoints[1].Endpoint,
			snap.Endpoints[2].Endpoint,
			snap.Endpoints[3].Endpoint,
		})

	assert.Equal(t, "dead", snap.ClusterID)
	assert.Equal(t, "a", snap.Summary.LeaderID)

	assert.Equal(t, uint64(0), snap.Endpoints[0].Status.RaftAppliedLag)
	assert.Equal(t, uint64(10), snap.Endpoints[1].Status.RaftAppliedLag)
	assert.Equal(t, uint64(5), snap.Endpoints[2].Status.RaftAppliedLag)

	assert.Equal(t, 4, snap.Summary.TotalEndpoints)
	assert.Equal(t, 3, snap.Summary.Available)
	assert.Equal(t, 1, snap.Summary.Unavailable)
	assert.Equal(t, 3, snap.Summary.Healthy)
	assert.Equal(t, 0, snap.Summary.Unhealthy)
}

func TestFinalizeClusterSnapshotUnhealthyAndAlarmCounts(t *testing.T) {
	epA := statusResult("ep-a", 0x0a, 0x0a, 0xdead, 10)
	epB := statusResult("ep-b", 0x0b, 0x0a, 0xdead, 10)
	epB.Health = &snapshotHealthResult{
		snapshotProbe: snapshotProbe{Error: "proposal failed"},
		Healthy:       false,
	}
	epB.Alarms.Alarms = []snapshotAlarm{
		{MemberID: "b", Type: "NOSPACE"},
		{MemberID: "a", Type: "CORRUPT"},
	}

	snap := &clusterHealthSnapshot{Endpoints: []*endpointSnapshot{epB, epA}}
	finalizeClusterSnapshot(snap)

	assert.Equal(t, 1, snap.Summary.Healthy)
	assert.Equal(t, 1, snap.Summary.Unhealthy)
	assert.Equal(t, 2, snap.Summary.AlarmCount)
	// Alarms are sorted by member ID then type.
	assert.Equal(t, "a", epB.Alarms.Alarms[0].MemberID)
	assert.Equal(t, "CORRUPT", epB.Alarms.Alarms[0].Type)
}

func TestFinalizeClusterSnapshotLeaderTieBreaksDeterministically(t *testing.T) {
	epA := statusResult("ep-a", 0x02, 0x02, 1, 1)
	epB := statusResult("ep-b", 0x01, 0x01, 1, 1)

	snap := &clusterHealthSnapshot{Endpoints: []*endpointSnapshot{epA, epB}}
	finalizeClusterSnapshot(snap)

	// One vote each: the lowest member ID wins, regardless of map order.
	assert.Equal(t, "1", snap.Summary.LeaderID)
}

func TestSnapshotAlarmName(t *testing.T) {
	assert.Equal(t, "NOSPACE", snapshotAlarmName(pb.AlarmType_NOSPACE))
	assert.Equal(t, "CORRUPT", snapshotAlarmName(pb.AlarmType_CORRUPT))
	assert.Equal(t, "UNKNOWN(12)", snapshotAlarmName(pb.AlarmType(12)))
}

// fakeSnapshotServer is a minimal Maintenance + KV server used to exercise
// the concurrent collector without standing up an etcd cluster.
type fakeSnapshotServer struct {
	pb.UnimplementedMaintenanceServer
	pb.UnimplementedKVServer

	fail bool
}

func (f *fakeSnapshotServer) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	if f.fail {
		return nil, status.Error(codes.Unavailable, "status down")
	}
	return &pb.StatusResponse{
		Header:           &pb.ResponseHeader{ClusterId: 0xdead, MemberId: 0x01, Revision: 7, RaftTerm: 3},
		Version:          "4.0.0",
		StorageVersion:   "4.0.0",
		Leader:           0x01,
		RaftTerm:         3,
		RaftIndex:        55,
		RaftAppliedIndex: 50,
		DbSize:           4096,
		DbSizeInUse:      2048,
		DbSizeQuota:      1 << 30,
		IsLearner:        false,
	}, nil
}

func (f *fakeSnapshotServer) Alarm(context.Context, *pb.AlarmRequest) (*pb.AlarmResponse, error) {
	if f.fail {
		return nil, status.Error(codes.Unavailable, "alarm down")
	}
	return &pb.AlarmResponse{
		Header: &pb.ResponseHeader{ClusterId: 0xdead, MemberId: 0x01, Revision: 7},
		Alarms: []*pb.AlarmMember{{MemberID: 0x01, Alarm: pb.AlarmType_NOSPACE}},
	}, nil
}

func (f *fakeSnapshotServer) Range(context.Context, *pb.RangeRequest) (*pb.RangeResponse, error) {
	if f.fail {
		return nil, status.Error(codes.Unavailable, "range down")
	}
	return &pb.RangeResponse{Header: &pb.ResponseHeader{ClusterId: 0xdead, MemberId: 0x01, Revision: 7}}, nil
}

func startFakeSnapshotServer(t *testing.T, fail bool) (string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	fs := &fakeSnapshotServer{fail: fail}
	pb.RegisterMaintenanceServer(srv, fs)
	pb.RegisterKVServer(srv, fs)
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), srv.Stop
}

func closedAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestCollectClusterHealthSnapshot(t *testing.T) {
	goodAddr, stopGood := startFakeSnapshotServer(t, false)
	defer stopGood()
	badAddr, stopBad := startFakeSnapshotServer(t, true)
	defer stopBad()
	deadAddr := closedAddress(t)

	cfgSpec := &clientv3.ConfigSpec{
		DialTimeout: 2 * time.Second,
		Secure:      &clientv3.SecureConfig{InsecureTransport: true},
	}
	// Short probe timeout keeps the failing-endpoint retries cheap.
	snap := collectClusterHealthSnapshot(
		cfgSpec,
		[]string{deadAddr, goodAddr, badAddr},
		500*time.Millisecond,
		zaptest.NewLogger(t, zaptest.Level(zapcore.WarnLevel)),
		defaultSnapshotDialer,
	)

	// Endpoints are sorted for a stable report.
	wantOrder := []string{goodAddr, badAddr, deadAddr}
	sort.Strings(wantOrder)
	require.Len(t, snap.Endpoints, 3)
	assert.Equal(t, wantOrder, []string{
		snap.Endpoints[0].Endpoint,
		snap.Endpoints[1].Endpoint,
		snap.Endpoints[2].Endpoint,
	})

	assert.Equal(t, "dead", snap.ClusterID)
	assert.Equal(t, "1", snap.Summary.LeaderID)
	assert.Equal(t, 3, snap.Summary.TotalEndpoints)
	assert.Equal(t, 1, snap.Summary.Available)
	assert.Equal(t, 2, snap.Summary.Unavailable)
	assert.Equal(t, 1, snap.Summary.Healthy)
	assert.Equal(t, 2, snap.Summary.Unhealthy)
	assert.Equal(t, 1, snap.Summary.AlarmCount)

	byAddr := map[string]*endpointSnapshot{}
	for _, ep := range snap.Endpoints {
		byAddr[ep.Endpoint] = ep
	}

	good := byAddr[goodAddr]
	require.True(t, good.Available)
	require.NotNil(t, good.Status)
	assert.Empty(t, good.Status.Error)
	assert.Equal(t, "1", good.Status.MemberID)
	assert.Equal(t, int64(7), good.Status.Revision)
	assert.Equal(t, int64(4096), good.Status.DbSize)
	assert.True(t, good.Status.IsLeader)
	assert.False(t, good.Status.IsLearner)
	assert.Equal(t, uint64(3), good.Status.RaftTerm)
	assert.Equal(t, uint64(55), good.Status.RaftIndex)
	assert.Equal(t, uint64(50), good.Status.RaftAppliedIdx)
	assert.Equal(t, uint64(0), good.Status.RaftAppliedLag)
	require.NotNil(t, good.Health)
	assert.True(t, good.Health.Healthy)
	assert.Empty(t, good.Health.Error)
	assert.Equal(t, int64(7), good.Health.Revision)
	require.NotNil(t, good.Alarms)
	require.Len(t, good.Alarms.Alarms, 1)
	assert.Equal(t, "NOSPACE", good.Alarms.Alarms[0].Type)
	assert.Equal(t, "1", good.Alarms.Alarms[0].MemberID)

	for _, addr := range []string{badAddr, deadAddr} {
		ep := byAddr[addr]
		assert.Falsef(t, ep.Available, "%s should be unavailable", addr)
		assert.NotEmptyf(t, ep.Reason, "%s must carry an unavailability reason", addr)
		require.NotNilf(t, ep.Status, "%s status probe must be present", addr)
		assert.NotEmptyf(t, ep.Status.Error, "%s status error", addr)
		require.NotNilf(t, ep.Health, "%s health probe must be present", addr)
		assert.Falsef(t, ep.Health.Healthy, "%s should be unhealthy", addr)
	}
}

func TestClusterSnapshotJSONIsStableAndComplete(t *testing.T) {
	epA := statusResult("ep-a", 0x0a, 0x0a, 0xdead, 10)
	snap := &clusterHealthSnapshot{
		StartedAt:  time.Unix(1, 0).UTC(),
		FinishedAt: time.Unix(2, 0).UTC(),
		Endpoints:  []*endpointSnapshot{epA},
	}
	finalizeClusterSnapshot(snap)

	var buf bytes.Buffer
	p := &jsonPrinter{writer: &buf}
	p.ClusterHealthSnapshot(snap)

	first := buf.String()
	// Re-marshal directly to prove the shape is deterministic and valid JSON.
	buf.Reset()
	printJSONTo(&buf, snap)
	second := buf.String()
	assert.JSONEq(t, first, second)

	var decoded clusterHealthSnapshot
	require.NoError(t, json.Unmarshal([]byte(first), &decoded))
	assert.Equal(t, "dead", decoded.ClusterID)
	assert.Equal(t, "a", decoded.Summary.LeaderID)
	require.Len(t, decoded.Endpoints, 1)
	assert.Equal(t, "ep-a", decoded.Endpoints[0].Endpoint)
	assert.True(t, decoded.Endpoints[0].Available)
	require.NotNil(t, decoded.Endpoints[0].Status)
	assert.Equal(t, "a", decoded.Endpoints[0].Status.MemberID)
	assert.Equal(t, int64(2), decoded.Endpoints[0].Status.Revision)
}

func TestMakeClusterSnapshotTable(t *testing.T) {
	epA := statusResult("ep-a", 0x0a, 0x0a, 0xdead, 10)
	epA.Alarms.Alarms = []snapshotAlarm{{MemberID: "a", Type: "NOSPACE"}}
	epB := &endpointSnapshot{Endpoint: "ep-b", Reason: "dial failure"}

	snap := &clusterHealthSnapshot{Endpoints: []*endpointSnapshot{epB, epA}}
	finalizeClusterSnapshot(snap)
	hdr, rows := makeClusterSnapshotTable(snap)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.Lenf(t, row, len(hdr), "every row must have one cell per header")
	}

	assert.Equal(t, "ep-a", rows[0][0])
	assert.Equal(t, "true", rows[0][1]) // available
	assert.Equal(t, "true", rows[0][2]) // healthy
	assert.Equal(t, "a", rows[0][5])    // member ID
	assert.Equal(t, "a:NOSPACE", rows[0][15])
	assert.Equal(t, "ep-b", rows[1][0])
	assert.Equal(t, "false", rows[1][1])
	assert.Equal(t, "n/a", rows[1][2]) // no health probe
	assert.Equal(t, "n/a", rows[1][5]) // no status
	assert.Equal(t, "dial failure", rows[1][16])
}
