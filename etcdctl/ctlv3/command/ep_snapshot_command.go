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
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"go.uber.org/zap"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/client/pkg/v3/logutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/pkg/v3/cobrautl"
)

// snapshotProbe records the sampling metadata shared by every read-only
// signal collected from an endpoint. Error is empty when the probe
// succeeded, otherwise it explains why the signal is unavailable.
type snapshotProbe struct {
	SampledAt time.Time `json:"sampledAt"`
	Revision  int64     `json:"revision,omitempty"`
	Took      string    `json:"took,omitempty"`
	Error     string    `json:"error,omitempty"`
}

// snapshotStatusResult is the status part (leader, raft progress, database
// size, ...) of an endpoint snapshot.
type snapshotStatusResult struct {
	snapshotProbe
	MemberID       string   `json:"memberID"`
	Version        string   `json:"version,omitempty"`
	StorageVersion string   `json:"storageVersion,omitempty"`
	DbSize         int64    `json:"dbSize"`
	DbSizeInUse    int64    `json:"dbSizeInUse"`
	DbSizeQuota    int64    `json:"dbSizeQuota"`
	Leader         string   `json:"leader,omitempty"`
	IsLeader       bool     `json:"isLeader"`
	IsLearner      bool     `json:"isLearner"`
	RaftTerm       uint64   `json:"raftTerm"`
	RaftIndex      uint64   `json:"raftIndex"`
	RaftAppliedIdx uint64   `json:"raftAppliedIndex"`
	RaftAppliedLag uint64   `json:"raftAppliedLag"`
	Errors         []string `json:"errors,omitempty"`

	// raw IDs kept for cross-endpoint aggregation, not serialized.
	clusterIDRaw uint64 `json:"-"`
	memberIDRaw  uint64 `json:"-"`
	leaderIDRaw  uint64 `json:"-"`
}

// snapshotHealthResult is the endpoint latency probe: a linearizable read
// that must go through consensus, mirroring the "endpoint health" check.
type snapshotHealthResult struct {
	snapshotProbe
	Healthy bool `json:"healthy"`
}

// snapshotAlarm describes a single active alarm.
type snapshotAlarm struct {
	MemberID string `json:"memberID"`
	Type     string `json:"type"`
}

// snapshotAlarmsResult is the alarm list part of an endpoint snapshot.
type snapshotAlarmsResult struct {
	snapshotProbe
	Alarms []snapshotAlarm `json:"alarms"`
}

// endpointSnapshot is the complete read-only diagnostic record for one
// endpoint. Reason is set when the endpoint cannot provide a status.
type endpointSnapshot struct {
	Endpoint  string                `json:"endpoint"`
	Available bool                  `json:"available"`
	Reason    string                `json:"reason,omitempty"`
	Status    *snapshotStatusResult `json:"status,omitempty"`
	Health    *snapshotHealthResult `json:"health,omitempty"`
	Alarms    *snapshotAlarmsResult `json:"alarms,omitempty"`
}

// clusterSnapshotSummary rolls the per-endpoint records up into counts that
// can be compared across snapshots.
type clusterSnapshotSummary struct {
	TotalEndpoints int    `json:"totalEndpoints"`
	Available      int    `json:"available"`
	Unavailable    int    `json:"unavailable"`
	Healthy        int    `json:"healthy"`
	Unhealthy      int    `json:"unhealthy"`
	AlarmCount     int    `json:"alarmCount"`
	LeaderID       string `json:"leaderID,omitempty"`
}

// clusterHealthSnapshot is the stable, serializable summary emitted by
// "etcdctl endpoint snapshot".
type clusterHealthSnapshot struct {
	ClusterID  string                 `json:"clusterID,omitempty"`
	StartedAt  time.Time              `json:"startedAt"`
	FinishedAt time.Time              `json:"finishedAt"`
	Summary    clusterSnapshotSummary `json:"summary"`
	Endpoints  []*endpointSnapshot    `json:"endpoints"`
}

// snapshotEndpointClient defines the read-only calls issued while collecting
// a snapshot. *clientv3.Client satisfies it.
type snapshotEndpointClient interface {
	Status(ctx context.Context, endpoint string) (*clientv3.StatusResponse, error)
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
	AlarmList(ctx context.Context) (*clientv3.AlarmResponse, error)
	Close() error
}

type snapshotDialer func(cfg *clientv3.Config) (snapshotEndpointClient, error)

func defaultSnapshotDialer(cfg *clientv3.Config) (snapshotEndpointClient, error) {
	return clientv3.New(*cfg)
}

func newEpSnapshotCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "snapshot",
		Short: "Prints a read-only cluster health snapshot of endpoints specified in `--endpoints` flag",
		Long: `Concurrently collects, for every endpoint, the leader, member raft
application progress, database size, active alarms and endpoint latency in a
single comparable report.

Each collected item carries its sampling revision, sampling time and, when it
cannot be fetched, the unavailability reason. The command is strictly
read-only and never changes cluster state; it does not affect the semantics
of the "endpoint status", "endpoint health" and "check" commands.`,
		Run: epSnapshotCommandFunc,
	}
}

// epSnapshotCommandFunc executes the "endpoint snapshot" command.
func epSnapshotCommandFunc(cmd *cobra.Command, _ []string) {
	lg, err := logutil.CreateDefaultZapLogger(zap.InfoLevel)
	if err != nil {
		cobrautl.ExitWithError(cobrautl.ExitError, err)
	}
	cfgSpec := clientConfigFromCmd(cmd)

	probeTimeout, err := cmd.Flags().GetDuration("command-timeout")
	if err != nil {
		cobrautl.ExitWithError(cobrautl.ExitError, err)
	}

	snap := collectClusterHealthSnapshot(cfgSpec, endpointsFromCluster(cmd), probeTimeout, lg, defaultSnapshotDialer)
	display.ClusterHealthSnapshot(snap)

	if snap.Summary.Available == 0 {
		cobrautl.ExitWithError(cobrautl.ExitError, errors.New("failed to collect cluster health snapshot: no endpoint is available"))
	}
}

// collectClusterHealthSnapshot concurrently probes every endpoint and
// finalizes the result into a stable summary. It performs read-only calls
// only and never mutates cluster state.
func collectClusterHealthSnapshot(cfgSpec *clientv3.ConfigSpec, endpoints []string, probeTimeout time.Duration, lg *zap.Logger, dial snapshotDialer) *clusterHealthSnapshot {
	if dial == nil {
		dial = defaultSnapshotDialer
	}
	snap := &clusterHealthSnapshot{StartedAt: time.Now().UTC()}

	results := make([]*endpointSnapshot, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		wg.Add(1)
		go func(i int, ep string) {
			defer wg.Done()
			results[i] = collectEndpointSnapshot(ep, cfgSpec, probeTimeout, lg, dial)
		}(i, ep)
	}
	wg.Wait()

	snap.FinishedAt = time.Now().UTC()
	snap.Endpoints = results
	finalizeClusterSnapshot(snap)
	return snap
}

// collectEndpointSnapshot gathers all read-only signals from one endpoint.
// The probes are independent: a failure of one is recorded as the item's
// unavailability reason and does not abort the others.
func collectEndpointSnapshot(ep string, cfgSpec *clientv3.ConfigSpec, probeTimeout time.Duration, lg *zap.Logger, dial snapshotDialer) *endpointSnapshot {
	snap := &endpointSnapshot{Endpoint: ep}

	clone := cfgSpec.Clone()
	clone.Endpoints = []string{ep}
	cfg, err := clientv3.NewClientConfig(clone, lg)
	if err != nil {
		snap.Reason = err.Error()
		return snap
	}
	cfg.Logger = lg.Named("client")
	cli, err := dial(cfg)
	if err != nil {
		snap.Reason = err.Error()
		return snap
	}
	defer cli.Close()

	snap.Available = true

	// The probes are independent read-only RPCs (gRPC multiplexes them on a
	// single connection); running them concurrently bounds the worst-case
	// latency at one probe timeout instead of three.
	var probeWG sync.WaitGroup
	probeWG.Add(3)
	go func() {
		defer probeWG.Done()
		snap.Status = probeEndpointStatus(cli, ep, probeTimeout)
	}()
	go func() {
		defer probeWG.Done()
		snap.Health = probeEndpointHealth(cli, probeTimeout)
	}()
	go func() {
		defer probeWG.Done()
		snap.Alarms = probeEndpointAlarms(cli, probeTimeout)
	}()
	probeWG.Wait()

	// Status is the primary availability signal: leader, raft progress and
	// database size all come from it.
	if snap.Status.Error != "" {
		snap.Available = false
		snap.Reason = snap.Status.Error
	}
	return snap
}

// probeEndpointStatus collects the Status response (leader, raft term/index/
// applied index, database size, ...) together with its sampling metadata.
func probeEndpointStatus(cli snapshotEndpointClient, ep string, timeout time.Duration) *snapshotStatusResult {
	start := time.Now().UTC()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	resp, err := cli.Status(ctx, ep)
	cancel()
	took := time.Since(start)
	if err != nil {
		return &snapshotStatusResult{snapshotProbe: snapshotProbe{
			SampledAt: start,
			Took:      took.String(),
			Error:     err.Error(),
		}}
	}

	sr := (*etcdserverpb.StatusResponse)(resp)
	hdr := sr.GetHeader()
	memberID := hdr.GetMemberId()
	leaderID := sr.GetLeader()
	r := &snapshotStatusResult{
		snapshotProbe: snapshotProbe{
			SampledAt: start,
			Revision:  hdr.GetRevision(),
			Took:      took.String(),
		},
		MemberID:       fmt.Sprintf("%x", memberID),
		Version:        sr.GetVersion(),
		StorageVersion: sr.GetStorageVersion(),
		DbSize:         sr.GetDbSize(),
		DbSizeInUse:    sr.GetDbSizeInUse(),
		DbSizeQuota:    sr.GetDbSizeQuota(),
		IsLeader:       leaderID != 0 && leaderID == memberID,
		IsLearner:      sr.GetIsLearner(),
		RaftTerm:       sr.GetRaftTerm(),
		RaftIndex:      sr.GetRaftIndex(),
		RaftAppliedIdx: sr.GetRaftAppliedIndex(),
		Errors:         sr.GetErrors(),
		clusterIDRaw:   hdr.GetClusterId(),
		memberIDRaw:    memberID,
		leaderIDRaw:    leaderID,
	}
	if leaderID != 0 {
		r.Leader = fmt.Sprintf("%x", leaderID)
	}
	return r
}

// probeEndpointHealth measures endpoint latency with a linearizable read.
// Permission denied counts as healthy because the proposal still goes
// through consensus, matching "endpoint health".
func probeEndpointHealth(cli snapshotEndpointClient, timeout time.Duration) *snapshotHealthResult {
	start := time.Now().UTC()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	resp, err := cli.Get(ctx, "health")
	cancel()
	h := &snapshotHealthResult{snapshotProbe: snapshotProbe{
		SampledAt: start,
		Took:      time.Since(start).String(),
	}}
	if err == nil || errors.Is(err, rpctypes.ErrPermissionDenied) {
		h.Healthy = true
	} else {
		h.Error = err.Error()
	}
	if resp != nil && resp.Header != nil {
		h.Revision = resp.Header.Revision
	}
	return h
}

// probeEndpointAlarms collects active alarms with their sampling metadata.
func probeEndpointAlarms(cli snapshotEndpointClient, timeout time.Duration) *snapshotAlarmsResult {
	start := time.Now().UTC()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	resp, err := cli.AlarmList(ctx)
	cancel()
	a := &snapshotAlarmsResult{
		snapshotProbe: snapshotProbe{
			SampledAt: start,
			Took:      time.Since(start).String(),
		},
		Alarms: []snapshotAlarm{},
	}
	if err != nil {
		a.Error = err.Error()
		return a
	}
	ar := (*etcdserverpb.AlarmResponse)(resp)
	if hdr := ar.GetHeader(); hdr != nil {
		a.Revision = hdr.GetRevision()
	}
	for _, m := range ar.GetAlarms() {
		a.Alarms = append(a.Alarms, snapshotAlarm{
			MemberID: fmt.Sprintf("%x", m.GetMemberID()),
			Type:     snapshotAlarmName(m.GetAlarm()),
		})
	}
	return a
}

func snapshotAlarmName(alarm etcdserverpb.AlarmType) string {
	switch alarm {
	case etcdserverpb.AlarmType_NOSPACE:
		return "NOSPACE"
	case etcdserverpb.AlarmType_CORRUPT:
		return "CORRUPT"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", int32(alarm))
	}
}

// finalizeClusterSnapshot sorts endpoints deterministically, derives the
// cluster leader from the reported leader votes, computes each member's raft
// applied-index lag and fills the summary counts.
func finalizeClusterSnapshot(snap *clusterHealthSnapshot) {
	sort.SliceStable(snap.Endpoints, func(i, j int) bool {
		return snap.Endpoints[i].Endpoint < snap.Endpoints[j].Endpoint
	})
	for _, ep := range snap.Endpoints {
		if ep.Alarms == nil {
			continue
		}
		sort.Slice(ep.Alarms.Alarms, func(i, j int) bool {
			if ep.Alarms.Alarms[i].MemberID != ep.Alarms.Alarms[j].MemberID {
				return ep.Alarms.Alarms[i].MemberID < ep.Alarms.Alarms[j].MemberID
			}
			return ep.Alarms.Alarms[i].Type < ep.Alarms.Alarms[j].Type
		})
	}

	leaderVotes := map[uint64]int{}
	var maxApplied uint64
	for _, ep := range snap.Endpoints {
		st := ep.Status
		if st == nil || st.Error != "" {
			continue
		}
		if snap.ClusterID == "" && st.clusterIDRaw != 0 {
			snap.ClusterID = fmt.Sprintf("%x", st.clusterIDRaw)
		}
		if st.leaderIDRaw != 0 {
			leaderVotes[st.leaderIDRaw]++
		}
		if st.RaftAppliedIdx > maxApplied {
			maxApplied = st.RaftAppliedIdx
		}
	}

	// Deterministic leader selection: most reported votes, ties broken by
	// the lowest member ID.
	var votedIDs []uint64
	for id := range leaderVotes {
		votedIDs = append(votedIDs, id)
	}
	sort.Slice(votedIDs, func(i, j int) bool { return votedIDs[i] < votedIDs[j] })
	var leaderID uint64
	bestVotes := 0
	for _, id := range votedIDs {
		if leaderVotes[id] > bestVotes {
			bestVotes = leaderVotes[id]
			leaderID = id
		}
	}
	if leaderID != 0 {
		snap.Summary.LeaderID = fmt.Sprintf("%x", leaderID)
	}

	for _, ep := range snap.Endpoints {
		st := ep.Status
		switch {
		case st == nil || st.Error != "":
			// client could not be built, or the status probe failed.
			snap.Summary.Unavailable++
		default:
			st.RaftAppliedLag = maxApplied - st.RaftAppliedIdx
			snap.Summary.Available++
		}

		if ep.Health != nil {
			if ep.Health.Healthy {
				snap.Summary.Healthy++
			} else {
				snap.Summary.Unhealthy++
			}
		}
		if ep.Alarms != nil {
			snap.Summary.AlarmCount += len(ep.Alarms.Alarms)
		}
	}
	snap.Summary.TotalEndpoints = len(snap.Endpoints)
}
