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

package lease

import (
	"os"
	"testing"
	"time"

	"go.uber.org/zap"
)

func newTestTTLBatchLessor(t *testing.T) *lessor {
	lg := zap.NewNop()
	dir, be := NewTestBackend(t)
	t.Cleanup(func() { os.RemoveAll(dir) })
	t.Cleanup(func() { be.Close() })

	le := newLessor(lg, be, clusterLatest(), LessorConfig{MinLeaseTTL: minLeaseTTL})
	t.Cleanup(le.Stop)
	le.Promote(0)
	return le
}

func TestTTLBatchGroupsAndCounts(t *testing.T) {
	le := newTestTTLBatchLessor(t)

	critical, err := le.Grant(1, 5)
	if err != nil {
		t.Fatalf("could not grant lease 1 (%v)", err)
	}
	warning, err := le.Grant(2, 30)
	if err != nil {
		t.Fatalf("could not grant lease 2 (%v)", err)
	}
	stable, err := le.Grant(3, 300)
	if err != nil {
		t.Fatalf("could not grant lease 3 (%v)", err)
	}
	expired, err := le.Grant(4, 300)
	if err != nil {
		t.Fatalf("could not grant lease 4 (%v)", err)
	}
	// force the lease into the past so it is reported as expired
	expired.expiryMu.Lock()
	expired.expiry = time.Now().Add(-10 * time.Second)
	expired.expiryMu.Unlock()

	if err := le.Attach(critical.ID, []LeaseItem{{Key: "k1"}, {Key: "k2"}}); err != nil {
		t.Fatalf("could not attach keys (%v)", err)
	}
	if err := le.Attach(stable.ID, []LeaseItem{{Key: "k3"}}); err != nil {
		t.Fatalf("could not attach key (%v)", err)
	}

	const missingID = LeaseID(999)
	resp, notPrimary := le.TTLBatch([]LeaseID{stable.ID, warning.ID, critical.ID, expired.ID, missingID, critical.ID}, 0, 0)
	if notPrimary {
		t.Fatalf("TTLBatch reported not-primary on the primary lessor")
	}
	if resp == nil {
		t.Fatalf("TTLBatch returned nil response")
	}

	// expect 4 existing leases (duplicate collapsed) + 1 not found
	if len(resp.Leases) != 5 {
		t.Fatalf("len(leases) = %d, want 5", len(resp.Leases))
	}

	// entries must be sorted by remaining TTL ascending with not-found last
	gotOrder := make([]LeaseID, len(resp.Leases))
	groupOf := make(map[LeaseID]string)
	for i, l := range resp.Leases {
		gotOrder[i] = LeaseID(l.ID)
		groupOf[LeaseID(l.ID)] = l.ExpiryGroup
	}
	wantOrder := []LeaseID{expired.ID, critical.ID, warning.ID, stable.ID, missingID}
	for i := range wantOrder {
		if gotOrder[i] != wantOrder[i] {
			t.Fatalf("lease order = %v, want %v (soonest first, not-found last)", gotOrder, wantOrder)
		}
	}

	if groupOf[expired.ID] != ExpiryGroupExpired {
		t.Errorf("expired lease group = %q, want %q", groupOf[expired.ID], ExpiryGroupExpired)
	}
	if groupOf[critical.ID] != ExpiryGroupCritical {
		t.Errorf("critical lease group = %q, want %q", groupOf[critical.ID], ExpiryGroupCritical)
	}
	if groupOf[warning.ID] != ExpiryGroupWarning {
		t.Errorf("warning lease group = %q, want %q", groupOf[warning.ID], ExpiryGroupWarning)
	}
	if groupOf[stable.ID] != ExpiryGroupStable {
		t.Errorf("stable lease group = %q, want %q", groupOf[stable.ID], ExpiryGroupStable)
	}
	if groupOf[missingID] != ExpiryGroupNotFound {
		t.Errorf("missing lease group = %q, want %q", groupOf[missingID], ExpiryGroupNotFound)
	}

	statusByID := make(map[LeaseID]*leaseStatusStub)
	for _, l := range resp.Leases {
		statusByID[LeaseID(l.ID)] = &leaseStatusStub{ttl: l.TTL, granted: l.GrantedTTL, keys: l.Keys}
	}
	if e := statusByID[expired.ID]; e.ttl != 0 {
		t.Errorf("expired lease TTL = %d, want 0", e.ttl)
	}
	if c := statusByID[critical.ID]; c.ttl > DefaultCriticalTTLSeconds || c.ttl < 0 {
		t.Errorf("critical lease TTL = %d, want within (0, %d]", c.ttl, DefaultCriticalTTLSeconds)
	}
	if c := statusByID[critical.ID]; c.keys != 2 || c.granted != minLeaseTTL {
		t.Errorf("critical lease keys/grantedTTL = %d/%d, want 2/%d", c.keys, c.granted, minLeaseTTL)
	}
	if s := statusByID[stable.ID]; s.keys != 1 {
		t.Errorf("stable lease keys = %d, want 1", s.keys)
	}
	if nf := statusByID[missingID]; nf.ttl != -1 || nf.granted != 0 || nf.keys != 0 {
		t.Errorf("missing lease status = TTL %d granted %d keys %d, want -1/0/0", nf.ttl, nf.granted, nf.keys)
	}

	// group summary must follow the urgency order and carry correct counts
	wantGroups := []struct {
		name  string
		count int64
	}{
		{ExpiryGroupExpired, 1},
		{ExpiryGroupCritical, 1},
		{ExpiryGroupWarning, 1},
		{ExpiryGroupStable, 1},
		{ExpiryGroupNotFound, 1},
	}
	if len(resp.Groups) != len(wantGroups) {
		t.Fatalf("len(groups) = %d, want %d", len(resp.Groups), len(wantGroups))
	}
	for i, wg := range wantGroups {
		if resp.Groups[i].Name != wg.name || resp.Groups[i].Count != wg.count {
			t.Errorf("group[%d] = %s(%d), want %s(%d)", i, resp.Groups[i].Name, resp.Groups[i].Count, wg.name, wg.count)
		}
		if len(resp.Groups[i].IDs) != int(wg.count) {
			t.Errorf("group %s has %d IDs, want %d", wg.name, len(resp.Groups[i].IDs), wg.count)
		}
	}
}

func TestTTLBatchAllLeasesAndThresholds(t *testing.T) {
	le := newTestTTLBatchLessor(t)

	if _, err := le.Grant(1, 5); err != nil {
		t.Fatalf("could not grant lease 1 (%v)", err)
	}
	if _, err := le.Grant(2, 30); err != nil {
		t.Fatalf("could not grant lease 2 (%v)", err)
	}

	// empty ID list diagnoses all existing leases
	resp, notPrimary := le.TTLBatch(nil, 0, 0)
	if notPrimary {
		t.Fatalf("TTLBatch reported not-primary on the primary lessor")
	}
	if len(resp.Leases) != 2 {
		t.Fatalf("len(leases) = %d, want 2 for all-leases request", len(resp.Leases))
	}
	for _, g := range resp.Groups {
		if g.Name == ExpiryGroupNotFound {
			t.Errorf("all-leases request must not contain a not_found group, got %v", g)
		}
	}

	// custom thresholds: with a tiny critical threshold and a large warning
	// threshold, both leases fall into the warning group
	resp, _ = le.TTLBatch(nil, 1, 300)
	groupCounts := map[string]int64{}
	for _, g := range resp.Groups {
		groupCounts[g.Name] = g.Count
	}
	if groupCounts[ExpiryGroupWarning] != 2 {
		t.Errorf("warning group count = %d, want 2 with thresholds (1, 300)", groupCounts[ExpiryGroupWarning])
	}
	if _, ok := groupCounts[ExpiryGroupCritical]; ok {
		t.Errorf("critical group must be empty with thresholds (1, 300), got %d", groupCounts[ExpiryGroupCritical])
	}
}

func TestTTLBatchNotPrimary(t *testing.T) {
	le := newTestTTLBatchLessor(t)

	l, err := le.Grant(1, 300)
	if err != nil {
		t.Fatalf("could not grant lease 1 (%v)", err)
	}

	// follower/demoted lessor does not track remaining TTLs
	le.Demote()
	resp, notPrimary := le.TTLBatch([]LeaseID{l.ID}, 0, 0)
	if !notPrimary {
		t.Errorf("notPrimary = false, want true after Demote")
	}
	if resp != nil {
		t.Errorf("resp = %v, want nil when not primary", resp)
	}
}

// leaseStatusStub gives readable test access to the generated pb fields.
type leaseStatusStub struct {
	ttl     int64
	granted int64
	keys    int64
}
