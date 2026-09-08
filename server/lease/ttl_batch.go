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
	"sort"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

const (
	// ExpiryGroupExpired classifies leases that have already expired and are
	// waiting to be revoked.
	ExpiryGroupExpired = "expired"
	// ExpiryGroupCritical classifies leases that expire within the critical
	// TTL threshold and need an immediate keep-alive.
	ExpiryGroupCritical = "critical"
	// ExpiryGroupWarning classifies leases that expire within the warning
	// TTL threshold.
	ExpiryGroupWarning = "warning"
	// ExpiryGroupStable classifies leases with plenty of TTL left.
	ExpiryGroupStable = "stable"
	// ExpiryGroupNotFound classifies requested lease IDs that do not exist.
	ExpiryGroupNotFound = "not_found"

	// DefaultCriticalTTLSeconds is the default remaining-TTL threshold in
	// seconds for the "critical" expiry group.
	DefaultCriticalTTLSeconds int64 = 10
	// DefaultWarningTTLSeconds is the default remaining-TTL threshold in
	// seconds for the "warning" expiry group.
	DefaultWarningTTLSeconds int64 = 60
)

// expiryGroupOrder defines the order in which expiry groups are reported,
// from the most urgent to the least urgent.
var expiryGroupOrder = []string{
	ExpiryGroupExpired,
	ExpiryGroupCritical,
	ExpiryGroupWarning,
	ExpiryGroupStable,
	ExpiryGroupNotFound,
}

// NormalizeTTLThresholds validates the expiry group thresholds. Non-positive
// values fall back to the defaults, and the warning threshold is always at
// least as large as the critical threshold.
func NormalizeTTLThresholds(criticalTTL, warningTTL int64) (int64, int64) {
	if criticalTTL <= 0 {
		criticalTTL = DefaultCriticalTTLSeconds
	}
	if warningTTL <= 0 {
		warningTTL = DefaultWarningTTLSeconds
	}
	if warningTTL < criticalTTL {
		warningTTL = criticalTTL
	}
	return criticalTTL, warningTTL
}

// ttlBatchEntry is an internal snapshot of a single lease used for sorting
// and grouping.
type ttlBatchEntry struct {
	id      LeaseID
	ttl     int64 // remaining TTL in seconds; -1 when the lease does not exist
	granted int64
	keys    int64
	group   string
}

// TTLBatch returns read-only TTL diagnostics for the given lease IDs: the
// remaining TTL, the granted TTL, the number of attached keys and the expiry
// risk group of each lease, plus a per-group summary. The diagnostics are
// sorted by remaining TTL in ascending order (expiring soonest first);
// requested lease IDs that do not exist are reported with TTL -1 in the
// "not_found" group and come last.
//
// When ids is empty, diagnostics for all existing leases are returned.
//
// Remaining TTLs are only tracked by the primary lessor, so the boolean
// result is true when the lessor is not the primary; in that case the
// returned diagnostics must not be trusted and the caller should retry
// against the current leader. TTLBatch never mutates lease state.
func (le *lessor) TTLBatch(ids []LeaseID, criticalTTL, warningTTL int64) (*pb.LeaseTimeToLiveBatchResponse, bool) {
	criticalTTL, warningTTL = NormalizeTTLThresholds(criticalTTL, warningTTL)

	le.mu.RLock()
	defer le.mu.RUnlock()

	if !le.isPrimary() {
		return nil, true
	}

	entries := make([]ttlBatchEntry, 0, len(ids))
	if len(ids) == 0 {
		for _, l := range le.leaseMap {
			entries = append(entries, leaseTTLEntry(l, criticalTTL, warningTTL))
		}
	} else {
		seen := make(map[LeaseID]struct{}, len(ids))
		for _, id := range ids {
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			if l := le.leaseMap[id]; l != nil {
				entries = append(entries, leaseTTLEntry(l, criticalTTL, warningTTL))
				continue
			}
			entries = append(entries, ttlBatchEntry{id: id, ttl: -1, group: ExpiryGroupNotFound})
		}
	}

	// Existing leases expire soonest first (ties broken by lease ID);
	// leases that do not exist come last.
	sort.SliceStable(entries, func(i, j int) bool {
		ni := entries[i].group == ExpiryGroupNotFound
		nj := entries[j].group == ExpiryGroupNotFound
		if ni != nj {
			return !ni
		}
		if entries[i].ttl != entries[j].ttl {
			return entries[i].ttl < entries[j].ttl
		}
		return entries[i].id < entries[j].id
	})

	groupIDs := make(map[string][]int64)
	groupCounts := make(map[string]int64, len(expiryGroupOrder))
	resp := &pb.LeaseTimeToLiveBatchResponse{
		Leases: make([]*pb.LeaseTTLStatus, 0, len(entries)),
		Groups: make([]*pb.LeaseTTLGroup, 0, len(expiryGroupOrder)),
	}
	for _, e := range entries {
		resp.Leases = append(resp.Leases, &pb.LeaseTTLStatus{
			ID:          int64(e.id),
			TTL:         e.ttl,
			GrantedTTL:  e.granted,
			Keys:        e.keys,
			ExpiryGroup: e.group,
		})
		groupIDs[e.group] = append(groupIDs[e.group], int64(e.id))
		groupCounts[e.group]++
	}
	for _, name := range expiryGroupOrder {
		if groupCounts[name] == 0 {
			continue
		}
		resp.Groups = append(resp.Groups, &pb.LeaseTTLGroup{
			Name:  name,
			Count: groupCounts[name],
			IDs:   groupIDs[name],
		})
	}
	return resp, false
}

// leaseTTLEntry builds the TTL diagnostic snapshot for an existing lease.
// The caller must guarantee the lease is tracked by the primary lessor.
func leaseTTLEntry(l *Lease, criticalTTL, warningTTL int64) ttlBatchEntry {
	remaining := l.Remaining()
	ttlSecs := int64(remaining.Seconds())
	group := ExpiryGroupStable
	switch {
	case remaining <= 0:
		group = ExpiryGroupExpired
		if ttlSecs < 0 {
			ttlSecs = 0
		}
	case ttlSecs <= criticalTTL:
		group = ExpiryGroupCritical
	case ttlSecs <= warningTTL:
		group = ExpiryGroupWarning
	}
	return ttlBatchEntry{
		id:      l.ID,
		ttl:     ttlSecs,
		granted: l.TTL(),
		keys:    int64(l.KeyCount()),
		group:   group,
	}
}
