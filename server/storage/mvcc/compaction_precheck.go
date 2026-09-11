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

package mvcc

import (
	"fmt"
	"sort"
)

// CompactionDependencySource identifies the kind of consumer that depends on
// the event history.
type CompactionDependencySource int

const (
	CompactionDepUnknown CompactionDependencySource = 0
	// CompactionDepWatch is an active watch consuming historical events.
	CompactionDepWatch CompactionDependencySource = 1
	// CompactionDepTxnRead is an in-flight read transaction (Range/Txn).
	CompactionDepTxnRead CompactionDependencySource = 2
	// CompactionDepLinearizableRead is a client waiting for a linearizable
	// read acknowledgement.
	CompactionDepLinearizableRead CompactionDependencySource = 3
)

func (s CompactionDependencySource) String() string {
	switch s {
	case CompactionDepWatch:
		return "watch"
	case CompactionDepTxnRead:
		return "txn-read"
	case CompactionDepLinearizableRead:
		return "linearizable-read"
	default:
		return "unknown"
	}
}

// CompactionRiskLevel describes the risk of the planned compaction for a
// single dependency.
type CompactionRiskLevel int

const (
	CompactionRiskUnknown CompactionRiskLevel = 0
	// CompactionRiskNone means no dependency is affected.
	CompactionRiskNone CompactionRiskLevel = 1
	CompactionRiskLow  CompactionRiskLevel = 2
	// CompactionRiskMedium means the consumer is catching up on history or
	// the compaction has to wait for the consumer to finish.
	CompactionRiskMedium CompactionRiskLevel = 3
	// CompactionRiskHigh means compacting up to the planned revision would
	// disrupt the consumer (e.g. a watch receives a compaction response).
	CompactionRiskHigh CompactionRiskLevel = 4
)

func (l CompactionRiskLevel) String() string {
	switch l {
	case CompactionRiskNone:
		return "NONE"
	case CompactionRiskLow:
		return "LOW"
	case CompactionRiskMedium:
		return "MEDIUM"
	case CompactionRiskHigh:
		return "HIGH"
	default:
		return "UNKNOWN"
	}
}

// CompactionDependency describes a single active consumer that depends on
// the event history.
type CompactionDependency struct {
	// Source is the kind of the depending consumer.
	Source CompactionDependencySource
	// Risk is the assessed risk for the planned compaction revision.
	Risk CompactionRiskLevel
	// Revision is the oldest revision the consumer still depends on.
	Revision int64
	// WatchID is set for watch dependencies.
	WatchID int64
	// Key and RangeEnd identify the watched range; empty for other sources.
	Key      []byte
	RangeEnd []byte
	// Blocked is true when compacting up to the planned revision would
	// disrupt this consumer.
	Blocked bool
	// Detail carries a human-readable description of the dependency.
	Detail string
}

// CompactionPrecheckReport is a read-only snapshot of who depends on the
// event history.
type CompactionPrecheckReport struct {
	// CurrentRevision is the store revision at check time.
	CurrentRevision int64
	// CompactedRevision is the last finished compaction revision; -1 if the
	// store has never been compacted.
	CompactedRevision int64
	// PlannedRevision is the revision the check was asked to evaluate.
	PlannedRevision int64
	// SafeRevision is the largest revision the history can be compacted to
	// without disrupting any active consumer.
	SafeRevision int64
	// MaxRisk is the highest risk observed across all dependencies.
	MaxRisk CompactionRiskLevel
	// Dependencies lists the active consumers depending on the history.
	Dependencies []CompactionDependency
}

// AddDependency records an additional dependency and refreshes the maximum
// risk and the safe revision. It allows upper layers (e.g. the etcd server)
// to append dependencies that are not tracked by the mvcc store itself,
// such as pending linearizable reads.
func (r *CompactionPrecheckReport) AddDependency(d CompactionDependency) {
	r.Dependencies = append(r.Dependencies, d)
	if d.Risk > r.MaxRisk {
		r.MaxRisk = d.Risk
	}
	if d.Revision > 0 && d.Revision < r.SafeRevision {
		r.SafeRevision = d.Revision
	}
	if r.SafeRevision <= r.CompactedRevision {
		r.SafeRevision = r.CompactedRevision
	}
}

// readTxnInfo describes an open read transaction tracked for the precheck.
type readTxnInfo struct {
	rev        int64
	concurrent bool
}

// CompactionPrecheck evaluates the impact of compacting up to plannedRev.
// plannedRev of zero means evaluating a compaction up to the current
// revision. It is strictly read-only: it never compacts and never modifies
// any watch or transaction.
func (s *watchableStore) CompactionPrecheck(plannedRev int64) (*CompactionPrecheckReport, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.store.revMu.RLock()
	currentRev, compactMainRev := s.store.currentRev, s.store.compactMainRev
	s.store.revMu.RUnlock()

	if plannedRev == 0 {
		plannedRev = currentRev
	}
	if plannedRev > currentRev {
		return nil, ErrFutureRev
	}
	if plannedRev <= compactMainRev {
		return nil, ErrCompacted
	}

	r := &CompactionPrecheckReport{
		CurrentRevision:   currentRev,
		CompactedRevision: compactMainRev,
		PlannedRevision:   plannedRev,
		SafeRevision:      currentRev,
		MaxRisk:           CompactionRiskNone,
	}

	// Synced watchers only need future events, so they never block the
	// planned revision. They are reported with LOW risk so operators still
	// see all active watches.
	for w := range s.synced.watchers {
		r.AddDependency(watcherCompactionDependency(w, "synced", plannedRev))
	}
	for w := range s.unsynced.watchers {
		r.AddDependency(watcherCompactionDependency(w, "unsynced", plannedRev))
	}
	// Victims are watchers with a full client channel that still need
	// historical events; they may be present in several victim batches.
	seen := make(map[*watcher]struct{})
	for _, batch := range s.victims {
		for w := range batch {
			if _, ok := seen[w]; ok {
				continue
			}
			seen[w] = struct{}{}
			r.AddDependency(watcherCompactionDependency(w, "send-blocked", plannedRev))
		}
	}

	// Open read transactions hold an MVCC snapshot at their revision.
	// Compaction takes the store write lock and has to wait for them.
	s.store.activeReadTxnsMu.Lock()
	txns := make([]readTxnInfo, 0, len(s.store.activeReadTxns))
	for _, info := range s.store.activeReadTxns {
		txns = append(txns, info)
	}
	s.store.activeReadTxnsMu.Unlock()
	for _, info := range txns {
		blocked := info.rev < plannedRev
		risk := CompactionRiskLow
		detail := fmt.Sprintf("in-flight %s read transaction at revision %d reads a revision newer than the planned compaction revision",
			readTxnMode(info.concurrent), info.rev)
		if blocked {
			// The open transaction itself completes safely because compaction
			// waits for all open read transactions, but any new read at this
			// revision after the compaction would return ErrCompacted.
			risk = CompactionRiskMedium
			detail = fmt.Sprintf("in-flight %s read transaction at revision %d depends on history that would be compacted; compaction waits for it to finish",
				readTxnMode(info.concurrent), info.rev)
		}
		r.AddDependency(CompactionDependency{
			Source:   CompactionDepTxnRead,
			Risk:     risk,
			Revision: info.rev,
			Blocked:  blocked,
			Detail:   detail,
		})
	}

	sortDependencies(r.Dependencies)
	return r, nil
}

func readTxnMode(concurrent bool) string {
	if concurrent {
		return "concurrent"
	}
	return "shared-buffer"
}

// watcherCompactionDependency builds a dependency entry for an active
// watcher. Compaction at revision P cancels watchers whose minRev is
// strictly less than P (the same condition watcherGroup.chooseAll uses to
// send a compacted watch response).
func watcherCompactionDependency(w *watcher, state string, plannedRev int64) CompactionDependency {
	blocked := w.minRev < plannedRev
	risk := CompactionRiskLow
	switch {
	case blocked:
		// Compaction strictly above minRev cancels the watcher with a
		// compacted watch response, no matter which group it is in.
		risk = CompactionRiskHigh
	case state != "synced":
		// Lagging but not yet beyond the planned revision: it still needs
		// history that a larger compaction would remove.
		risk = CompactionRiskMedium
	}

	detail := fmt.Sprintf("%s watcher (id=%d) needs events from revision %d (started at revision %d)",
		state, w.id, w.minRev, w.startRev)
	if blocked {
		detail = fmt.Sprintf("%s watcher (id=%d) lags at revision %d and would receive a compaction response and have to re-establish the watch",
			state, w.id, w.minRev)
	}

	return CompactionDependency{
		Source:   CompactionDepWatch,
		Risk:     risk,
		Revision: w.minRev,
		WatchID:  int64(w.id),
		Key:      append([]byte(nil), w.key...),
		RangeEnd: append([]byte(nil), w.end...),
		Blocked:  blocked,
		Detail:   detail,
	}
}

// SortDependencies orders the dependencies for deterministic reporting.
func (r *CompactionPrecheckReport) SortDependencies() {
	sortDependencies(r.Dependencies)
}

func sortDependencies(deps []CompactionDependency) {
	sort.Slice(deps, func(i, j int) bool {
		if deps[i].Source != deps[j].Source {
			return deps[i].Source < deps[j].Source
		}
		if deps[i].Revision != deps[j].Revision {
			return deps[i].Revision < deps[j].Revision
		}
		if string(deps[i].Key) != string(deps[j].Key) {
			return string(deps[i].Key) < string(deps[j].Key)
		}
		return deps[i].WatchID < deps[j].WatchID
	})
}

func (s *store) trackReadTxn(tr *storeTxnRead, info readTxnInfo) {
	s.activeReadTxnsMu.Lock()
	if s.activeReadTxns == nil {
		s.activeReadTxns = make(map[*storeTxnRead]readTxnInfo)
	}
	s.activeReadTxns[tr] = info
	s.activeReadTxnsMu.Unlock()
}

func (s *store) untrackReadTxn(tr *storeTxnRead) {
	s.activeReadTxnsMu.Lock()
	delete(s.activeReadTxns, tr)
	s.activeReadTxnsMu.Unlock()
}
