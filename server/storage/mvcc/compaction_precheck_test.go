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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/pkg/v3/traceutil"
	"go.etcd.io/etcd/server/v3/lease"
	betesting "go.etcd.io/etcd/server/v3/storage/backend/testing"
)

func newPrecheckStore(t *testing.T) (*watchableStore, func()) {
	t.Helper()
	b, _ := betesting.NewDefaultTmpBackend(t)
	s := newWatchableStore(zaptest.NewLogger(t), b, &lease.FakeLessor{}, StoreConfig{})
	return s, func() {
		_ = s.Close()
		_ = b.Close()
	}
}

func countDeps(deps []CompactionDependency, source CompactionDependencySource, risk CompactionRiskLevel) int {
	count := 0
	for _, d := range deps {
		if d.Source == source && d.Risk == risk {
			count++
		}
	}
	return count
}

func TestCompactionPrecheckEmptyStore(t *testing.T) {
	s, cleanup := newPrecheckStore(t)
	defer cleanup()

	report, err := s.CompactionPrecheck(0)
	require.NoError(t, err)
	assert.Equal(t, int64(1), report.CurrentRevision)
	assert.Equal(t, int64(-1), report.CompactedRevision)
	assert.Equal(t, int64(1), report.PlannedRevision)
	assert.Equal(t, int64(1), report.SafeRevision)
	assert.Equal(t, CompactionRiskNone, report.MaxRisk)
	assert.Empty(t, report.Dependencies)
}

func TestCompactionPrecheckWatchersAndTxns(t *testing.T) {
	s, cleanup := newPrecheckStore(t)
	defer cleanup()

	for i := 0; i < 5; i++ {
		s.Put([]byte("foo"), []byte("bar"), lease.NoLease)
	}
	// current revision is now 6

	// Historical watcher still consuming old events: minRev=2.
	histCh := make(chan WatchResponse, 10)
	_, cancelHist := s.watch([]byte("foo"), nil, 2, WatchID(1), histCh)
	defer cancelHist()

	// Range watcher with start revision 4.
	rngCh := make(chan WatchResponse, 10)
	_, cancelRange := s.watch([]byte("a"), []byte("z"), 4, WatchID(2), rngCh)
	defer cancelRange()

	// Synced watcher: minRev becomes currentRev+1.
	syncCh := make(chan WatchResponse, 10)
	_, cancelSync := s.watch([]byte("foo"), nil, 0, WatchID(3), syncCh)
	defer cancelSync()

	// Open two read transactions, one is tracked and must be unregistered on End.
	trOpen := s.Read(ConcurrentReadTxMode, traceutil.TODO())
	s.Read(SharedBufReadTxMode, traceutil.TODO()).End()

	report, err := s.CompactionPrecheck(6)
	require.NoError(t, err)

	assert.Equal(t, int64(6), report.CurrentRevision)
	assert.Equal(t, int64(6), report.PlannedRevision)
	// Both historical watchers (minRev 2 and 4) are below the planned revision.
	assert.Equal(t, 2, countDeps(report.Dependencies, CompactionDepWatch, CompactionRiskHigh))
	assert.Equal(t, 1, countDeps(report.Dependencies, CompactionDepWatch, CompactionRiskLow))
	// the open txn reads at revision 6, which is the planned revision itself
	assert.Equal(t, 1, countDeps(report.Dependencies, CompactionDepTxnRead, CompactionRiskLow))
	assert.Equal(t, CompactionRiskHigh, report.MaxRisk)
	// Safe revision is pinned by the slowest watcher (minRev=2).
	assert.Equal(t, int64(2), report.SafeRevision)

	var histDep *CompactionDependency
	for i := range report.Dependencies {
		d := report.Dependencies[i]
		if d.Source == CompactionDepWatch && d.WatchID == 1 {
			histDep = &report.Dependencies[i]
		}
	}
	require.NotNil(t, histDep)
	assert.True(t, histDep.Blocked)
	assert.Equal(t, int64(2), histDep.Revision)
	assert.Equal(t, []byte("foo"), histDep.Key)
	assert.Empty(t, histDep.RangeEnd)

	// Ending the read transaction removes its dependency.
	trOpen.End()
	report, err = s.CompactionPrecheck(6)
	require.NoError(t, err)
	// only the three watchers remain after the read txn ended
	assert.Equal(t, 3, len(report.Dependencies))
	assert.Equal(t, 0, countDeps(report.Dependencies, CompactionDepTxnRead, CompactionRiskLow))
	assert.Equal(t, int64(2), report.SafeRevision)

	// Planning a revision below all pinned watchers is safe.
	report, err = s.CompactionPrecheck(2)
	require.NoError(t, err)
	assert.Equal(t, int64(2), report.PlannedRevision)
	assert.Equal(t, 0, countDeps(report.Dependencies, CompactionDepWatch, CompactionRiskHigh))
	assert.Equal(t, 2, countDeps(report.Dependencies, CompactionDepWatch, CompactionRiskMedium))
	assert.Equal(t, int64(2), report.SafeRevision)
}

func TestCompactionPrecheckFutureAndCompactedRevision(t *testing.T) {
	s, cleanup := newPrecheckStore(t)
	defer cleanup()

	s.Put([]byte("foo"), []byte("bar"), lease.NoLease)
	curRev := s.Rev()

	_, err := s.CompactionPrecheck(curRev + 10)
	require.ErrorIs(t, err, ErrFutureRev)

	ch, err := s.Compact(traceutil.TODO(), curRev)
	require.NoError(t, err)
	<-ch
	// compactMainRev is advanced synchronously before the async compaction job
	_, err = s.CompactionPrecheck(curRev)
	require.ErrorIs(t, err, ErrCompacted)

	// Put one more revision; precheck(0) evaluates compaction to the new head,
	// which is the only safe revision after the previous compaction.
	s.Put([]byte("foo"), []byte("baz"), lease.NoLease)
	report, err := s.CompactionPrecheck(0)
	require.NoError(t, err)
	assert.Equal(t, curRev, report.CompactedRevision)
	assert.Equal(t, curRev+1, report.PlannedRevision)
	assert.Equal(t, curRev+1, report.SafeRevision)
}

func TestCompactionPrecheckVictimWatcher(t *testing.T) {
	s, cleanup := newPrecheckStore(t)
	defer cleanup()

	s.Put([]byte("vfoo"), []byte("v"), lease.NoLease)
	curRev := s.Rev()

	// Unbuffered channel so notify() cannot deliver and turns the watcher
	// into a victim.
	ch := make(chan WatchResponse)
	_, cancel := s.watch([]byte("vfoo"), nil, 0, WatchID(7), ch)
	defer cancel()

	s.notify(curRev+1, []*mvccpb.Event{{
		Type: mvccpb.Event_PUT,
		Kv:   &mvccpb.KeyValue{Key: []byte("vfoo"), ModRevision: curRev + 1},
	}})

	s.mu.RLock()
	victims := len(s.victims)
	s.mu.RUnlock()
	require.Equal(t, 1, victims)

	report, err := s.CompactionPrecheck(0)
	require.NoError(t, err)
	var found bool
	for _, d := range report.Dependencies {
		if d.Source == CompactionDepWatch && d.WatchID == 7 {
			found = true
			assert.Contains(t, d.Detail, "send-blocked")
		}
	}
	assert.True(t, found)
}
