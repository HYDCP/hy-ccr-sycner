// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License
package ccr

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func TestBuildJobLagEntries(t *testing.T) {
	computed := &Job{Name: "a_computed"}
	computed.errStats.recordSuccess(time.UnixMilli(2_000), 0)
	computed.errStats.recordFailure(xerror.Errorf(xerror.RPC, "connect fe timeout"), false, time.UnixMilli(5_000))
	computed.errStats.recordFailure(xerror.Errorf(xerror.RPC, "connect fe timeout"), false, time.UnixMilli(8_000))
	computed.binlogGap.mark(41, time.UnixMilli(4_000))

	caughtUp := &Job{Name: "b_caught_up"}
	caughtUp.errStats.recordFailure(xerror.Panicf(xerror.Normal, "%s", strings.Repeat("错", 300)), true, time.UnixMilli(6_000))

	caughtUpNoLastTs := &Job{Name: "b_caught_up_no_last_ts"}

	neverComputed := &Job{Name: "c_never_computed"}
	notCollected := &Job{Name: "d_not_collected"}
	notCollected.errStats.recordSuccess(time.UnixMilli(9_500), 0)
	deleted := &Job{Name: "e_deleted"}
	deleted.isDeleted.Store(true)

	snapshot := &JobLagSnapshot{GeneratedAt: 9_000, Jobs: map[string]JobLag{
		// The latest round failed, so the lag is the last computed one plus the error.
		"a_computed": {
			Lag:                   7,
			NextCommitSeq:         43,
			NextBinlogTimestampMs: 1_000,
			LastBinlogTimestampMs: 2_500,
			CommitSeq:             42,
			ComputedAt:            3_000,
			Error:                 "rpc get bin log failed",
		},
		// FE reports no next binlog as -1 (or 0): no next timestamp, next_commit_seq is explicitly 0,
		// while last_binlog_timestamp_ms is emitted when > 0.
		"b_caught_up": {
			Lag:                   0,
			NextCommitSeq:         0,
			NextBinlogTimestampMs: -1,
			LastBinlogTimestampMs: 8_500,
			CommitSeq:             99,
			ComputedAt:            9_000,
		},
		// FE reports last_binlog_timestamp == -1: last_binlog_timestamp_ms is omitted,
		// while next_commit_seq is still explicitly 0 because ComputedAt != 0.
		"b_caught_up_no_last_ts": {
			Lag:                   0,
			NextCommitSeq:         0,
			NextBinlogTimestampMs: -1,
			LastBinlogTimestampMs: -1,
			CommitSeq:             100,
			ComputedAt:            9_000,
		},
		"c_never_computed": {Error: "get binlog lag failed, status: BINLOG_NOT_FOUND_DB"},
		"e_deleted":        {Lag: 1, NextCommitSeq: 2, LastBinlogTimestampMs: 8_000, ComputedAt: 9_000},
	}}

	entries := BuildJobLagEntries([]*Job{computed, caughtUp, caughtUpNoLastTs, neverComputed, notCollected, deleted}, snapshot)
	data, err := json.Marshal(entries)
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"name":"a_computed","lag":7,"next_commit_seq":43,"next_binlog_timestamp_ms":1000,"last_binlog_timestamp_ms":2500,"commit_seq":42,"computed_at":3000,
		 "lag_error":"rpc get bin log failed",
		 "last_error_category":"rpc","last_error_at":8000,"first_failure_at":5000,"consecutive_failures":2,
		 "last_success_at":2000,"last_error":"[rpc] connect fe timeout",
		 "panicked":false,"binlog_gap_suspected":true},
		{"name":"b_caught_up","lag":0,"next_commit_seq":0,"next_binlog_timestamp_ms":null,"last_binlog_timestamp_ms":8500,"commit_seq":99,"computed_at":9000,
		 "last_error_category":"normal","last_error_at":6000,"first_failure_at":6000,"consecutive_failures":1,
		 "last_error":"[normal] `+strings.Repeat("错", 191)+`",
		 "panicked":true,"binlog_gap_suspected":false},
		{"name":"b_caught_up_no_last_ts","lag":0,"next_commit_seq":0,"next_binlog_timestamp_ms":null,"commit_seq":100,"computed_at":9000,
		 "consecutive_failures":0,"panicked":false,"binlog_gap_suspected":false},
		{"name":"c_never_computed","lag":null,"next_binlog_timestamp_ms":null,"commit_seq":null,"computed_at":null,
		 "lag_error":"get binlog lag failed, status: BINLOG_NOT_FOUND_DB",
		 "consecutive_failures":0,"panicked":false,"binlog_gap_suspected":false},
		{"name":"d_not_collected","lag":null,"next_binlog_timestamp_ms":null,"commit_seq":null,"computed_at":null,
		 "consecutive_failures":0,"last_success_at":9500,"panicked":false,"binlog_gap_suspected":false}
	]`, string(data))
	require.Equal(t, 200, utf8.RuneCountInString(entries[1].LastError))

	// Verify omitempty presence explicitly on raw JSON maps.
	var rawEntries []map[string]any
	require.NoError(t, json.Unmarshal(data, &rawEntries))
	require.Len(t, rawEntries, 5)
	_, hasNext := rawEntries[2]["next_commit_seq"]
	_, hasLastTs := rawEntries[2]["last_binlog_timestamp_ms"]
	require.True(t, hasNext)
	require.Equal(t, float64(0), rawEntries[2]["next_commit_seq"])
	require.False(t, hasLastTs)
	for _, idx := range []int{3, 4} {
		_, hasNext = rawEntries[idx]["next_commit_seq"]
		_, hasLastTs = rawEntries[idx]["last_binlog_timestamp_ms"]
		require.False(t, hasNext)
		require.False(t, hasLastTs)
	}

	// Before the first collector round there is no snapshot at all.
	entries = BuildJobLagEntries([]*Job{computed}, nil)
	require.Len(t, entries, 1)
	require.Nil(t, entries[0].Lag)
	require.Nil(t, entries[0].NextCommitSeq)
	require.Nil(t, entries[0].LastBinlogTimestampMs)
	require.Equal(t, int64(2), entries[0].ConsecutiveFailures)

	// When FE leaves last_binlog_timestamp unset (0) on a computed entry,
	// last_binlog_timestamp_ms is omitted while next_commit_seq is still emitted.
	zeroLastTs := BuildJobLagEntries([]*Job{{Name: "z"}}, &JobLagSnapshot{
		GeneratedAt: 9_000,
		Jobs: map[string]JobLag{
			"z": {Lag: 0, NextCommitSeq: 0, NextBinlogTimestampMs: 0, LastBinlogTimestampMs: 0, CommitSeq: 10, ComputedAt: 9_000},
		},
	})
	zeroData, err := json.Marshal(zeroLastTs)
	require.NoError(t, err)
	var zeroRaw []map[string]any
	require.NoError(t, json.Unmarshal(zeroData, &zeroRaw))
	require.Len(t, zeroRaw, 1)
	nextVal, hasNext := zeroRaw[0]["next_commit_seq"]
	require.True(t, hasNext)
	require.Equal(t, float64(0), nextVal)
	_, hasLastTs = zeroRaw[0]["last_binlog_timestamp_ms"]
	require.False(t, hasLastTs)

	data, err = json.Marshal(BuildJobLagEntries(nil, snapshot))
	require.NoError(t, err)
	require.Equal(t, "[]", string(data))
}

func TestJobsViewDoesNotWaitForJobManagerLock(t *testing.T) {
	jm := NewJobManager(nil, nil, "test-syncer")
	require.Nil(t, jm.JobsView())
	require.Nil(t, jm.JobLagSnapshot())

	jm.lock.Lock()
	for _, name := range []string{"job_c", "job_a", "job_b"} {
		jm.jobs[name] = &Job{Name: name}
	}
	jm.refreshJobsViewLocked()

	// AddJob holds the write lock while it calls FE; the readers must not wait.
	done := make(chan []JobLagEntry)
	go func() {
		jm.PublishJobLagSnapshot(&JobLagSnapshot{GeneratedAt: 1, Jobs: map[string]JobLag{"job_b": {Lag: 3, ComputedAt: 1}}})
		done <- BuildJobLagEntries(jm.JobsView(), jm.JobLagSnapshot())
	}()
	var entries []JobLagEntry
	select {
	case entries = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("job lags waited for the job manager lock")
	}
	jm.lock.Unlock()

	require.Len(t, entries, 3)
	for i, name := range []string{"job_a", "job_b", "job_c"} {
		require.Equal(t, name, entries[i].Name)
	}
	require.Equal(t, int64(3), *entries[1].Lag)
}

func TestJobLagsConcurrentPublishAndRead(t *testing.T) {
	jm := NewJobManager(nil, nil, "test-syncer")
	jobs := make([]*Job, 0, 20)
	for i := 0; i < 20; i++ {
		job := &Job{Name: fmt.Sprintf("job_%02d", i)}
		jobs = append(jobs, job)
		jm.jobs[job.Name] = job
	}
	jm.refreshJobsViewLocked()

	stop := make(chan struct{})
	var writers, readers sync.WaitGroup
	writers.Add(3)
	go func() { // the collector: build a whole new snapshot, then publish it
		defer writers.Done()
		for round := int64(1); round <= 200; round++ {
			lags := make(map[string]JobLag, len(jobs))
			for _, job := range jobs {
				lags[job.Name] = JobLag{
					Lag:                   round,
					NextCommitSeq:         round + 1,
					NextBinlogTimestampMs: round * 10,
					LastBinlogTimestampMs: round * 20,
					CommitSeq:             round,
					ComputedAt:            round,
				}
			}
			jm.PublishJobLagSnapshot(&JobLagSnapshot{GeneratedAt: round, Jobs: lags})
		}
	}()
	go func() { // the job routines
		defer writers.Done()
		for i := 0; i < 200; i++ {
			job := jobs[i%len(jobs)]
			job.errStats.recordFailure(fmt.Errorf("error %d", i), false, time.Now())
			job.binlogGap.mark(int64(i), time.Now())
			job.errStats.recordSuccess(time.Now(), 0)
		}
	}()
	go func() { // jobs added and removed under the job manager lock
		defer writers.Done()
		for i := 0; i < 200; i++ {
			name := fmt.Sprintf("extra_%d", i%3)
			jm.lock.Lock()
			if _, ok := jm.jobs[name]; ok {
				delete(jm.jobs, name)
			} else {
				jm.jobs[name] = &Job{Name: name}
			}
			jm.refreshJobsViewLocked()
			jm.lock.Unlock()
		}
	}()
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				snapshot := jm.JobLagSnapshot()
				entries := BuildJobLagEntries(jm.JobsView(), snapshot)
				if snapshot == nil {
					continue
				}
				// A snapshot is never seen half built: every job has the same round.
				for _, entry := range entries {
					if strings.HasPrefix(entry.Name, "job_") && (entry.Lag == nil || *entry.Lag != snapshot.GeneratedAt ||
						entry.NextCommitSeq == nil || *entry.NextCommitSeq != snapshot.GeneratedAt+1 ||
						entry.LastBinlogTimestampMs == nil || *entry.LastBinlogTimestampMs != snapshot.GeneratedAt*20) {
						panic(fmt.Sprintf("job %s has a lag from another round than %d", entry.Name, snapshot.GeneratedAt))
					}
				}
				_, _ = json.Marshal(entries)
			}
		}()
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	require.Equal(t, int64(200), jm.JobLagSnapshot().GeneratedAt)
}

func TestBuildJobLagEntriesIsolatesRecreatedSameNameJob(t *testing.T) {
	oldJob := &Job{
		Name:       "shared_name",
		Id:         "old-id",
		InstanceId: "inst-old",
		Src: base.Spec{
			Frontend: base.Frontend{Host: "fe-old", Port: "9030", ThriftPort: "9020"},
			Database: "db_old",
			DbId:     1,
			Table:    "t_old",
			TableId:  101,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "fe-dest", Port: "9030", ThriftPort: "9020"},
			Database: "db_dest",
			Table:    "t_dest",
		},
		progress: &JobProgress{SyncId: 1000},
	}
	oldJob.updateJobStatus()

	newDiffSrcJob := &Job{
		Name:       "shared_name",
		Id:         "new-id",
		InstanceId: "inst-new-diff-src",
		Src: base.Spec{
			Frontend: base.Frontend{Host: "fe-new", Port: "9030", ThriftPort: "9020"},
			Database: "db_new",
			DbId:     2,
			Table:    "t_new",
			TableId:  202,
		},
		Dest: oldJob.Dest,
	}
	newSameSrcDiffTableId := &Job{
		Name:       "shared_name",
		Id:         "old-id",
		InstanceId: "inst-old",
		Src: base.Spec{
			Frontend: base.Frontend{Host: "fe-old", Port: "9030", ThriftPort: "9020"},
			Database: "db_old",
			DbId:     1,
			Table:    "t_old",
			TableId:  999,
		},
		Dest:     oldJob.Dest,
		progress: &JobProgress{SyncId: 1000},
	}
	newSameSrcDiffTableId.updateJobStatus()

	oldSnapshot := &JobLagSnapshot{
		GeneratedAt: 9_000,
		Jobs: map[string]JobLag{
			"shared_name": {
				Lag:                   55,
				NextCommitSeq:         102,
				NextBinlogTimestampMs: 1_000,
				LastBinlogTimestampMs: 2_000,
				CommitSeq:             101,
				ComputedAt:            8_500,
				Error:                 "old instance error",
				JobFingerprint:        JobLagFingerprint(oldJob),
				SyncId:                1000,
			},
		},
	}

	// Same job matches the snapshot.
	sameEntries := BuildJobLagEntries([]*Job{oldJob}, oldSnapshot)
	require.Len(t, sameEntries, 1)
	require.NotNil(t, sameEntries[0].Lag)
	require.Equal(t, int64(55), *sameEntries[0].Lag)
	require.Equal(t, int64(101), *sameEntries[0].CommitSeq)
	require.Equal(t, "old instance error", sameEntries[0].LagError)

	// Recreated same-name job with a different source must not reuse old lag or error.
	diffSrcEntries := BuildJobLagEntries([]*Job{newDiffSrcJob}, oldSnapshot)
	require.Len(t, diffSrcEntries, 1)
	require.Nil(t, diffSrcEntries[0].Lag)
	require.Nil(t, diffSrcEntries[0].NextCommitSeq)
	require.Nil(t, diffSrcEntries[0].NextBinlogTimestampMs)
	require.Nil(t, diffSrcEntries[0].LastBinlogTimestampMs)
	require.Nil(t, diffSrcEntries[0].CommitSeq)
	require.Nil(t, diffSrcEntries[0].ComputedAt)
	require.Empty(t, diffSrcEntries[0].LagError)

	// Recreated same-name job whose source table was recreated (new TableId) must also be isolated.
	diffTableEntries := BuildJobLagEntries([]*Job{newSameSrcDiffTableId}, oldSnapshot)
	require.Len(t, diffTableEntries, 1)
	require.Nil(t, diffTableEntries[0].Lag)
	require.Nil(t, diffTableEntries[0].ComputedAt)
	require.Empty(t, diffTableEntries[0].LagError)

	// Same-source recreation with a new SyncId must also be isolated.
	newSameSrcSyncId := &Job{
		Name:       oldJob.Name,
		Id:         oldJob.Id,
		InstanceId: oldJob.InstanceId,
		Src:        oldJob.Src,
		Dest:       oldJob.Dest,
		progress:   &JobProgress{SyncId: 2000},
	}
	newSameSrcSyncId.updateJobStatus()
	diffSyncEntries := BuildJobLagEntries([]*Job{newSameSrcSyncId}, oldSnapshot)
	require.Len(t, diffSyncEntries, 1)
	require.Nil(t, diffSyncEntries[0].Lag)
	require.Nil(t, diffSyncEntries[0].ComputedAt)
	require.Empty(t, diffSyncEntries[0].LagError)

	// Same-source recreation whose Job.Run has not initialized rawStatus.syncId yet
	// (LagSyncId()==0) must NOT match a cached entry with non-zero SyncId.
	uninitializedSameSrc := &Job{
		Name:       oldJob.Name,
		Id:         oldJob.Id,
		InstanceId: oldJob.InstanceId,
		Src:        oldJob.Src,
		Dest:       oldJob.Dest,
	}
	require.Zero(t, uninitializedSameSrc.LagSyncId())
	uninitEntries := BuildJobLagEntries([]*Job{uninitializedSameSrc}, oldSnapshot)
	require.Len(t, uninitEntries, 1)
	require.Nil(t, uninitEntries[0].Lag)
	require.Nil(t, uninitEntries[0].CommitSeq)
	require.Nil(t, uninitEntries[0].ComputedAt)
	require.Empty(t, uninitEntries[0].LagError)

	// Same-source recreation within the same second (colliding SyncId) is still
	// isolated by distinct InstanceId.
	sameSecondRecreated := &Job{
		Name:       oldJob.Name,
		Id:         oldJob.Id,
		InstanceId: "inst-new-same-second",
		Src:        oldJob.Src,
		Dest:       oldJob.Dest,
		progress:   &JobProgress{SyncId: 1000},
	}
	sameSecondRecreated.updateJobStatus()
	sameSecondEntries := BuildJobLagEntries([]*Job{sameSecondRecreated}, oldSnapshot)
	require.Len(t, sameSecondEntries, 1)
	require.Nil(t, sameSecondEntries[0].Lag)
	require.Nil(t, sameSecondEntries[0].ComputedAt)
	require.Empty(t, sameSecondEntries[0].LagError)

	// Direct identity matcher check: syncId==0 or empty fingerprint never acts as wildcard
	// when the cached entry already carries identity.
	require.False(t, MatchesJobLagIdentity(oldSnapshot.Jobs["shared_name"], JobLagFingerprint(oldJob), 0))
	require.False(t, MatchesJobLagIdentity(oldSnapshot.Jobs["shared_name"], "", 1000))

	// Verify internal identity fields never leak into serialized JSON.
	rawJSON, err := json.Marshal(sameEntries)
	require.NoError(t, err)
	require.NotContains(t, string(rawJSON), "JobFingerprint")
	require.NotContains(t, string(rawJSON), "job_fingerprint")
	require.NotContains(t, string(rawJSON), "InstanceId")
	require.NotContains(t, string(rawJSON), "instance_id")
	require.NotContains(t, string(rawJSON), "SyncId")
	require.NotContains(t, string(rawJSON), "sync_id")
}

type lagPersistStubDB struct {
	storage.DB
}

func (db *lagPersistStubDB) UpdateProgress(string, string) error { return nil }
func (db *lagPersistStubDB) UpdateJob(string, string) error      { return nil }
func (db *lagPersistStubDB) RemoveJob(string) error              { return nil }

func TestSnapshotSyncIdUpdatesRawStatusForLagMatching(t *testing.T) {
	db := &lagPersistStubDB{}
	job := &Job{
		Name:       "snapshot_sync_id_job",
		Id:         "job-id-1",
		InstanceId: newJobInstanceId(),
		SyncType:   TableSync,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "fe-src", Port: "9030", ThriftPort: "9020"},
			Database: "db1",
			Table:    "t1",
			TableId:  101,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "fe-dest", Port: "9030", ThriftPort: "9020"},
			Database: "db1",
			Table:    "t1",
		},
		db: db,
	}
	job.progress = &JobProgress{
		JobName:   job.Name,
		db:        db,
		isDeleted: &job.isDeleted,
		SyncId:    1000,
		SyncState: TableIncrementalSync,
	}
	job.updateJobStatus()
	require.Equal(t, int64(1000), job.LagSyncId())

	// 1. NewSnapshot increments SyncId and must immediately update rawStatus.syncId
	// without waiting for a later updateJobStatus call.
	require.NoError(t, job.NewSnapshot(50, "trigger full sync"))
	require.Equal(t, int64(1001), job.progress.SyncId)
	require.Equal(t, int64(1001), job.LagSyncId())

	snapAfterFull := &JobLagSnapshot{
		GeneratedAt: 10_000,
		Jobs: map[string]JobLag{
			job.Name: {
				Lag:            3,
				CommitSeq:      50,
				ComputedAt:     10_000,
				JobFingerprint: JobLagFingerprint(job),
				SyncId:         1001,
			},
		},
	}
	entries := BuildJobLagEntries([]*Job{job}, snapAfterFull)
	require.Len(t, entries, 1)
	require.NotNil(t, entries[0].Lag)
	require.Equal(t, int64(3), *entries[0].Lag)

	// 2. newPartialSnapshotWithMeta increments SyncId and must immediately update rawStatus.syncId.
	require.NoError(t, job.newPartialSnapshotWithMeta(101, "t1", []string{"p1"}, false, false, false, 0, "", nil))
	require.Equal(t, int64(1002), job.progress.SyncId)
	require.Equal(t, int64(1002), job.LagSyncId())

	snapAfterPartial := &JobLagSnapshot{
		GeneratedAt: 11_000,
		Jobs: map[string]JobLag{
			job.Name: {
				Lag:            4,
				CommitSeq:      50,
				ComputedAt:     11_000,
				JobFingerprint: JobLagFingerprint(job),
				SyncId:         1002,
			},
		},
	}
	entries = BuildJobLagEntries([]*Job{job}, snapAfterPartial)
	require.Len(t, entries, 1)
	require.NotNil(t, entries[0].Lag)
	require.Equal(t, int64(4), *entries[0].Lag)

	// 3. ResetSrcTableIdAndNewSnapshot updates both rawStatus.srcTableId and rawStatus.syncId immediately.
	require.NoError(t, job.ResetSrcTableIdAndNewSnapshot(202, 60, "table replaced"))
	require.Equal(t, int64(202), job.lagSrcTableId())
	require.Equal(t, int64(1003), job.LagSyncId())
}

func TestPublishJobLagSnapshotDropsInFlightStaleEntriesAfterEviction(t *testing.T) {
	db := &lagPersistStubDB{}
	jm := NewJobManager(db, nil, "test-syncer")
	recreatedJob := &Job{Name: "recreated", stop: make(chan struct{})}
	jm.jobs["recreated"] = recreatedJob
	baseGen := jm.LagMutationGen()
	require.GreaterOrEqual(t, baseGen, uint64(1))

	// Simulate an existing snapshot before eviction.
	jm.PublishJobLagSnapshot(&JobLagSnapshot{
		GeneratedAt: 1_000,
		BaseGen:     baseGen,
		Jobs: map[string]JobLag{
			"recreated": {Lag: 10, CommitSeq: 100, ComputedAt: 1_000, SyncId: 1000},
			"untouched": {Lag: 20, CommitSeq: 200, ComputedAt: 1_000, SyncId: 2000},
		},
	})

	// While an in-flight collector round (tagged with baseGen) is still running,
	// RemoveJob evicts "recreated" and advances its mutation generation.
	require.NoError(t, jm.RemoveJob("recreated"))
	require.NotContains(t, jm.JobLagSnapshot().Jobs, "recreated")
	require.Greater(t, jm.LagMutationGen(), baseGen)

	// The stale in-flight round finishes and publishes with BaseGen == baseGen.
	// "recreated" must be dropped while "untouched" is still updated.
	inFlight := &JobLagSnapshot{
		GeneratedAt: 2_000,
		BaseGen:     baseGen,
		Jobs: map[string]JobLag{
			"recreated": {Lag: 99, CommitSeq: 101, ComputedAt: 2_000, SyncId: 1000},
			"untouched": {Lag: 21, CommitSeq: 201, ComputedAt: 2_000, SyncId: 2000},
		},
	}
	jm.PublishJobLagSnapshot(inFlight)

	got := jm.JobLagSnapshot()
	require.NotNil(t, got)
	require.NotContains(t, got.Jobs, "recreated")
	require.Equal(t, int64(21), got.Jobs["untouched"].Lag)
	// Caller's input map must not be mutated.
	require.Contains(t, inFlight.Jobs, "recreated")

	// A subsequent round started after eviction carries the newer generation and
	// publishes fresh data for the recreated job normally.
	nextGen := jm.LagMutationGen()
	jm.PublishJobLagSnapshot(&JobLagSnapshot{
		GeneratedAt: 3_000,
		BaseGen:     nextGen,
		Jobs: map[string]JobLag{
			"recreated": {Lag: 1, CommitSeq: 1, ComputedAt: 3_000, SyncId: 3000},
			"untouched": {Lag: 22, CommitSeq: 202, ComputedAt: 3_000, SyncId: 2000},
		},
	})
	got = jm.JobLagSnapshot()
	require.Contains(t, got.Jobs, "recreated")
	require.Equal(t, int64(1), got.Jobs["recreated"].Lag)
	require.Equal(t, int64(3000), got.Jobs["recreated"].SyncId)
}

func TestJobManagerEvictJobLagPreservesImmutability(t *testing.T) {
	jm := NewJobManager(nil, nil, "test-syncer")
	original := &JobLagSnapshot{
		GeneratedAt: 5_000,
		Jobs: map[string]JobLag{
			"job_a": {Lag: 10, CommitSeq: 50, ComputedAt: 4_900},
			"job_b": {Lag: 20, CommitSeq: 60, ComputedAt: 4_950},
		},
	}
	jm.PublishJobLagSnapshot(original)

	jm.evictJobLag("job_a")
	after := jm.JobLagSnapshot()
	require.NotSame(t, original, after)
	require.NotContains(t, after.Jobs, "job_a")
	require.Equal(t, original.Jobs["job_b"], after.Jobs["job_b"])
	// Original snapshot remains untouched.
	require.Contains(t, original.Jobs, "job_a")
}
