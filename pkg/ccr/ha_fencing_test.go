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
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

func newHAFencingSQLite(t *testing.T) (storage.FencingDB, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "ha_fencing.db")
	db, err := storage.NewSQLiteDB(dbPath)
	require.NoError(t, err)
	return db.(storage.FencingDB), dbPath
}

func makeHAFencingJobJSON(name string) string {
	j := Job{
		Name:     name,
		Id:       "id-" + name,
		SyncType: TableSync,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9030"},
			Database: "src_db",
			Table:    "src_tbl",
			DbId:     1,
			TableId:  11,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9031"},
			Database: "dest_db",
			Table:    "dest_tbl",
			DbId:     2,
			TableId:  22,
		},
		State: JobRunning,
	}
	b, _ := json.Marshal(&j)
	return string(b)
}

func makeHAFencingLocalJob(t *testing.T, name string, db storage.DB, ownerHost string, ownerEpoch int64) *Job {
	t.Helper()
	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	j, err := NewJobFromJson(makeHAFencingJobJSON(name), db, factory)
	require.NoError(t, err)
	j.State = JobPaused // paused so j.run() stays idle without hitting real FE
	ctx, cancel := context.WithCancel(context.Background())
	j.setCancel(ctx, cancel)
	j.SetOwnership(ownerHost, ownerEpoch)
	return j
}

// TestHAFencingStalePersistExitsImmediatelyAndStepsDown verifies:
// 1. Late lower-seq, higher-seq, and recreated-job Persist() from a stale owner do NOT overwrite DB.
// 2. Persist() exits immediately on ErrOwnershipLost instead of retrying forever.
// 3. The owning Job steps down (ownershipLost=true, stop channel closed, j.run() exits).
func TestHAFencingStalePersistExitsImmediatelyAndStepsDown(t *testing.T) {
	t.Run("lower_and_higher_seq_overwrite_blocked_and_step_down", func(t *testing.T) {
		db, _ := newHAFencingSQLite(t)
		require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
		require.NoError(t, db.AddJob("audit", makeHAFencingJobJSON("audit"), "A"))

		pInit := NewJobProgress("audit", TableSync, db)
		pInit.NextWithPersist(100, TableIncrementalSync, Done, "")

		// Node A holds a local Job + JobProgress at epoch 1.
		jobA := makeHAFencingLocalJob(t, "audit", db, "A", 1)
		require.NoError(t, jobA.recoverJobProgress())

		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			jobA.run()
		}()

		// Node B takes over -> owner becomes ("B", 2) and advances progress to 102.
		require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))
		require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{"A"}))

		pB, err := NewJobProgressFromJson("audit", db)
		require.NoError(t, err)
		pB.CommitSeq = 102
		pB.DoneSubCheckpoint(CommitPipeline, &PipelineInMemoryData{})

		// Stale node A attempts a delayed lower-seq write (101).
		// Must return quickly (not loop forever!), not overwrite 102, and step down jobA.
		persistDone := make(chan struct{})
		go func() {
			defer close(persistDone)
			jobA.progress.CommitSeq = 101
			jobA.progress.DoneSubCheckpoint(CommitPipeline, &PipelineInMemoryData{})
		}()
		select {
		case <-persistDone:
		case <-time.After(1 * time.Second):
			t.Fatal("stale JobProgress.Persist() hung in retry loop instead of aborting on ErrOwnershipLost")
		}

		require.True(t, jobA.IsOwnershipLost())
		require.True(t, jobA.progress.IsOwnershipLost())
		select {
		case <-runDone:
		case <-time.After(1 * time.Second):
			t.Fatal("jobA.run() did not exit after StepDown triggered by Persist()")
		}

		// Even a higher-seq write (103) from stale A is rejected.
		jobA.progress.CommitSeq = 103
		jobA.progress.DoneSubCheckpoint(CommitPipeline, &PipelineInMemoryData{})

		saved, err := NewJobProgressFromJson("audit", db)
		require.NoError(t, err)
		require.Equal(t, int64(102), saved.PrevCommitSeq, "stale A must not overwrite B's progress")
	})

	t.Run("recreated_same_name_job_not_overwritten_by_stale_owner", func(t *testing.T) {
		db, _ := newHAFencingSQLite(t)
		require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
		require.NoError(t, db.AddJob("audit", makeHAFencingJobJSON("audit"), "A"))
		pOld := NewJobProgress("audit", TableSync, db)
		pOld.NextWithPersist(100, TableIncrementalSync, Done, "")

		staleA, err := NewJobProgressFromJson("audit", db)
		require.NoError(t, err)

		// Delete and recreate the same-name job on B at TableFullSync / 0.
		require.NoError(t, db.RemoveJob("audit"))
		require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))
		require.NoError(t, db.AddJob("audit", makeHAFencingJobJSON("audit"), "B"))
		pNew := NewJobProgress("audit", TableSync, db)
		pNew.NextWithPersist(0, TableFullSync, BeginCreateSnapshot, "")

		// Stale A tries to persist TableIncrementalSync / 101 -> must be rejected and exit immediately.
		staleA.CommitSeq = 101
		staleA.DoneSubCheckpoint(Done, nil)
		require.True(t, staleA.IsOwnershipLost())

		after, err := NewJobProgressFromJson("audit", db)
		require.NoError(t, err)
		require.Equal(t, TableFullSync, after.SyncState)
		require.Equal(t, int64(0), after.PrevCommitSeq)
	})
}

type faultyFencingDB struct {
	storage.FencingDB
	isolated      atomic.Bool
	progressCalls atomic.Int32
}

var errFaultyDBIsolated = errors.New("simulated meta-db outage")

func (d *faultyFencingDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	if d.isolated.Load() {
		return storage.InvalidCheckTimestamp, errFaultyDBIsolated
	}
	return d.FencingDB.RefreshSyncer(hostInfo, lastStamp)
}

func (d *faultyFencingDB) RefreshSyncerWithInstance(hostInfo, instanceID string, lastStamp int64) (int64, error) {
	if d.isolated.Load() {
		return storage.InvalidCheckTimestamp, errFaultyDBIsolated
	}
	return d.FencingDB.RefreshSyncerWithInstance(hostInfo, instanceID, lastStamp)
}

func (d *faultyFencingDB) GetStampAndJobsWithInstance(hostInfo, instanceID string) (int64, map[string]int64, error) {
	if d.isolated.Load() {
		return storage.InvalidCheckTimestamp, nil, errFaultyDBIsolated
	}
	return d.FencingDB.GetStampAndJobsWithInstance(hostInfo, instanceID)
}

func (d *faultyFencingDB) UpdateProgressWithOwner(jobName, progress, belongTo string, ownerEpoch int64) error {
	d.progressCalls.Add(1)
	if d.isolated.Load() {
		return errFaultyDBIsolated
	}
	return d.FencingDB.UpdateProgressWithOwner(jobName, progress, belongTo, ownerEpoch)
}

// TestHAFencingPersistRetryAbortsImmediatelyOnStepDown verifies that a goroutine retrying
// Persist() during a meta-DB outage aborts immediately when StepDown() closes j.stop.
func TestHAFencingPersistRetryAbortsImmediatelyOnStepDown(t *testing.T) {
	baseDB, _ := newHAFencingSQLite(t)
	fdb := &faultyFencingDB{FencingDB: baseDB}

	require.NoError(t, baseDB.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, baseDB.AddJob("retry_job", makeHAFencingJobJSON("retry_job"), "A"))
	pInit := NewJobProgress("retry_job", TableSync, baseDB)
	pInit.NextWithPersist(10, TableIncrementalSync, Done, "")

	jobA := makeHAFencingLocalJob(t, "retry_job", fdb, "A", 1)
	require.NoError(t, jobA.recoverJobProgress())

	fdb.isolated.Store(true)
	persistDone := make(chan struct{})
	go func() {
		defer close(persistDone)
		jobA.progress.CommitSeq = 11
		jobA.progress.Persist()
	}()

	require.Eventually(t, func() bool {
		return fdb.progressCalls.Load() >= 1
	}, time.Second, 5*time.Millisecond)

	// Stepping down must interrupt the 3s retry sleep immediately.
	start := time.Now()
	jobA.StepDown()
	select {
	case <-persistDone:
		require.Less(t, time.Since(start), time.Second, "Persist retry must wake immediately on StepDown")
	case <-time.After(1 * time.Second):
		t.Fatal("Persist retry did not abort after StepDown")
	}
}

// TestHAFencingPersistJobStepsDownOnOwnershipLost verifies UpdateJobWithOwner fencing on Pause/UpdateHostMapping.
func TestHAFencingPersistJobStepsDownOnOwnershipLost(t *testing.T) {
	db, _ := newHAFencingSQLite(t)
	require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, db.AddJob("j_upd", makeHAFencingJobJSON("j_upd"), "A"))

	jobA := makeHAFencingLocalJob(t, "j_upd", db, "A", 1)
	jobA.State = JobRunning
	jobA.progress = NewJobProgress("j_upd", TableSync, db)
	jobA.attachProgressOwnership()

	// Move job to B (epoch -> 2).
	require.NoError(t, db.AddSyncerWithInstance("B", "inst-B"))
	require.NoError(t, db.RebalanceLoadFromDeadSyncers([]string{"A"}))

	// Stale A calling Pause() -> persistJob() must get ErrOwnershipLost, step down, and not overwrite DB.
	err := jobA.Pause()
	require.ErrorIs(t, err, storage.ErrOwnershipLost)
	require.True(t, jobA.IsOwnershipLost())
	require.Equal(t, JobRunning, jobA.State, "in-memory state rolled back on persistJob error")

	// DB job_info must still reflect JobRunning (not paused).
	raw, err := db.GetJobInfo("j_upd")
	require.NoError(t, err)
	var stored Job
	require.NoError(t, json.Unmarshal([]byte(raw), &stored))
	require.Equal(t, JobRunning, stored.State)
}

// TestHAFencingCheckerEvictsOnSyncerRemovedAndTakeover verifies that when A is isolated
// and evicted by B, once A's DB connection recovers, Checker evicts and stops A's local job.
func TestHAFencingCheckerEvictsOnSyncerRemovedAndTakeover(t *testing.T) {
	baseDB, dbPath := newHAFencingSQLite(t)
	dbA := &faultyFencingDB{FencingDB: baseDB}

	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jmA := NewJobManager(dbA, factory, "A")
	checkerA := NewChecker("A", dbA, jmA)
	require.NoError(t, checkerA.RegisterSyncer())

	require.NoError(t, baseDB.AddJob("job1", makeHAFencingJobJSON("job1"), "A"))
	jobA := makeHAFencingLocalJob(t, "job1", dbA, "A", 1)
	jmA.lock.Lock()
	jmA.jobs["job1"] = jobA
	jmA.refreshJobsViewLocked()
	jmA.lock.Unlock()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		jobA.run()
	}()

	// Initial healthy check succeeds and keeps job1 on A.
	require.NoError(t, checkerA.check())
	jmA.lock.RLock()
	_, ok := jmA.jobs["job1"]
	jmA.lock.RUnlock()
	require.True(t, ok)

	// Isolate A from meta-DB and backdate A's syncer timestamp beyond CHECK_TIMEOUT.
	dbA.isolated.Store(true)
	require.ErrorIs(t, checkerA.check(), errFaultyDBIsolated)

	rawSQL, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer rawSQL.Close()
	_, err = rawSQL.Exec("UPDATE syncers SET timestamp = ? WHERE host_info = 'A'", time.Now().Add(-20*time.Second).UnixNano())
	require.NoError(t, err)

	// B registers, discovers A dead, and rebalances via RebalanceLoadFromDeadSyncersBefore.
	require.NoError(t, baseDB.AddSyncerWithInstance("B", "inst-B"))
	stampB, _, err := baseDB.GetStampAndJobsWithInstance("B", "inst-B")
	require.NoError(t, err)
	expiredTime := stampB - int64(CHECK_TIMEOUT.Nanoseconds())
	dead, err := baseDB.GetDeadSyncers(expiredTime)
	require.NoError(t, err)
	require.Equal(t, []string{"A"}, dead)
	require.NoError(t, baseDB.RebalanceLoadFromDeadSyncersBefore(dead, expiredTime))

	own, err := baseDB.GetJobOwnership("job1")
	require.NoError(t, err)
	require.Equal(t, storage.JobOwnership{BelongTo: "B", OwnerEpoch: 2}, own)

	// A's meta-DB recovers: Checker must detect ErrSyncerNotFound and immediately evict & stop jobA.
	dbA.isolated.Store(false)
	err = checkerA.check()
	require.ErrorIs(t, err, storage.ErrSyncerNotFound)

	jmA.lock.RLock()
	_, aStillHasJob := jmA.jobs["job1"]
	jmA.lock.RUnlock()
	require.False(t, aStillHasJob, "evicted syncer A must unload job1 from JobManager")
	require.True(t, jobA.IsOwnershipLost(), "evicted jobA must step down")
	select {
	case <-runDone:
	case <-time.After(1 * time.Second):
		t.Fatal("evicted jobA.run() goroutine did not exit")
	}
}

// TestHAFencingCheckerEvictsOnJobMovedWhileSyncerAlive verifies that even when A's syncers row
// is untouched, Checker reconciles local jobs during handleCheck() and evicts jobs whose belong_to
// or owner_epoch changed in DB.
func TestHAFencingCheckerEvictsOnJobMovedWhileSyncerAlive(t *testing.T) {
	db, dbPath := newHAFencingSQLite(t)
	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jmA := NewJobManager(db, factory, "A")
	checkerA := NewChecker("A", db, jmA)
	require.NoError(t, checkerA.RegisterSyncer())

	require.NoError(t, db.AddJob("moved_job", makeHAFencingJobJSON("moved_job"), "A"))
	jobA := makeHAFencingLocalJob(t, "moved_job", db, "A", 1)
	jmA.lock.Lock()
	jmA.jobs["moved_job"] = jobA
	jmA.refreshJobsViewLocked()
	jmA.lock.Unlock()

	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		jobA.run()
	}()

	// First check populates lastStamp cleanly.
	require.NoError(t, checkerA.check())

	// Move job to B directly in DB while A's syncers row remains healthy.
	rawSQL, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer rawSQL.Close()
	_, err = rawSQL.Exec("UPDATE jobs SET belong_to = 'B', owner_epoch = owner_epoch + 1 WHERE job_name = 'moved_job'")
	require.NoError(t, err)

	// Next check refreshes A's heartbeat cleanly, then handleCheck reconciles jobs and evicts moved_job.
	require.NoError(t, checkerA.check())

	jmA.lock.RLock()
	_, stillPresent := jmA.jobs["moved_job"]
	jmA.lock.RUnlock()
	require.False(t, stillPresent)
	require.True(t, jobA.IsOwnershipLost())
	select {
	case <-runDone:
	case <-time.After(1 * time.Second):
		t.Fatal("moved jobA.run() did not exit after Checker eviction")
	}
}

// TestHAFencingCheckerSameAddressRestartEvictsOldInstance verifies that when a new syncer process
// starts on the same host_info with a new instance_id:
// 1. The old process's Checker gets ErrSyncerReplaced, evicts all local jobs, and does NOT adopt the new stamp.
// 2. The new process keeps its heartbeat and jobs undisturbed.
func TestHAFencingCheckerSameAddressRestartEvictsOldInstance(t *testing.T) {
	db, _ := newHAFencingSQLite(t)
	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)

	jmA1 := NewJobManager(db, factory, "A:9190")
	checkerA1 := NewChecker("A:9190", db, jmA1)
	require.NoError(t, checkerA1.RegisterSyncer())

	require.NoError(t, db.AddJob("job1", makeHAFencingJobJSON("job1"), "A:9190"))
	jobA1 := makeHAFencingLocalJob(t, "job1", db, "A:9190", 1)
	jmA1.lock.Lock()
	jmA1.jobs["job1"] = jobA1
	jmA1.refreshJobsViewLocked()
	jmA1.lock.Unlock()

	require.NoError(t, checkerA1.check())
	require.NotEqual(t, storage.InvalidCheckTimestamp, checkerA1.lastStamp)

	// New process A2 starts on the SAME host_info with a distinct instance_id.
	jmA2 := NewJobManager(db, factory, "A:9190")
	checkerA2 := NewChecker("A:9190", db, jmA2)
	require.NotEqual(t, checkerA1.InstanceID(), checkerA2.InstanceID())
	require.NoError(t, checkerA2.RegisterSyncer())

	// Pre-populate jmA2 with the epoch-2 job (avoiding Job.Run/gls under -race) so checkerA2 stays healthy.
	jobA2 := makeHAFencingLocalJob(t, "job1", db, "A:9190", 2)
	jmA2.lock.Lock()
	jmA2.jobs["job1"] = jobA2
	jmA2.refreshJobsViewLocked()
	jmA2.lock.Unlock()
	require.NoError(t, checkerA2.check())
	stampA2 := checkerA2.lastStamp

	// Old process A1 runs its next check cycle -> must detect ErrSyncerReplaced, evict jobA1,
	// and keep lastStamp == InvalidCheckTimestamp (never adopting A2's stamp).
	err := checkerA1.check()
	require.ErrorIs(t, err, storage.ErrSyncerReplaced)
	require.Equal(t, storage.InvalidCheckTimestamp, checkerA1.lastStamp)
	require.True(t, jobA1.IsOwnershipLost())

	jmA1.lock.RLock()
	_, a1HasJob := jmA1.jobs["job1"]
	jmA1.lock.RUnlock()
	require.False(t, a1HasJob)

	// A2's heartbeat refresh and job ownership remain completely intact.
	require.NoError(t, checkerA2.check())
	require.Greater(t, checkerA2.lastStamp, stampA2)
	require.False(t, jobA2.IsOwnershipLost())
}

// TestHAFencingCheckerLeaseExpiryEvictsJobsOnDBOutage verifies self-fencing when meta-DB
// stays unreachable beyond CHECK_TIMEOUT.
func TestHAFencingCheckerLeaseExpiryEvictsJobsOnDBOutage(t *testing.T) {
	baseDB, _ := newHAFencingSQLite(t)
	fdb := &faultyFencingDB{FencingDB: baseDB}

	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jmA := NewJobManager(fdb, factory, "A")
	checkerA := NewChecker("A", fdb, jmA)
	require.NoError(t, checkerA.RegisterSyncer())

	require.NoError(t, baseDB.AddJob("job1", makeHAFencingJobJSON("job1"), "A"))
	jobA := makeHAFencingLocalJob(t, "job1", fdb, "A", 1)
	jmA.lock.Lock()
	jmA.jobs["job1"] = jobA
	jmA.refreshJobsViewLocked()
	jmA.lock.Unlock()
	require.NoError(t, checkerA.check())

	// Simulate outage lasting longer than CHECK_TIMEOUT.
	fdb.isolated.Store(true)
	checkerA.lastRefreshAt = time.Now().Add(-(CHECK_TIMEOUT + time.Second))

	err := checkerA.check()
	require.ErrorIs(t, err, errFaultyDBIsolated)
	require.True(t, jobA.IsOwnershipLost(), "checker must self-fence local jobs after CHECK_TIMEOUT outage")

	jmA.lock.RLock()
	_, hasJob := jmA.jobs["job1"]
	jmA.lock.RUnlock()
	require.False(t, hasJob)
}

// TestHAFencingReconcileDoesNotFalseEvictConcurrentAddJob verifies that a freshly created job
// absent from an earlier GetStampAndJobs snapshot is NOT evicted once DB double-check confirms ownership.
func TestHAFencingReconcileDoesNotFalseEvictConcurrentAddJob(t *testing.T) {
	db, _ := newHAFencingSQLite(t)
	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")

	require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, db.AddJob("new_job", makeHAFencingJobJSON("new_job"), "A"))
	jobNew := makeHAFencingLocalJob(t, "new_job", db, "A", 1)
	jm.lock.Lock()
	jm.jobs["new_job"] = jobNew
	jm.refreshJobsViewLocked()
	jm.lock.Unlock()

	// Empty snapshot simulates GetStampAndJobs taken just before AddJob committed.
	require.NoError(t, jm.ReconcileJobs(map[string]int64{}))

	jm.lock.RLock()
	_, stillPresent := jm.jobs["new_job"]
	jm.lock.RUnlock()
	require.True(t, stillPresent, "newly added job confirmed owned in DB must not be evicted")
	require.False(t, jobNew.IsOwnershipLost())
}

type lockBinlogSpyRPC struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	calls atomic.Int32
}

func (s *lockBinlogSpyRPC) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return s, nil }

func (s *lockBinlogSpyRPC) LockBinlog(_ *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	s.calls.Add(1)
	return &festruct.TLockBinlogResult_{
		Status:          &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		LockedCommitSeq: &commitSeq,
	}, nil
}

// TestHAFencingLockBinlogSkippedAfterStepDown verifies a fenced job never sends LockBinlog RPCs.
func TestHAFencingLockBinlogSkippedAfterStepDown(t *testing.T) {
	spy := &lockBinlogSpyRPC{}
	db, _ := newHAFencingSQLite(t)
	j := &Job{
		Name:     "lock_job",
		Id:       "id-lock",
		SyncType: TableSync,
		Src:      base.Spec{TableId: 11},
		factory:  &Factory{IRpcFactory: spy},
		progress: NewJobProgress("lock_job", TableSync, db),
		stop:     make(chan struct{}),
	}

	require.NoError(t, j.lockBinlog(500))
	require.Equal(t, int32(1), spy.calls.Load())

	j.StepDown()
	require.NoError(t, j.lockBinlog(1000))
	require.Equal(t, int32(1), spy.calls.Load(), "fenced job must not call source FE LockBinlog")
}

// TestHAFencingConcurrentStepDownStopDeleteRace exercises concurrent StepDown, Stop,
// Persist, and EvictAllJobs under -race to verify there are no races or double-close panics.
func TestHAFencingConcurrentStepDownStopDeleteRace(t *testing.T) {
	db, _ := newHAFencingSQLite(t)
	require.NoError(t, db.AddSyncerWithInstance("A", "inst-A"))
	require.NoError(t, db.AddJob("race_job", makeHAFencingJobJSON("race_job"), "A"))
	pInit := NewJobProgress("race_job", TableSync, db)
	pInit.NextWithPersist(1, TableIncrementalSync, Done, "")

	factory := NewFactory(rpc.NewRpcFactory(), NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")
	job := makeHAFencingLocalJob(t, "race_job", db, "A", 1)
	require.NoError(t, job.recoverJobProgress())

	jm.lock.Lock()
	jm.jobs["race_job"] = job
	jm.refreshJobsViewLocked()
	jm.lock.Unlock()

	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		defer wg.Done()
		job.run()
	}()
	go func() {
		defer wg.Done()
		job.StepDown()
	}()
	go func() {
		defer wg.Done()
		job.Stop()
	}()
	go func() {
		defer wg.Done()
		jm.EvictAllJobs("concurrent race test")
	}()
	go func() {
		defer wg.Done()
		job.progress.CommitSeq = 2
		job.progress.Persist()
	}()

	wg.Wait()
	require.NoError(t, jm.Stop())
	require.NoError(t, jm.Stop(), "JobManager.Stop must be idempotent")
}
