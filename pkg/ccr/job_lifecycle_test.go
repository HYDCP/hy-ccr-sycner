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

func newLifecycleTestSQLite(t *testing.T) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "lifecycle_meta.db"))
	require.NoError(t, err)
	return db
}

func lifecycleMinimalJobJSON(name string, syncType SyncType, state JobState) string {
	j := Job{
		Name:     name,
		Id:       "id-" + name,
		SyncType: syncType,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9030", ThriftPort: "9020"},
			Database: "src_db",
			Table:    "src_tbl",
			DbId:     1,
			TableId:  11,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "127.0.0.1", Port: "9031", ThriftPort: "9021"},
			Database: "dest_db",
			Table:    "dest_tbl",
			DbId:     2,
			TableId:  22,
		},
		State: state,
	}
	b, _ := json.Marshal(&j)
	return string(b)
}

type cancelCountingSpec struct {
	base.Specer
	cancelBackupCalls  atomic.Int32
	cancelRestoreCalls atomic.Int32
}

func (s *cancelCountingSpec) CancelBackupIfExists(string) error {
	s.cancelBackupCalls.Add(1)
	return nil
}

func (s *cancelCountingSpec) CancelRestoreIfExists(string) error {
	s.cancelRestoreCalls.Add(1)
	return nil
}

func TestJobStopAndDeleteIdempotentConcurrent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pipeCtx, pipeCancel := context.WithCancel(context.Background())
	srcSpec := &cancelCountingSpec{}
	destSpec := &cancelCountingSpec{}

	job := &Job{
		Name:               "concurrent_stop_delete",
		ISrc:               srcSpec,
		IDest:              destSpec,
		stop:               make(chan struct{}),
		ctx:                ctx,
		cancel:             cancel,
		pipelineCtx:        &JobPipelineContext{Context: pipeCtx, Cancel: pipeCancel},
		currentBackupName:  "backup_1",
		currentRestoreName: "restore_1",
		Extra:              JobExtra{InterruptCh: make(chan any, 1)},
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			job.Stop()
		}()
		go func() {
			defer wg.Done()
			job.Delete()
		}()
	}
	wg.Wait()

	require.True(t, job.IsDeleted())
	require.True(t, job.hasInterruptSignal())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, pipeCtx.Err(), context.Canceled)
	require.Equal(t, int32(1), srcSpec.cancelBackupCalls.Load())
	require.Equal(t, int32(1), destSpec.cancelRestoreCalls.Load())

	// Stop() alone must also cancel ctx and pipelineCtx and be safe with nil fields.
	ctx2, cancel2 := context.WithCancel(context.Background())
	pipeCtx2, pipeCancel2 := context.WithCancel(context.Background())
	stopOnly := &Job{
		Name:        "stop_only",
		stop:        make(chan struct{}),
		ctx:         ctx2,
		cancel:      cancel2,
		pipelineCtx: &JobPipelineContext{Context: pipeCtx2, Cancel: pipeCancel2},
	}
	stopOnly.Stop()
	stopOnly.Stop()
	require.ErrorIs(t, ctx2.Err(), context.Canceled)
	require.ErrorIs(t, pipeCtx2.Err(), context.Canceled)
	require.True(t, stopOnly.hasInterruptSignal())

	// Nil stop/cancel/pipelineCtx/ISrc/IDest must not panic.
	bare := &Job{Name: "bare_job", pipelineCtx: &JobPipelineContext{}}
	require.NotPanics(t, func() {
		bare.Stop()
		bare.Delete()
		bare.Stop()
	})
}

type failRemoveLifecycleDB struct {
	storage.DB
	failRemove  atomic.Bool
	removeCalls atomic.Int32
}

func (f *failRemoveLifecycleDB) RemoveJob(name string) error {
	f.removeCalls.Add(1)
	if f.failRemove.Load() {
		return errors.New("simulated db remove failure")
	}
	return f.DB.RemoveJob(name)
}

func TestRemoveJobDoubleDeleteAndStopNoPanic(t *testing.T) {
	baseDB := newLifecycleTestSQLite(t)
	require.NoError(t, baseDB.AddSyncer("A"))
	require.NoError(t, baseDB.AddJob("job1", lifecycleMinimalJobJSON("job1", TableSync, JobRunning), "A"))

	fdb := &failRemoveLifecycleDB{DB: baseDB}
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(fdb, factory, "A")

	j, err := NewJobFromJson(lifecycleMinimalJobJSON("job1", TableSync, JobRunning), fdb, factory)
	require.NoError(t, err)
	// Simulate an active goroutine so job1 stays in jm.jobs after the first RemoveJob.
	j.running.Store(true)
	jm.jobs["job1"] = j
	jm.refreshJobsViewLocked()

	require.NoError(t, jm.RemoveJob("job1"))
	require.Equal(t, int32(1), fdb.removeCalls.Load())

	// Second RemoveJob while goroutine is still exiting must not panic or hit DB again.
	require.NotPanics(t, func() {
		require.NoError(t, jm.RemoveJob("job1"))
	})
	require.Equal(t, int32(1), fdb.removeCalls.Load())

	// Concurrent/repeated jm.Stop() while deleted job is still in jm.jobs must not panic.
	require.NotPanics(t, func() {
		require.NoError(t, jm.Stop())
		require.NoError(t, jm.Stop())
	})
}

func TestRemoveJobDBFailureRetryableAndNoResurrection(t *testing.T) {
	baseDB := newLifecycleTestSQLite(t)
	require.NoError(t, baseDB.AddSyncer("A"))
	require.NoError(t, baseDB.AddJob("job1", lifecycleMinimalJobJSON("job1", TableSync, JobPaused), "A"))

	fdb := &failRemoveLifecycleDB{DB: baseDB}
	fdb.failRemove.Store(true)
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(fdb, factory, "A")

	j, err := NewJobFromJson(lifecycleMinimalJobJSON("job1", TableSync, JobPaused), fdb, factory)
	require.NoError(t, err)
	jm.jobs["job1"] = j
	jm.refreshJobsViewLocked()

	// 1. First RemoveJob fails at DB layer: job is stopped, but stays in jm.jobs with dbRemoveFailed=true.
	err = jm.RemoveJob("job1")
	require.Error(t, err)
	require.True(t, j.IsDeleted())
	require.True(t, j.dbRemoveFailed.Load())
	require.Contains(t, jm.jobs, "job1")

	// 2. Recover must NOT resurrect the deleting job while DB deletion is pending retry.
	require.NoError(t, jm.Recover([]string{"job1"}))
	require.Same(t, j, jm.jobs["job1"])

	// 3. Adding a new job with the same name must be rejected with errJobDeleting.
	dup := &Job{Name: "job1"}
	errAdd := jm.AddJob(dup)
	require.Error(t, errAdd)
	require.Contains(t, errAdd.Error(), errJobDeleting.Error())

	// 4. Once DB recovers, retrying RemoveJob succeeds and removes from both DB and memory/JobsView.
	fdb.failRemove.Store(false)
	require.NoError(t, jm.RemoveJob("job1"))
	require.NotContains(t, jm.jobs, "job1")
	require.Empty(t, jm.JobsView())

	exists, err := baseDB.IsJobExist("job1")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestUpdateJobStatusAndPauseWithNilProgressNoPanic(t *testing.T) {
	db := newLifecycleTestSQLite(t)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("nil_prog_job", lifecycleMinimalJobJSON("nil_prog_job", TableSync, JobRunning), "A"))

	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")
	j, err := NewJobFromJson(lifecycleMinimalJobJSON("nil_prog_job", TableSync, JobRunning), db, factory)
	require.NoError(t, err)
	require.Nil(t, j.progress)

	jm.jobs["nil_prog_job"] = j
	require.NotPanics(t, func() {
		j.updateJobStatus()
		require.NoError(t, jm.Pause("nil_prog_job"))
	})
	st, err := jm.GetJobStatus("nil_prog_job")
	require.NoError(t, err)
	require.Equal(t, "paused", st.State)

	require.NotPanics(t, func() {
		require.NoError(t, jm.Resume("nil_prog_job"))
	})
	st, err = jm.GetJobStatus("nil_prog_job")
	require.NoError(t, err)
	require.Equal(t, "running", st.State)
}

type failingListDB struct {
	storage.DB
	listErr    error
	getInfoErr error
}

func (f *failingListDB) GetStampAndJobs(hostInfo string) (int64, []string, error) {
	if f.listErr != nil {
		return 12345, []string{"job1"}, f.listErr
	}
	return f.DB.GetStampAndJobs(hostInfo)
}

func (f *failingListDB) GetJobInfo(jobName string) (string, error) {
	if f.getInfoErr != nil {
		return "", f.getInfoErr
	}
	return f.DB.GetJobInfo(jobName)
}

func TestCheckerHandleUpdatePreservesLastStampOnLoadErrors(t *testing.T) {
	t.Run("list_fetch_error_does_not_advance_lastStamp", func(t *testing.T) {
		baseDB := newLifecycleTestSQLite(t)
		require.NoError(t, baseDB.AddSyncer("A"))

		fdb := &failingListDB{DB: baseDB, listErr: errors.New("db list failed")}
		jm := NewJobManager(fdb, NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory), "A")
		checker := NewChecker("A", fdb, jm)

		err := checker.check()
		require.Error(t, err)
		require.Equal(t, int64(storage.InvalidCheckTimestamp), checker.lastStamp)
	})

	t.Run("get_job_info_db_error_does_not_advance_lastStamp", func(t *testing.T) {
		baseDB := newLifecycleTestSQLite(t)
		require.NoError(t, baseDB.AddSyncer("A"))
		require.NoError(t, baseDB.AddJob("job1", lifecycleMinimalJobJSON("job1", TableSync, JobPaused), "A"))

		fdb := &failingListDB{DB: baseDB, getInfoErr: errors.New("transient db timeout")}
		jm := NewJobManager(fdb, NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory), "A")
		checker := NewChecker("A", fdb, jm)

		err := checker.check()
		require.Error(t, err)
		require.Equal(t, int64(storage.InvalidCheckTimestamp), checker.lastStamp)
	})
}

type emptySrcMeta struct {
	Metaer
}

func (m *emptySrcMeta) GetTables() (map[int64]*TableMeta, error) {
	return map[int64]*TableMeta{}, nil
}

type stubLifecycleSpec struct {
	base.Specer
	getValidBackupErr  error
	getValidRestoreErr error
	createPartialCalls atomic.Int32
	checkBackupDone    bool
	checkBackupErr     error
}

func (s *stubLifecycleSpec) GetValidBackupJob(string) (string, error) {
	return "", s.getValidBackupErr
}

func (s *stubLifecycleSpec) GetValidRestoreJob(string) (string, error) {
	return "", s.getValidRestoreErr
}

func (s *stubLifecycleSpec) CreatePartialSnapshot(string, string, []string) error {
	s.createPartialCalls.Add(1)
	return nil
}

func (s *stubLifecycleSpec) CheckBackupFinished(string) (bool, error) {
	return s.checkBackupDone, s.checkBackupErr
}

type stubLockBinlogRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc
}

func (r *stubLockBinlogRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }
func (r *stubLockBinlogRpc) LockBinlog(_ *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	return &festruct.TLockBinlogResult_{
		Status:          &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		LockedCommitSeq: &commitSeq,
	}, nil
}

func TestFullSyncEmptySourceDBDoesNotLeakBackupPermit(t *testing.T) {
	oldLimit := flagMaxBackupRestoreConcurrencyPerTarget
	flagMaxBackupRestoreConcurrencyPerTarget = 1
	defer func() { flagMaxBackupRestoreConcurrencyPerTarget = oldLimit }()

	db := newLifecycleTestSQLite(t)
	limiter := newBackupRestoreLimiter()
	factory := &Factory{IRpcFactory: &stubLockBinlogRpc{}, backupRestoreLimiter: limiter}

	srcSpec := base.Spec{Frontend: base.Frontend{Host: "10.0.0.1", Port: "9030", ThriftPort: "9020"}, Database: "empty_db"}
	p1 := NewJobProgress("job1", DBSync, db)
	p1.NextWithPersist(0, DBFullSync, BeginCreateSnapshot, "")
	job1 := &Job{
		Name:     "job1",
		SyncType: DBSync,
		Src:      srcSpec,
		ISrc:     &stubLifecycleSpec{},
		srcMeta:  &emptySrcMeta{},
		db:       db,
		progress: p1,
		factory:  factory,
	}

	// Repeated empty-DB fullSync rounds must never leak the backup permit.
	for i := 0; i < 5; i++ {
		require.NoError(t, job1.fullSync())
		require.Empty(t, job1.syncPermitKey)
	}

	// Another job targeting the same upstream must immediately acquire the permit.
	job2 := &Job{Name: "job2", SyncType: DBSync, Src: srcSpec, factory: factory}
	key := buildBackupRestoreLimitKey(backupLimitResource, srcSpec)
	require.True(t, job2.tryAcquirePermit(key))
	job2.releasePermit()
}

func TestFullSyncRestoreGetValidJobErrorReleasesPermit(t *testing.T) {
	oldLimit := flagMaxBackupRestoreConcurrencyPerTarget
	flagMaxBackupRestoreConcurrencyPerTarget = 1
	defer func() { flagMaxBackupRestoreConcurrencyPerTarget = oldLimit }()

	db := newLifecycleTestSQLite(t)
	limiter := newBackupRestoreLimiter()
	factory := &Factory{backupRestoreLimiter: limiter}

	destSpec := base.Spec{Frontend: base.Frontend{Host: "10.0.0.2", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"}
	p1 := NewJobProgress("job1", DBSync, db)
	p1.SyncState = DBFullSync
	p1.SubSyncState = RestoreSnapshot
	p1.PersistData = `{"snapshot_name":"snap1"}`

	job1 := &Job{
		Name:     "job1",
		SyncType: DBSync,
		Dest:     destSpec,
		IDest:    &stubLifecycleSpec{getValidRestoreErr: errors.New("temporary show restore err")},
		db:       db,
		progress: p1,
		factory:  factory,
	}

	// RestoreSnapshot returns nil on GetValidRestoreJob error without advancing state; permit must be released.
	require.NoError(t, job1.fullSync())
	require.Empty(t, job1.syncPermitKey)

	job2 := &Job{Name: "job2", SyncType: DBSync, Dest: destSpec, factory: factory}
	key := buildBackupRestoreLimitKey(restoreLimitResource, destSpec)
	require.True(t, job2.tryAcquirePermit(key))
	job2.releasePermit()
}

func TestPartialSyncUsesBackupRestoreLimiter(t *testing.T) {
	oldLimit := flagMaxBackupRestoreConcurrencyPerTarget
	flagMaxBackupRestoreConcurrencyPerTarget = 1
	defer func() { flagMaxBackupRestoreConcurrencyPerTarget = oldLimit }()

	db := newLifecycleTestSQLite(t)
	limiter := newBackupRestoreLimiter()
	factory := &Factory{backupRestoreLimiter: limiter}

	srcSpec := base.Spec{Frontend: base.Frontend{Host: "10.0.0.3", Port: "9030", ThriftPort: "9020"}, Database: "db1", Table: "t1"}

	spec1 := &stubLifecycleSpec{checkBackupDone: false}
	p1 := NewJobProgress("pjob1", TableSync, db)
	p1.SyncState = TablePartialSync
	p1.SubSyncState = BeginCreateSnapshot
	p1.PartialSyncData = &JobPartialSyncData{TableId: 1, Table: "t1"}
	job1 := &Job{
		Name:     "pjob1",
		SyncType: TableSync,
		Src:      srcSpec,
		ISrc:     spec1,
		db:       db,
		progress: p1,
		factory:  factory,
	}

	spec2 := &stubLifecycleSpec{}
	p2 := NewJobProgress("pjob2", TableSync, db)
	p2.SyncState = TablePartialSync
	p2.SubSyncState = BeginCreateSnapshot
	p2.PartialSyncData = &JobPartialSyncData{TableId: 2, Table: "t1"}
	job2 := &Job{
		Name:     "pjob2",
		SyncType: TableSync,
		Src:      srcSpec,
		ISrc:     spec2,
		db:       db,
		progress: p2,
		factory:  factory,
	}

	// job1 acquires the single backup permit and transitions to WaitBackupDone.
	require.NoError(t, job1.partialSync())
	require.Equal(t, int32(1), spec1.createPartialCalls.Load())
	require.Equal(t, WaitBackupDone, job1.progress.SubSyncState)
	require.NotEmpty(t, job1.syncPermitKey)

	// job2 must be throttled by the limiter and must not launch a concurrent partial backup.
	require.NoError(t, job2.partialSync())
	require.Equal(t, int32(0), spec2.createPartialCalls.Load())
	require.Equal(t, BeginCreateSnapshot, job2.progress.SubSyncState)
	require.Empty(t, job2.syncPermitKey)

	// When job1's backup check returns an error, it must release its permit so job2 can proceed.
	spec1.checkBackupErr = errors.New("backup failed")
	require.Error(t, job1.partialSync())
	require.Empty(t, job1.syncPermitKey)

	require.NoError(t, job2.partialSync())
	require.Equal(t, int32(1), spec2.createPartialCalls.Load())
	require.Equal(t, WaitBackupDone, job2.progress.SubSyncState)
	job2.releasePermit()
}

type blockingFrontendsMeta struct {
	Metaer
	entered chan struct{}
	release chan struct{}
	err     error
}

func (m *blockingFrontendsMeta) GetFrontends() ([]*base.Frontend, error) {
	close(m.entered)
	<-m.release
	return nil, m.err
}

func TestAddJobFirstRunDoesNotHoldJobManagerLock(t *testing.T) {
	db := newLifecycleTestSQLite(t)
	factory := NewFactory(nil, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory)
	jm := NewJobManager(db, factory, "A")

	existing, err := NewJobFromJson(lifecycleMinimalJobJSON("existing_job", TableSync, JobRunning), db, factory)
	require.NoError(t, err)
	jm.jobs["existing_job"] = existing
	jm.refreshJobsViewLocked()

	meta := &blockingFrontendsMeta{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     errors.New("fe unreachable"),
	}
	slowJob := &Job{
		Name:    "slow_job",
		srcMeta: meta,
	}

	addErrCh := make(chan error, 1)
	go func() {
		addErrCh <- jm.AddJob(slowJob)
	}()

	// Wait until AddJob is inside FirstRun().
	select {
	case <-meta.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("AddJob did not enter FirstRun()")
	}

	// Management operations acquiring jm.lock (RLock and Lock) must not block while FirstRun() is running.
	opsDone := make(chan struct{})
	go func() {
		defer close(opsDone)
		jobs := jm.ListJobs()
		require.Len(t, jobs, 1)
		_, statusErr := jm.GetJobStatus("existing_job")
		require.NoError(t, statusErr)
		// Duplicate concurrent AddJob with the same name must fail fast without entering FirstRun().
		dupErr := jm.AddJob(&Job{Name: "slow_job"})
		require.Error(t, dupErr)
		require.Contains(t, dupErr.Error(), errJobExist.Error())
	}()

	select {
	case <-opsDone:
	case <-time.After(2 * time.Second):
		t.Fatal("JobManager operations blocked while AddJob.FirstRun() was in progress")
	}

	// Unblock FirstRun() with an error and verify pendingAdds is cleaned up.
	close(meta.release)
	require.ErrorContains(t, <-addErrCh, "fe unreachable")

	// A subsequent attempt with the same name must not be stuck as pending.
	retryMeta := &blockingFrontendsMeta{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     errors.New("second attempt failed"),
	}
	close(retryMeta.release)
	err = jm.AddJob(&Job{Name: "slow_job", srcMeta: retryMeta})
	require.ErrorContains(t, err, "second attempt failed")
}
