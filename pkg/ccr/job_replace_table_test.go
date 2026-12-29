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
package ccr_test

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle" // registers the separated handles, like cmd/ccr_syncer
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

const (
	replaceJobName        = "replace_table_job"
	replaceOriginTableId  = int64(1001)
	replaceNewTableId     = int64(2002)
	replaceCommitSeq      = int64(300)
	replaceSnapshotSeq    = int64(350)
	replaceDestOldTableId = int64(3003)
	replaceDestNewTableId = int64(3004)
)

// recordingDB records the order of job info / progress writes, and can fail UpdateJob.
type recordingDB struct {
	storage.DB
	writes             []string
	failUpdateJob      bool
	failUpdateJobCount int
}

func (db *recordingDB) UpdateJob(jobName string, jobInfo string) error {
	db.writes = append(db.writes, "job")
	if db.failUpdateJob {
		return errors.New("injected UpdateJob failure")
	}
	if db.failUpdateJobCount > 0 {
		db.failUpdateJobCount--
		return errors.New("injected UpdateJob failure")
	}
	return db.DB.UpdateJob(jobName, jobInfo)
}

func (db *recordingDB) UpdateProgress(jobName string, progress string) error {
	db.writes = append(db.writes, "progress")
	return db.DB.UpdateProgress(jobName, progress)
}

func newReplaceTableJob(t *testing.T) (*ccr.Job, *recordingDB) {
	sqlite, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	require.NoError(t, err)
	db := &recordingDB{DB: sqlite}

	job, err := ccr.NewTableSyncJobForTest(replaceJobName, db,
		base.Spec{Database: "src_db", Table: "tbl", TableId: replaceOriginTableId},
		base.Spec{Database: "dest_db", Table: "tbl", TableId: 3003},
		replaceCommitSeq-1)
	require.NoError(t, err)
	db.writes = nil
	return job, db
}

func newReplaceTableBinlog() *festruct.TBinlog {
	// A non-swap replace: tbl_tmp (id 2002) replaces tbl (id 1001) and takes its name.
	data := fmt.Sprintf(`{"dbId":1,"origTblId":%d,"origTblName":"tbl","newTblName":%d,`+
		`"actualNewTblName":"tbl_tmp","swapTable":false,"isForce":false}`,
		replaceOriginTableId, replaceNewTableId)
	binlog := festruct.NewTBinlog()
	binlogType := festruct.TBinlogType_REPLACE_TABLE
	commitSeq := replaceCommitSeq
	binlog.Type = &binlogType
	binlog.CommitSeq = &commitSeq
	binlog.Data = &data
	return binlog
}

func storedSrcTableId(t *testing.T, db storage.DB) int64 {
	data, err := db.GetJobInfo(replaceJobName)
	require.NoError(t, err)
	var job ccr.Job
	require.NoError(t, json.Unmarshal([]byte(data), &job))
	return job.Src.TableId
}

func requireStoredFullSync(t *testing.T, db storage.DB) {
	progress, err := ccr.NewJobProgressFromJson(replaceJobName, db)
	require.NoError(t, err)
	require.Equal(t, ccr.TableFullSync, progress.SyncState)
	require.Equal(t, ccr.BeginCreateSnapshot, progress.SubSyncState)
	require.Equal(t, replaceCommitSeq, progress.CommitSeq)
}

// A table sync job must persist the new src table id when it handles a REPLACE_TABLE binlog,
// otherwise get_lag, job_list and the metrics collector query the dropped table id until the
// full sync finishes. Both handle implementations are covered: the switch in job.go (default
// of the 3.0 line) and pkg/ccr/handle (-feature_seperated_handles=true).
func TestReplaceTableInTableSyncPersistsNewSrcTableId(t *testing.T) {
	for _, seperatedHandles := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperatedHandles), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperatedHandles)()
			job, db := newReplaceTableJob(t)

			require.NoError(t, job.HandleBinlogForTest(newReplaceTableBinlog()))

			require.Equal(t, replaceNewTableId, job.Src.TableId)
			require.Equal(t, replaceNewTableId, storedSrcTableId(t, db))
			requireStoredFullSync(t, db)

			// The full sync progress must be stored before the new table id: a stop in between
			// then resumes the full sync, instead of resuming the incremental sync with the new
			// table id, which never sees the REPLACE_TABLE binlog (recorded under the old id).
			require.GreaterOrEqual(t, len(db.writes), 2, "writes: %v", db.writes)
			require.Equal(t, "job", db.writes[len(db.writes)-1], "writes: %v", db.writes)
			require.Equal(t, "progress", db.writes[len(db.writes)-2], "writes: %v", db.writes)
		})
	}
}

// A REPLACE_TABLE binlog whose state is unknown (its handling failed or the syncer stopped, and
// the progress was rolled back) is handled again by a table sync job: switching the src table
// id changes nothing in the dest cluster. Before, it only started a full sync with the old
// table id, which took one more full sync to switch to the new table id.
//
// The state check runs ReplaceTableHandle.IsBinlogCommitted under both flag values, because
// pkg/ccr/handle is registered here as in ccr_syncer; the copy in Job.determineBinlogState is
// only reached without that registration and is not covered.
func TestReplaceTableInTableSyncStateUnknown(t *testing.T) {
	for _, seperatedHandles := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperatedHandles), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperatedHandles)()
			job, db := newReplaceTableJob(t)
			progress := job.GetJobProgress()
			progress.StartHandle(replaceCommitSeq)
			progress.Rollback()
			require.Equal(t, replaceCommitSeq, progress.UnknownCommitSeq)

			require.NoError(t, job.HandleBinlogForTest(newReplaceTableBinlog()))

			require.Equal(t, replaceNewTableId, job.Src.TableId)
			require.Equal(t, replaceNewTableId, storedSrcTableId(t, db))
			requireStoredFullSync(t, db)
		})
	}
}

// Failing to persist the job info must not fail the binlog: the full sync is already stored.
// The stored table id is corrected later: without a restart, the full sync retries persisting
// it and blocks advancing to PersistRestoreInfo until it is stored; after an earlier restart,
// the job reads back the old id and the table id check in GetSnapshotInfo switches to the new one.
func TestReplaceTableInTableSyncPersistJobFailure(t *testing.T) {
	for _, seperatedHandles := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperatedHandles), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperatedHandles)()
			job, db := newReplaceTableJob(t)
			db.failUpdateJob = true

			require.NoError(t, job.HandleBinlogForTest(newReplaceTableBinlog()))

			require.Equal(t, replaceNewTableId, job.Src.TableId)
			require.Equal(t, replaceOriginTableId, storedSrcTableId(t, db))
			requireStoredFullSync(t, db)
		})
	}
}

// A db sync job keeps its behaviour for a REPLACE_TABLE binlog whose state is unknown: it
// cannot tell whether the dest cluster replaced the table, so it starts a full sync instead of
// handling the binlog again, and it does not touch the stored job info.
func TestReplaceTableInDBSyncStateUnknown(t *testing.T) {
	for _, seperatedHandles := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperatedHandles), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperatedHandles)()
			sqlite, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
			require.NoError(t, err)
			db := &recordingDB{DB: sqlite}
			job, err := ccr.NewDBSyncJobForTest(replaceJobName, db,
				base.Spec{Database: "src_db"}, base.Spec{Database: "dest_db"}, replaceCommitSeq-1)
			require.NoError(t, err)
			progress := job.GetJobProgress()
			progress.StartHandle(replaceCommitSeq)
			progress.Rollback()
			require.Equal(t, replaceCommitSeq, progress.UnknownCommitSeq)
			db.writes = nil

			require.NoError(t, job.HandleBinlogForTest(newReplaceTableBinlog()))

			require.NotContains(t, db.writes, "job", "writes: %v", db.writes)
			stored, err := ccr.NewJobProgressFromJson(replaceJobName, db)
			require.NoError(t, err)
			require.Equal(t, ccr.DBFullSync, stored.SyncState)
			require.Equal(t, ccr.BeginCreateSnapshot, stored.SubSyncState)
			require.Equal(t, replaceCommitSeq, stored.CommitSeq)
		})
	}
}

type getBinlogReq struct {
	tableId       int64
	prevCommitSeq int64
}

type fakeReplaceFeRpc struct {
	expiry                    int64
	backups, restores, checks int
	mismatch, evicted         bool
	alias, replaced           string
	rpc.IFeRpc
	snapshotJobInfo []byte
	getBinlogReqs   []getBinlogReq
}

func (f *fakeReplaceFeRpc) LockBinlog(spec *base.Spec, jobUniqueId string, tableId int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	return &festruct.TLockBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (f *fakeReplaceFeRpc) GetSnapshot(spec *base.Spec, labelName string, compress bool) (*festruct.TGetSnapshotResult_, error) {
	compressed := false
	return &festruct.TGetSnapshotResult_{
		Status:     &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		JobInfo:    append([]byte(nil), f.snapshotJobInfo...),
		Meta:       []byte("{}"),
		Compressed: &compressed,
		ExpiredAt:  &f.expiry,
	}, nil
}

func (f *fakeReplaceFeRpc) RestoreSnapshot(spec *base.Spec, req *rpc.RestoreSnapshotRequest) (*festruct.TRestoreSnapshotResult_, error) {
	f.restores++
	for _, ref := range req.TableRefs {
		if ref.GetAliasName() != "" {
			f.alias = ref.GetAliasName()
		}
	}
	return &festruct.TRestoreSnapshotResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (f *fakeReplaceFeRpc) GetBinlog(spec *base.Spec, commitSeq, numAcquired int64) (*festruct.TGetBinlogResult_, error) {
	f.getBinlogReqs = append(f.getBinlogReqs, getBinlogReq{
		tableId:       spec.TableId,
		prevCommitSeq: commitSeq,
	})
	if spec.TableId == replaceOriginTableId {
		return &festruct.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_NOT_FOUND_TABLE},
		}, nil
	}
	return &festruct.TGetBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
	}, nil
}

type fakeReplaceRpcFactory struct {
	rpc.IRpcFactory
	feRpc rpc.IFeRpc
}

func (f *fakeReplaceRpcFactory) NewFeRpc(spec *base.Spec) (rpc.IFeRpc, error) {
	return f.feRpc, nil
}

type fakeReplaceSpecer struct {
	base.Specer
	fe *fakeReplaceFeRpc
}

func (s *fakeReplaceSpecer) GetValidBackupJob(string) (string, error)          { return "", nil }
func (s *fakeReplaceSpecer) CreateSnapshot(string, []string) error             { s.fe.backups++; return nil }
func (s *fakeReplaceSpecer) CheckBackupFinished(string) (bool, error)          { return true, nil }
func (s *fakeReplaceSpecer) GetValidRestoreJob(string) (string, error)         { return "", nil }
func (s *fakeReplaceSpecer) IsEnableRestoreSnapshotCompression() (bool, error) { return false, nil }
func (s *fakeReplaceSpecer) CheckRestoreFinished(string) (bool, error) {
	s.fe.checks++
	if s.fe.evicted {
		return false, errors.New("no restore state found")
	}
	if s.fe.mismatch && s.fe.checks == 1 {
		return false, base.ErrRestoreSignatureNotMatched
	}
	return true, nil
}
func (s *fakeReplaceSpecer) CancelRestoreIfExists(string) error { return nil }
func (s *fakeReplaceSpecer) CheckTableExistsByName(name string) (bool, error) {
	return name == s.fe.alias, nil
}
func (s *fakeReplaceSpecer) ReplaceTable(alias, target string, swap bool) error {
	if alias != s.fe.alias || target != "tbl" || swap {
		return errors.New("unexpected alias replacement")
	}
	s.fe.replaced = alias
	s.fe.alias = ""
	return nil
}

type fakeReplaceSpecerFactory struct{ fe *fakeReplaceFeRpc }

func (f *fakeReplaceSpecerFactory) NewSpecer(spec *base.Spec) base.Specer {
	return &fakeReplaceSpecer{fe: f.fe}
}

type fakeReplaceMeta struct {
	ccr.Metaer
	destTableId         int64
	failUpdateTableOnce bool
}

func (m *fakeReplaceMeta) GetMasterToken(rpc.IRpcFactory) (string, error) {
	return "fake-master-token", nil
}

func (m *fakeReplaceMeta) GetBackends() ([]*base.Backend, error) {
	return nil, nil
}

func (m *fakeReplaceMeta) ClearTablesCache() {}

func (m *fakeReplaceMeta) UpdateTable(tableName string, tableId int64) (*ccr.TableMeta, error) {
	if m.failUpdateTableOnce {
		m.failUpdateTableOnce = false
		return nil, errors.New("simulated restart before PersistRestoreInfo persistJob")
	}
	return &ccr.TableMeta{Id: m.destTableId, Name: tableName}, nil
}

type fakeReplaceMetaFactory struct {
	srcMeta  ccr.Metaer
	destMeta ccr.Metaer
}

func (f *fakeReplaceMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Database == "src_db" {
		return f.srcMeta
	}
	return f.destMeta
}

type replaceFullSyncEnv struct {
	db       *recordingDB
	feRpc    *fakeReplaceFeRpc
	destMeta *fakeReplaceMeta
	factory  *ccr.Factory
	job      *ccr.Job
}

func newReplaceFullSyncEnv(t *testing.T) *replaceFullSyncEnv {
	t.Helper()
	sqlite, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	require.NoError(t, err)
	db := &recordingDB{DB: sqlite}

	jobInfoBytes := []byte(fmt.Sprintf(
		`{"backup_objects":{"tbl":{"id":%d}},"table_commit_seq_map":{"%d":%d}}`,
		replaceNewTableId, replaceNewTableId, replaceSnapshotSeq,
	))
	feRpc := &fakeReplaceFeRpc{snapshotJobInfo: jobInfoBytes}
	srcMeta := &fakeReplaceMeta{}
	destMeta := &fakeReplaceMeta{destTableId: replaceDestNewTableId}
	factory := ccr.NewFactory(
		&fakeReplaceRpcFactory{feRpc: feRpc},
		&fakeReplaceMetaFactory{srcMeta: srcMeta, destMeta: destMeta},
		&fakeReplaceSpecerFactory{fe: feRpc},
		nil,
	)

	job, err := ccr.NewTableSyncJobWithFactoryForTest(replaceJobName, db, factory,
		base.Spec{Database: "src_db", Table: "tbl", TableId: replaceOriginTableId},
		base.Spec{Database: "dest_db", Table: "tbl", TableId: replaceDestOldTableId},
		replaceCommitSeq-1)
	require.NoError(t, err)
	db.writes = nil

	return &replaceFullSyncEnv{
		db:       db,
		feRpc:    feRpc,
		destMeta: destMeta,
		factory:  factory,
		job:      job,
	}
}

// Regression test for restarting at the PersistRestoreInfo checkpoint after the initial
// UpdateJob in ResetSrcTableIdAndNewSnapshot failed:
//  1. REPLACE_TABLE (swap=false) switches the in-memory src table id from 1001 to 2002,
//     persists the full sync progress, and hits a transient UpdateJob failure.
//  2. The full sync advances through GetSnapshotInfo (passing because in-memory id is 2002)
//     to WaitRestoreDone and persists PersistRestoreInfo with commit seq 350.
//  3. The syncer restarts before PersistRestoreInfo calls persistJob.
//
// Without persisting the new src table id before writing PersistRestoreInfo, the restarted
// job reloads the old id (1001), skips GetSnapshotInfo, switches to incremental sync with
// (1001, 350), and loops on BINLOG_NOT_FOUND_TABLE. Both pipeline modes must query (2002, 350).
func TestReplaceTableInTableSyncRestartAtPersistRestoreInfoAfterInitialUpdateJobFailure(t *testing.T) {
	for _, pipelineCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_pipeline_commit=%t", pipelineCommit), func(t *testing.T) {
			defer ccr.SetFeaturePipelineCommitForTest(pipelineCommit)()

			env := newReplaceFullSyncEnv(t)
			env.db.failUpdateJobCount = 1

			// Step 1: handle REPLACE_TABLE with the first UpdateJob failing.
			require.NoError(t, env.job.HandleBinlogForTest(newReplaceTableBinlog()))
			require.Equal(t, replaceNewTableId, env.job.Src.TableId)
			require.Equal(t, replaceOriginTableId, storedSrcTableId(t, env.db))
			requireStoredFullSync(t, env.db)

			// Step 2: drive the full sync to PersistRestoreInfo, then abort inside
			// PersistRestoreInfo before its persistJob runs to simulate a crash/restart.
			env.destMeta.failUpdateTableOnce = true
			// Tick 1: BeginCreateSnapshot -> WaitBackupDone.
			require.NoError(t, env.job.SyncOnceForTest())
			// Tick 2: WaitBackupDone -> GetSnapshotInfo -> AddExtraInfo -> RestoreSnapshot -> WaitRestoreDone.
			require.NoError(t, env.job.SyncOnceForTest())
			// Tick 3: WaitRestoreDone -> persists PersistRestoreInfo -> recurses into PersistRestoreInfo
			// and stops at UpdateTable before PersistRestoreInfo's persistJob.
			err := env.job.SyncOnceForTest()
			require.Error(t, err)

			// Verify the persisted checkpoint is indeed PersistRestoreInfo at the new snapshot seq,
			// and the new src table id is already stored before PersistRestoreInfo was persisted.
			require.Equal(t, replaceNewTableId, storedSrcTableId(t, env.db))
			storedProgress, err := ccr.NewJobProgressFromJson(replaceJobName, env.db)
			require.NoError(t, err)
			require.Equal(t, ccr.TableFullSync, storedProgress.SyncState)
			require.Equal(t, ccr.PersistRestoreInfo, storedProgress.SubSyncState)
			require.Equal(t, replaceSnapshotSeq, storedProgress.CommitSeq)

			// Step 3: simulate syncer restart from SQLite.
			restartedJob, err := ccr.ReloadJobForTest(replaceJobName, env.db, env.factory)
			require.NoError(t, err)

			// Tick 4: finish PersistRestoreInfo and switch to TableIncrementalSync.
			require.NoError(t, restartedJob.SyncOnceForTest())
			storedProgress, err = ccr.NewJobProgressFromJson(replaceJobName, env.db)
			require.NoError(t, err)
			require.Equal(t, ccr.TableIncrementalSync, storedProgress.SyncState)
			require.Equal(t, replaceSnapshotSeq, storedProgress.CommitSeq)

			// Tick 5: first incremental sync request after recovery must use the new table id.
			require.NoError(t, restartedJob.SyncOnceForTest())
			require.NotEmpty(t, env.feRpc.getBinlogReqs)
			require.Equal(t, getBinlogReq{
				tableId:       replaceNewTableId,
				prevCommitSeq: replaceSnapshotSeq,
			}, env.feRpc.getBinlogReqs[0])
		})
	}
}

// If UpdateJob keeps failing, WaitRestoreDone must not advance the stored checkpoint to
// PersistRestoreInfo; once UpdateJob recovers, the retry persists the new src table id before
// advancing, so a subsequent restart resumes with the new id.
func TestReplaceTableInTableSyncBlocksPersistRestoreInfoUntilSrcTableIdPersisted(t *testing.T) {
	env := newReplaceFullSyncEnv(t)
	env.db.failUpdateJob = true

	require.NoError(t, env.job.HandleBinlogForTest(newReplaceTableBinlog()))
	require.Equal(t, replaceOriginTableId, storedSrcTableId(t, env.db))

	// BeginCreateSnapshot -> WaitBackupDone -> GetSnapshotInfo -> RestoreSnapshot -> WaitRestoreDone.
	require.NoError(t, env.job.SyncOnceForTest())
	require.NoError(t, env.job.SyncOnceForTest())

	// WaitRestoreDone must fail and keep the persisted checkpoint before PersistRestoreInfo.
	require.Error(t, env.job.SyncOnceForTest())
	storedProgress, err := ccr.NewJobProgressFromJson(replaceJobName, env.db)
	require.NoError(t, err)
	require.Equal(t, ccr.TableFullSync, storedProgress.SyncState)
	require.Equal(t, ccr.GetSnapshotInfo, storedProgress.SubSyncState)
	require.Equal(t, replaceOriginTableId, storedSrcTableId(t, env.db))

	// Once UpdateJob recovers, WaitRestoreDone persists the new table id and advances.
	env.db.failUpdateJob = false
	env.destMeta.failUpdateTableOnce = true
	require.Error(t, env.job.SyncOnceForTest())

	require.Equal(t, replaceNewTableId, storedSrcTableId(t, env.db))
	storedProgress, err = ccr.NewJobProgressFromJson(replaceJobName, env.db)
	require.NoError(t, err)
	require.Equal(t, ccr.PersistRestoreInfo, storedProgress.SubSyncState)

	// Restarting now recovers the new src table id.
	restartedJob, err := ccr.ReloadJobForTest(replaceJobName, env.db, env.factory)
	require.NoError(t, err)
	require.NoError(t, restartedJob.SyncOnceForTest())
	require.NoError(t, restartedJob.SyncOnceForTest())
	require.NotEmpty(t, env.feRpc.getBinlogReqs)
	require.Equal(t, getBinlogReq{
		tableId:       replaceNewTableId,
		prevCommitSeq: replaceSnapshotSeq,
	}, env.feRpc.getBinlogReqs[0])
}

func TestReplaceTableRetriesOnlyMetadataAfterRestore(t *testing.T) {
	for _, scenario := range []string{"expired", "evicted", "expired-alias"} {
		t.Run(scenario, func(t *testing.T) {
			env := newReplaceFullSyncEnv(t)
			fe := env.feRpc
			fe.mismatch = scenario == "expired-alias"
			if fe.mismatch {
				const name = "feature_restore_replace_diff_schema"
				old := flag.Lookup(name).Value.String()
				defer flag.Set(name, old)
				require.NoError(t, flag.Set(name, "false"))
			}
			env.db.failUpdateJob = true
			require.NoError(t, env.job.HandleBinlogForTest(newReplaceTableBinlog()))
			require.NoError(t, env.job.SyncOnceForTest())
			require.NoError(t, env.job.SyncOnceForTest())
			if fe.mismatch {
				require.NoError(t, env.job.SyncOnceForTest())
			}
			require.ErrorContains(t, env.job.SyncOnceForTest(), "before PersistRestoreInfo")
			alias := fe.alias
			expected := 1
			if fe.mismatch {
				require.NotEmpty(t, alias)
				expected++
			}
			if scenario == "evicted" {
				fe.evicted = true
			} else {
				fe.expiry = 1
			}
			env.db.failUpdateJob = false
			require.NoError(t, env.job.SyncOnceForTest())
			require.NoError(t, env.job.SyncOnceForTest())
			require.Equal(t, 1, fe.backups)
			require.Equal(t, expected, fe.restores)
			require.Equal(t, expected, fe.checks)
			require.Equal(t, alias, fe.replaced)
			require.Empty(t, fe.alias)
			require.NotEmpty(t, fe.getBinlogReqs)
			require.Equal(t, getBinlogReq{tableId: replaceNewTableId, prevCommitSeq: replaceSnapshotSeq}, fe.getBinlogReqs[0])
		})
	}
}
