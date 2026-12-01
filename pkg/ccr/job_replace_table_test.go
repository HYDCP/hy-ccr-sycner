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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle" // registers the separated handles, like cmd/ccr_syncer
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

const (
	replaceJobName       = "replace_table_job"
	replaceOriginTableId = int64(1001)
	replaceNewTableId    = int64(2002)
	replaceCommitSeq     = int64(300)
)

// recordingDB records the order of job info / progress writes, and can fail UpdateJob.
type recordingDB struct {
	storage.DB
	writes        []string
	failUpdateJob bool
}

func (db *recordingDB) UpdateJob(jobName string, jobInfo string) error {
	db.writes = append(db.writes, "job")
	if db.failUpdateJob {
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
// The stored table id is corrected later: without a restart, the in-memory id is already new
// and the full sync stores it when it finishes; after a restart, the job reads back the old id
// and the table id check in GetSnapshotInfo switches to the new one.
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
