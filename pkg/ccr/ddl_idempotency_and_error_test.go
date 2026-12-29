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
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

func newDDLTestDB(t *testing.T, mode SyncType, state SyncState, seq int64) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ddl_test.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	require.NoError(t, db.AddJob("ddl_job", "{}", "S1"))
	p := NewJobProgress("ddl_job", mode, db)
	p.NextWithPersist(seq, state, Done, "")
	return db
}

func reloadDDLTestProgress(t *testing.T, db storage.DB) *JobProgress {
	t.Helper()
	p, err := NewJobProgressFromJson("ddl_job", db)
	require.NoError(t, err)
	p.LockedCommitSeq = p.PrevCommitSeq
	return p
}

type ddlStubSpec struct {
	base.Specer
	alterViewErr     error
	droppedRollups   []string
	renamedRollups   []string
	existingRollups  map[string]bool
	lightningChanges []string
	expectedTable    string
}

func (s *ddlStubSpec) AlterViewDef(srcDatabase, viewName string, alterView *record.AlterView) error {
	return s.alterViewErr
}

func (s *ddlStubSpec) DropRollup(destTableName, rollupName string) error {
	s.droppedRollups = append(s.droppedRollups, fmt.Sprintf("%s.%s", destTableName, rollupName))
	if s.expectedTable != "" && destTableName != s.expectedTable {
		return fmt.Errorf("errCode = 2, detailMessage = Unknown table '%s'", destTableName)
	}
	if s.existingRollups != nil {
		if !s.existingRollups[rollupName] {
			return fmt.Errorf("errCode = 2, detailMessage = Materialized view [%s] does not exist", rollupName)
		}
		delete(s.existingRollups, rollupName)
	}
	return nil
}

func (s *ddlStubSpec) RenameRollup(destTableName, oldRollup, newRollup string) error {
	s.renamedRollups = append(s.renamedRollups, fmt.Sprintf("%s:%s->%s", destTableName, oldRollup, newRollup))
	if s.existingRollups != nil && s.existingRollups[oldRollup] {
		delete(s.existingRollups, oldRollup)
		s.existingRollups[newRollup] = true
	}
	return nil
}

func (s *ddlStubSpec) LightningSchemaChange(srcDatabase string, tableAlias string, changes *record.ModifyTableAddOrDropColumns) error {
	s.lightningChanges = append(s.lightningChanges, changes.RawSql)
	return nil
}

type ddlStubMeta struct {
	Metaer
	tableNames    map[int64]string
	tableNameErr  error
	descAllResult map[string]*MaterializedIndexDesc
}

func (m *ddlStubMeta) GetTableNameById(tableId int64) (string, error) {
	if m.tableNameErr != nil {
		return "", m.tableNameErr
	}
	return m.tableNames[tableId], nil
}

func (m *ddlStubMeta) DescribeTableAll(tableName string) (map[string]*MaterializedIndexDesc, error) {
	return m.descAllResult, nil
}

type ddlStubRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	binlogs map[int64]*fe.TBinlog
}

func (r *ddlStubRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }

func (r *ddlStubRpc) GetBinlog(_ *base.Spec, prevCommitSeq, _ int64) (*fe.TGetBinlogResult_, error) {
	targetSeq := prevCommitSeq + 1
	b, ok := r.binlogs[targetSeq]
	if !ok {
		return &fe.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_INTERNAL_ERROR, ErrorMsgs: []string{"binlog not found"}},
		}, nil
	}
	return &fe.TGetBinlogResult_{
		Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Binlogs: []*fe.TBinlog{b},
	}, nil
}

type ddlStubIngestMeta struct {
	IngestBinlogMetaer
	droppedIndexMap map[int64]int64
}

func (m *ddlStubIngestMeta) GetDroppedIndexMap() map[int64]int64 {
	return m.droppedIndexMap
}

func TestHandleAlterViewDefReturnsErrorOnNonUnknownColumn(t *testing.T) {
	t.Run("non_unknown_column_error_is_propagated", func(t *testing.T) {
		db := newDDLTestDB(t, DBSync, DBIncrementalSync, 200)
		p := reloadDDLTestProgress(t, db)
		p.TableMapping = map[int64]int64{10: 20}

		destSpec := &ddlStubSpec{alterViewErr: errors.New("connection refused / permission denied")}
		destMeta := &ddlStubMeta{tableNames: map[int64]string{20: "v1"}}
		j := &Job{
			Name:     "ddl_job",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			destMeta: destMeta,
			db:       db,
			progress: p,
		}

		seq := int64(201)
		typ := fe.TBinlogType_MODIFY_VIEW_DEF
		data := `{"dbId":1,"tableId":10,"inlineViewDef":"SELECT 1"}`
		binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

		err, back := j.handleBinlog(binlog)
		require.Error(t, err)
		require.Contains(t, err.Error(), "connection refused")
		require.False(t, back)

		after := reloadDDLTestProgress(t, db)
		require.Equal(t, int64(200), after.PrevCommitSeq, "PrevCommitSeq must not advance on AlterViewDef error")
	})

	t.Run("unknown_column_error_triggers_partial_snapshot", func(t *testing.T) {
		db := newDDLTestDB(t, DBSync, DBIncrementalSync, 200)
		p := reloadDDLTestProgress(t, db)
		p.TableMapping = map[int64]int64{10: 20}

		destSpec := &ddlStubSpec{alterViewErr: errors.New("Unknown column 'c_new' in 't1'")}
		destMeta := &ddlStubMeta{tableNames: map[int64]string{20: "v1"}}
		j := &Job{
			Name:     "ddl_job",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			destMeta: destMeta,
			db:       db,
			progress: p,
		}

		seq := int64(201)
		typ := fe.TBinlogType_MODIFY_VIEW_DEF
		data := `{"dbId":1,"tableId":10,"inlineViewDef":"SELECT c_new FROM t1"}`
		binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

		err, back := j.handleBinlog(binlog)
		require.NoError(t, err)
		require.True(t, back)

		after := reloadDDLTestProgress(t, db)
		require.Equal(t, DBPartialSync, after.SyncState)
		require.NotNil(t, after.PartialSyncData)
		require.True(t, after.PartialSyncData.IsView)
		require.Equal(t, "v1", after.PartialSyncData.Table)
	})
}

func TestHandleRenameRollupReturnsErrorOnMetaFailure(t *testing.T) {
	db := newDDLTestDB(t, DBSync, DBIncrementalSync, 300)
	p := reloadDDLTestProgress(t, db)
	p.TableMapping = map[int64]int64{10: 20}

	destMeta := &ddlStubMeta{tableNameErr: errors.New("FE metadata RPC timeout")}
	j := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		destMeta: destMeta,
		IDest:    &ddlStubSpec{},
		db:       db,
		progress: p,
	}

	seq := int64(301)
	typ := fe.TBinlogType_RENAME_ROLLUP
	data := `{"db":1,"tb":10,"ind":500,"oR":"r_old","nR":"r_new"}`
	binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	err, back := j.handleBinlog(binlog)
	require.Error(t, err)
	require.Contains(t, err.Error(), "FE metadata RPC timeout")
	require.False(t, back)

	after := reloadDDLTestProgress(t, db)
	require.Equal(t, int64(300), after.PrevCommitSeq, "PrevCommitSeq must not advance on RenameRollup meta error")
}

func TestDummyUnknownCommitSeqTriggersFullSync(t *testing.T) {
	for _, tc := range []struct {
		name      string
		syncType  SyncType
		initState SyncState
		wantState SyncState
	}{
		{"DBSync", DBSync, DBIncrementalSync, DBFullSync},
		{"TableSync", TableSync, TableIncrementalSync, TableFullSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newDDLTestDB(t, tc.syncType, tc.initState, 100)
			p := reloadDDLTestProgress(t, db)

			p.StartHandle(101)
			p.Rollback()
			reloaded := reloadDDLTestProgress(t, db)
			require.Equal(t, int64(101), reloaded.UnknownCommitSeq)

			j := &Job{
				Name:     "ddl_job",
				SyncType: tc.syncType,
				db:       db,
				progress: reloaded,
			}

			seq := int64(101)
			typ := fe.TBinlogType_DUMMY
			data := ""
			binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

			err, back := j.handleBinlog(binlog)
			require.NoError(t, err)
			require.True(t, back)

			after := reloadDDLTestProgress(t, db)
			require.Equal(t, tc.wantState, after.SyncState)
			require.Equal(t, BeginCreateSnapshot, after.SubSyncState)
			require.Equal(t, int64(101), after.CommitSeq)
		})
	}
}

func TestDetermineBinlogStateRespectsFeatureSeperatedHandles(t *testing.T) {
	db := newDDLTestDB(t, DBSync, DBIncrementalSync, 100)
	p := reloadDDLTestProgress(t, db)
	p.StartHandle(101)
	p.Rollback()

	j := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		db:       db,
		progress: p,
	}

	origTable, hadOrig := jobHandles[fe.TBinlogType_DUMMY]
	t.Cleanup(func() {
		if hadOrig {
			jobHandles[fe.TBinlogType_DUMMY] = origTable
		} else {
			delete(jobHandles, fe.TBinlogType_DUMMY)
		}
	})

	calledRegistered := false
	RegisterJobHandleMethodTable(fe.TBinlogType_DUMMY, JobHandleMethodTable{
		committed: func(*Job, *fe.TBinlog) (bool, error) {
			calledRegistered = true
			return false, nil
		},
	})

	seq := int64(101)
	typ := fe.TBinlogType_DUMMY
	data := ""
	binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	// featureSeperatedHandles=false: must NOT call registered handle table
	restore := SetFeatureSeperatedHandlesForTest(false)
	calledRegistered = false
	committed, err := j.determineBinlogState(binlog)
	restore()
	require.NoError(t, err)
	require.False(t, committed)
	require.False(t, calledRegistered, "determineBinlogState must ignore registered handle when feature_seperated_handles=false")

	// featureSeperatedHandles=true: MUST call registered handle table
	restore = SetFeatureSeperatedHandlesForTest(true)
	calledRegistered = false
	committed, err = j.determineBinlogState(binlog)
	restore()
	require.NoError(t, err)
	require.False(t, committed)
	require.True(t, calledRegistered, "determineBinlogState must call registered handle when feature_seperated_handles=true")
}

func TestIsModifyTableColumnsCommitted_HiddenColumnsAndAttributes(t *testing.T) {
	makeJob := func(t *testing.T, tableName string, destCols []ColumnDesc, seq int64) (*Job, *ddlStubSpec, storage.DB) {
		t.Helper()
		db := newDDLTestDB(t, DBSync, DBIncrementalSync, seq-1)
		p := reloadDDLTestProgress(t, db)
		p.TableMapping = map[int64]int64{10: 20}
		p.StartHandle(seq)
		p.Rollback()
		destSpec := &ddlStubSpec{}
		j := &Job{
			Name:     "ddl_job",
			SyncType: DBSync,
			IDest:    destSpec,
			destMeta: &ddlStubMeta{
				tableNames: map[int64]string{20: tableName},
				descAllResult: map[string]*MaterializedIndexDesc{
					tableName: {
						IndexName:  tableName,
						ColumnDesc: destCols,
					},
				},
			},
			db:       db,
			progress: p,
		}
		return j, destSpec, db
	}

	makeBinlog := func(seq int64, data string) *fe.TBinlog {
		typ := fe.TBinlogType_MODIFY_TABLE_ADD_OR_DROP_COLUMNS
		return &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}
	}

	t.Run("UniqueKey_hidden_column_committed_returns_true", func(t *testing.T) {
		j, _, _ := makeJob(t, "uk_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", Visible: true},
			{Name: "c2", Type: "INT", Visible: true},
			{Name: "__DORIS_DELETE_SIGN__", Type: "TINYINT", Visible: false},
			{Name: "__DORIS_VERSION_COL__", Type: "BIGINT", Visible: false},
		}, 401)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE uk_tbl ADD COLUMN c2 INT","indexSchemaMap":{"10":[{"name":"k1","visible":true},{"name":"c2","visible":true},{"name":"__DORIS_DELETE_SIGN__","visible":false}]}}`
		committed, err := j.determineBinlogState(makeBinlog(401, data))
		require.NoError(t, err)
		require.True(t, committed)
	})

	t.Run("UniqueKey_hidden_column_add_not_committed_returns_false", func(t *testing.T) {
		j, _, _ := makeJob(t, "uk_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", Visible: true},
			{Name: "__DORIS_DELETE_SIGN__", Type: "TINYINT", Visible: false},
		}, 402)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE uk_tbl ADD COLUMN c2 INT","indexSchemaMap":{"10":[{"name":"k1","visible":true,"type":{"type":"INT"}},{"name":"c2","visible":true,"type":{"type":"INT"}},{"name":"__DORIS_DELETE_SIGN__","visible":false}]}}`
		committed, err := j.determineBinlogState(makeBinlog(402, data))
		require.NoError(t, err)
		require.False(t, committed)
	})

	t.Run("UniqueKey_hidden_column_drop_not_committed_returns_false", func(t *testing.T) {
		j, _, _ := makeJob(t, "uk_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", Visible: true},
			{Name: "c2", Type: "INT", Visible: true},
			{Name: "__DORIS_DELETE_SIGN__", Type: "TINYINT", Visible: false},
		}, 403)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE uk_tbl DROP COLUMN c2","indexSchemaMap":{"10":[{"name":"k1","visible":true,"type":{"type":"INT"}},{"name":"__DORIS_DELETE_SIGN__","visible":false}]}}`
		committed, err := j.determineBinlogState(makeBinlog(403, data))
		require.NoError(t, err)
		require.False(t, committed)
	})

	t.Run("ModifyColumn_varchar_len_not_executed_returns_false_and_executes", func(t *testing.T) {
		j, destSpec, db := makeJob(t, "dup_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", Visible: true},
			{Name: "v1", Type: "VARCHAR(10)", Visible: true},
		}, 411)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE dup_tbl MODIFY COLUMN v1 VARCHAR(200)","indexSchemaMap":{"10":[{"name":"k1","visible":true,"type":{"type":"INT"}},{"name":"v1","visible":true,"type":{"type":"VARCHAR","len":200}}]}}`
		binlog := makeBinlog(411, data)

		err, _ := j.handleBinlog(binlog)
		require.NoError(t, err)
		require.Equal(t, []string{"ALTER TABLE dup_tbl MODIFY COLUMN v1 VARCHAR(200)"}, destSpec.lightningChanges)
		after := reloadDDLTestProgress(t, db)
		require.Equal(t, int64(411), after.PrevCommitSeq)
	})

	t.Run("ModifyColumn_varchar_len_already_executed_returns_true", func(t *testing.T) {
		j, destSpec, _ := makeJob(t, "dup_tbl", []ColumnDesc{
			{Name: "k1", Type: "int(11)", Visible: true},
			{Name: "v1", Type: "varchar(200)", Visible: true},
		}, 412)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE dup_tbl MODIFY COLUMN v1 VARCHAR(200)","indexSchemaMap":{"10":[{"name":"k1","visible":true,"type":{"type":"INT"}},{"name":"v1","visible":true,"type":{"type":"VARCHAR","len":200}}]}}`
		err, _ := j.handleBinlog(makeBinlog(412, data))
		require.NoError(t, err)
		require.Empty(t, destSpec.lightningChanges)
	})

	t.Run("ModifyColumn_decimal_precision_mismatch_and_match", func(t *testing.T) {
		j, _, _ := makeJob(t, "dec_tbl", []ColumnDesc{
			{Name: "d1", Type: "decimalv3(10, 2)", Visible: true},
		}, 413)
		notCommitted := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE dec_tbl MODIFY COLUMN d1 DECIMAL(20, 2)","indexSchemaMap":{"10":[{"name":"d1","visible":true,"type":{"type":"DECIMAL128","precision":20,"scale":2}}]}}`
		committed, err := j.determineBinlogState(makeBinlog(413, notCommitted))
		require.NoError(t, err)
		require.False(t, committed)

		alreadyCommitted := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE dec_tbl MODIFY COLUMN d1 DECIMAL(10, 2)","indexSchemaMap":{"10":[{"name":"d1","visible":true,"type":{"type":"DECIMAL64","precision":10,"scale":2}}]}}`
		committed, err = j.determineBinlogState(makeBinlog(413, alreadyCommitted))
		require.NoError(t, err)
		require.True(t, committed)
	})

	t.Run("ModifyColumn_nullability_and_default_and_datetime_scale", func(t *testing.T) {
		j, _, _ := makeJob(t, "attr_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", IsKey: true, IsNull: false, Default: "", Visible: true},
			{Name: "v1", Type: "VARCHAR(20)", IsNull: false, Default: "abc", Visible: true},
			{Name: "ts", Type: "datetime(3)", IsNull: true, Default: "", Visible: true},
		}, 414)

		// Nullability mismatch (v1 changed to NULL)
		nullChanged := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE attr_tbl MODIFY COLUMN v1 VARCHAR(20) NULL DEFAULT 'abc'","indexSchemaMap":{"10":[{"name":"k1","visible":true,"isKey":true,"isAllowNull":false,"type":{"type":"INT"}},{"name":"v1","visible":true,"isAllowNull":true,"defaultValue":"abc","type":{"type":"VARCHAR","len":20}},{"name":"ts","visible":true,"isAllowNull":true,"type":{"type":"DATETIMEV2","scale":3}}]}}`
		committed, err := j.determineBinlogState(makeBinlog(414, nullChanged))
		require.NoError(t, err)
		require.False(t, committed)

		// Default value mismatch (v1 default changed to 'xyz')
		defaultChanged := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE attr_tbl MODIFY COLUMN v1 VARCHAR(20) NOT NULL DEFAULT 'xyz'","indexSchemaMap":{"10":[{"name":"k1","visible":true,"isKey":true,"isAllowNull":false,"type":{"type":"INT"}},{"name":"v1","visible":true,"isAllowNull":false,"defaultValue":"xyz","type":{"type":"VARCHAR","len":20}},{"name":"ts","visible":true,"isAllowNull":true,"type":{"type":"DATETIMEV2","scale":3}}]}}`
		committed, err = j.determineBinlogState(makeBinlog(414, defaultChanged))
		require.NoError(t, err)
		require.False(t, committed)

		// Datetime scale mismatch (scale 3 vs 6)
		scaleChanged := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE attr_tbl MODIFY COLUMN ts DATETIME(6)","indexSchemaMap":{"10":[{"name":"k1","visible":true,"isKey":true,"isAllowNull":false,"type":{"type":"INT"}},{"name":"v1","visible":true,"isAllowNull":false,"defaultValue":"abc","type":{"type":"VARCHAR","len":20}},{"name":"ts","visible":true,"isAllowNull":true,"type":{"type":"DATETIMEV2","scale":6}}]}}`
		committed, err = j.determineBinlogState(makeBinlog(414, scaleChanged))
		require.NoError(t, err)
		require.False(t, committed)

		// Exact match across all attributes
		exactMatch := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE attr_tbl MODIFY COLUMN v1 VARCHAR(20) NOT NULL DEFAULT 'abc'","indexSchemaMap":{"10":[{"name":"k1","visible":true,"isKey":true,"isAllowNull":false,"type":{"type":"INT"}},{"name":"v1","visible":true,"isAllowNull":false,"defaultValue":"abc","type":{"type":"VARCHAR","len":20}},{"name":"ts","visible":true,"isAllowNull":true,"type":{"type":"DATETIMEV2","scale":3}}]}}`
		committed, err = j.determineBinlogState(makeBinlog(414, exactMatch))
		require.NoError(t, err)
		require.True(t, committed)
	})

	t.Run("ModifyColumn_doris_type_aliases_match", func(t *testing.T) {
		j, _, _ := makeJob(t, "alias_tbl", []ColumnDesc{
			{Name: "s", Type: "text", Visible: true},
			{Name: "d", Type: "date", Visible: true},
			{Name: "j", Type: "json", Visible: true},
			{Name: "dt", Type: "datetime", Visible: true},
		}, 415)
		data := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE alias_tbl ADD COLUMN dt DATETIME","indexSchemaMap":{"10":[{"name":"s","visible":true,"type":{"type":"STRING","len":2147483643}},{"name":"d","visible":true,"type":{"type":"DATEV2"}},{"name":"j","visible":true,"type":{"type":"JSONB"}},{"name":"dt","visible":true,"type":{"type":"DATETIMEV2","scale":0}}]}}`
		committed, err := j.determineBinlogState(makeBinlog(415, data))
		require.NoError(t, err)
		require.True(t, committed)
	})

	t.Run("ModifyColumn_comment_only_or_complex_type_conservatively_false", func(t *testing.T) {
		j, _, _ := makeJob(t, "c_tbl", []ColumnDesc{
			{Name: "v1", Type: "VARCHAR(20)", Visible: true},
			{Name: "arr", Type: "ARRAY<INT>", Visible: true},
		}, 416)
		commentOnly := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE c_tbl MODIFY COLUMN v1 VARCHAR(20) COMMENT 'new'","oldIndexSchemaMap":{"10":[{"name":"v1","visible":true,"comment":"old","type":{"type":"VARCHAR","len":20}},{"name":"arr","visible":true,"type":{"clazz":"ArrayType"}}]},"indexSchemaMap":{"10":[{"name":"v1","visible":true,"comment":"new","type":{"type":"VARCHAR","len":20}},{"name":"arr","visible":true,"type":{"clazz":"ArrayType"}}]}}`
		committed, err := j.determineBinlogState(makeBinlog(416, commentOnly))
		require.NoError(t, err)
		require.False(t, committed)

		complexModify := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE c_tbl MODIFY COLUMN arr ARRAY<BIGINT>","indexSchemaMap":{"10":[{"name":"v1","visible":true,"type":{"type":"VARCHAR","len":20}},{"name":"arr","visible":true,"type":{"clazz":"ArrayType"}}]}}`
		committed, err = j.determineBinlogState(makeBinlog(416, complexModify))
		require.NoError(t, err)
		require.False(t, committed)
	})

	t.Run("OrderBy_column_order_mismatch_returns_false", func(t *testing.T) {
		j, _, _ := makeJob(t, "ord_tbl", []ColumnDesc{
			{Name: "k1", Type: "INT", Visible: true},
			{Name: "v1", Type: "INT", Visible: true},
			{Name: "v2", Type: "INT", Visible: true},
		}, 417)
		reordered := `{"dbId":1,"tableId":10,"baseIndexId":10,"rawSql":"ALTER TABLE ord_tbl ORDER BY (k1, v2, v1)","indexSchemaMap":{"10":[{"name":"k1","visible":true,"type":{"type":"INT"}},{"name":"v2","visible":true,"type":{"type":"INT"}},{"name":"v1","visible":true,"type":{"type":"INT"}}]}}`
		committed, err := j.determineBinlogState(makeBinlog(417, reordered))
		require.NoError(t, err)
		require.False(t, committed)
	})
}

func TestApplyDroppedBinlogs_RenameThenDropDoesNotLeakDirtyRollup(t *testing.T) {
	db := newDDLTestDB(t, DBSync, DBIncrementalSync, 99)
	p := reloadDDLTestProgress(t, db)
	p.TableMapping = map[int64]int64{10: 20}

	destSpec := &ddlStubSpec{
		existingRollups: map[string]bool{"old_r": true},
	}
	destMeta := &ddlStubMeta{tableNames: map[int64]string{20: "t1"}}

	seq150 := int64(150)
	dropRollupTyp := fe.TBinlogType_DROP_ROLLUP
	dropRollupData := `{"dbId":1,"tableId":10,"tableName":"t1","indexId":5001,"indexName":"new_r"}`
	dropRollupBinlog := &fe.TBinlog{CommitSeq: &seq150, Type: &dropRollupTyp, Data: &dropRollupData}

	rpcStub := &ddlStubRpc{binlogs: map[int64]*fe.TBinlog{150: dropRollupBinlog}}
	j := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		IDest:    destSpec,
		destMeta: destMeta,
		factory:  &Factory{IRpcFactory: rpcStub},
		db:       db,
		progress: p,
	}

	// Step 1: At seq=100 Upsert, dest still has old_r so dropping new_r gets "does not exist".
	// Must NOT mark seq=150 as applied.
	ingestJob := &IngestBinlogJob{
		commitSeq:    100,
		txnId:        9001,
		tableRecords: []*record.TableRecord{{Id: 10}},
		ccrJob:       j,
		srcMeta:      &ddlStubIngestMeta{droppedIndexMap: map[int64]int64{5001: 150}},
	}
	ingestJob.applyDroppedBinlogs()
	require.NoError(t, ingestJob.Error())
	require.NotContains(t, j.Extra.AppliedBinlogs, int64(150))
	require.False(t, j.progress.AppliedBinlogs[150])
	require.True(t, destSpec.existingRollups["old_r"])

	// Step 2: Replay seq=120 RENAME ROLLUP old_r -> new_r
	seq120 := int64(120)
	renameTyp := fe.TBinlogType_RENAME_ROLLUP
	renameData := `{"db":1,"tb":10,"ind":5001,"oR":"old_r","nR":"new_r"}`
	err, _ := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq120, Type: &renameTyp, Data: &renameData})
	require.NoError(t, err)
	require.True(t, destSpec.existingRollups["new_r"])

	// Step 3: Replay seq=150 DROP ROLLUP new_r -> must actually execute and drop new_r!
	err, _ = j.handleBinlog(dropRollupBinlog)
	require.NoError(t, err)
	require.False(t, destSpec.existingRollups["new_r"], "dirty rollup new_r must be dropped at seq=150")
	require.Equal(t, []string{"t1.new_r", "t1.new_r"}, destSpec.droppedRollups)
}

func TestApplyDroppedBinlogs_PersistsAcrossRestartAndCleansUp(t *testing.T) {
	db := newDDLTestDB(t, DBSync, DBIncrementalSync, 99)
	p := reloadDDLTestProgress(t, db)
	p.TableMapping = map[int64]int64{10: 20}
	p.Persist()

	destSpec := &ddlStubSpec{
		existingRollups: map[string]bool{"r1": true},
	}
	seq150 := int64(150)
	dropRollupTyp := fe.TBinlogType_DROP_ROLLUP
	dropRollupData := `{"dbId":1,"tableId":10,"tableName":"t1","indexId":5001,"indexName":"r1"}`
	dropRollupBinlog := &fe.TBinlog{CommitSeq: &seq150, Type: &dropRollupTyp, Data: &dropRollupData}

	rpcStub := &ddlStubRpc{binlogs: map[int64]*fe.TBinlog{150: dropRollupBinlog}}
	j1 := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		IDest:    destSpec,
		destMeta: &ddlStubMeta{tableNames: map[int64]string{20: "t1"}},
		factory:  &Factory{IRpcFactory: rpcStub},
		db:       db,
		progress: p,
	}

	// Process 1: applyDroppedBinlogs drops r1 and persists seq=150 into JobProgress.AppliedBinlogs
	ingestJob := &IngestBinlogJob{
		commitSeq:    100,
		txnId:        9002,
		tableRecords: []*record.TableRecord{{Id: 10}},
		ccrJob:       j1,
		srcMeta:      &ddlStubIngestMeta{droppedIndexMap: map[int64]int64{5001: 150}},
	}
	ingestJob.applyDroppedBinlogs()
	require.NoError(t, ingestJob.Error())
	require.False(t, destSpec.existingRollups["r1"])
	require.True(t, j1.progress.AppliedBinlogs[150])

	// Simulate crash & restart: fresh Job with empty Extra.AppliedBinlogs, reloaded JobProgress
	p2 := reloadDDLTestProgress(t, db)
	require.True(t, p2.AppliedBinlogs[150], "AppliedBinlogs must survive syncer restart")
	j2 := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		IDest:    destSpec,
		destMeta: &ddlStubMeta{tableNames: map[int64]string{20: "t1"}},
		db:       db,
		progress: p2,
	}
	require.Nil(t, j2.Extra.AppliedBinlogs)

	// Replaying seq=150 skips cleanly without calling DropRollup again and cleans up AppliedBinlogs
	err, _ := j2.handleBinlog(dropRollupBinlog)
	require.NoError(t, err)
	require.Equal(t, []string{"t1.r1"}, destSpec.droppedRollups, "DropRollup must not be called a second time after restart")

	after := reloadDDLTestProgress(t, db)
	require.Equal(t, int64(150), after.PrevCommitSeq)
	require.Nil(t, after.AppliedBinlogs, "AppliedBinlogs <= commitSeq must be cleaned up after handling")
}

func TestApplyDroppedBinlogs_ResolvesCurrentDestTableNameAcrossRename(t *testing.T) {
	db := newDDLTestDB(t, DBSync, DBIncrementalSync, 99)
	p := reloadDDLTestProgress(t, db)
	p.TableMapping = map[int64]int64{10: 20}

	// Dest table is still named "t_old", while DROP_ROLLUP at seq=150 has post-rename tableName "t_new".
	destSpec := &ddlStubSpec{
		expectedTable:   "t_old",
		existingRollups: map[string]bool{"r1": true},
	}
	seq150 := int64(150)
	dropRollupTyp := fe.TBinlogType_DROP_ROLLUP
	dropRollupData := `{"dbId":1,"tableId":10,"tableName":"t_new","indexId":5001,"indexName":"r1"}`
	dropRollupBinlog := &fe.TBinlog{CommitSeq: &seq150, Type: &dropRollupTyp, Data: &dropRollupData}

	rpcStub := &ddlStubRpc{binlogs: map[int64]*fe.TBinlog{150: dropRollupBinlog}}
	j := &Job{
		Name:     "ddl_job",
		SyncType: DBSync,
		IDest:    destSpec,
		destMeta: &ddlStubMeta{tableNames: map[int64]string{20: "t_old"}},
		factory:  &Factory{IRpcFactory: rpcStub},
		db:       db,
		progress: p,
	}

	ingestJob := &IngestBinlogJob{
		commitSeq:    100,
		txnId:        9003,
		tableRecords: []*record.TableRecord{{Id: 10}},
		ccrJob:       j,
		srcMeta:      &ddlStubIngestMeta{droppedIndexMap: map[int64]int64{5001: 150}},
	}
	ingestJob.applyDroppedBinlogs()
	require.NoError(t, ingestJob.Error())
	require.Equal(t, []string{"t_old.r1"}, destSpec.droppedRollups)
	require.False(t, destSpec.existingRollups["r1"])
	require.True(t, j.progress.AppliedBinlogs[150])
}

func TestJobExtraDroppedIndexesNotMarshaledToJSON(t *testing.T) {
	j := &Job{
		Name: "ddl_job",
		Extra: JobExtra{
			DroppedIndexes: map[int64]any{5001: struct{}{}},
		},
	}
	raw, err := json.Marshal(j)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "DroppedIndexes")
	require.NotContains(t, string(raw), "5001")
}
