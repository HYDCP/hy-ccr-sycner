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
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type psSafetySpecStub struct {
	base.Specer
	dropTables       []string
	truncatedTables  []string
	droppedParts     []string
	addedParts       []string
	renamedParts     []string
	createdSnapshots []string
}

func (s *psSafetySpecStub) DropTable(tableName string, force bool) error {
	s.dropTables = append(s.dropTables, fmt.Sprintf("%s(force=%t)", tableName, force))
	return nil
}

func (s *psSafetySpecStub) TruncateTable(destTableName string, truncateTable *record.TruncateTable) error {
	s.truncatedTables = append(s.truncatedTables, fmt.Sprintf("%s %s", destTableName, truncateTable.RawSql))
	return nil
}

func (s *psSafetySpecStub) DropPartition(destTableName string, dp *record.DropPartition) error {
	s.droppedParts = append(s.droppedParts, fmt.Sprintf("%s.%s", destTableName, extractDropPartitionName(dp)))
	return nil
}

func (s *psSafetySpecStub) AddPartition(destTableName string, ap *record.AddPartition) error {
	s.addedParts = append(s.addedParts, fmt.Sprintf("%s.%s", destTableName, extractAddPartitionName(ap)))
	return nil
}

func (s *psSafetySpecStub) RenamePartition(destTableName, oldName, newName string) error {
	s.renamedParts = append(s.renamedParts, fmt.Sprintf("%s:%s->%s", destTableName, oldName, newName))
	return nil
}

func (s *psSafetySpecStub) CreatePartialSnapshot(snapshotName, table string, partitions []string) error {
	s.createdSnapshots = append(s.createdSnapshots, fmt.Sprintf("%s:%v", table, partitions))
	return nil
}

type psSafetyMetaStub struct {
	Metaer
	tableNames    map[int64]string
	partitions    map[int64]map[int64]*PartitionMeta
	clearedTables []string
	clearedAll    int
}

func (m *psSafetyMetaStub) GetTableNameById(tableId int64) (string, error) {
	return m.tableNames[tableId], nil
}

func (m *psSafetyMetaStub) GetTable(tableId int64) (*TableMeta, error) {
	if name, ok := m.tableNames[tableId]; ok {
		return &TableMeta{Id: tableId, Name: name, Type: record.TableTypeOlap}, nil
	}
	return nil, fmt.Errorf("table %d not found", tableId)
}

func (m *psSafetyMetaStub) GetPartitionIdMap(tableId int64) (map[int64]*PartitionMeta, error) {
	if m.partitions == nil {
		return nil, nil
	}
	return m.partitions[tableId], nil
}

func (m *psSafetyMetaStub) ClearTablesCache() {
	m.clearedAll++
}

func (m *psSafetyMetaStub) ClearTable(dbName, tableName string) {
	m.clearedTables = append(m.clearedTables, dbName+"."+tableName)
}

type psSafetyRpcStub struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	committedTxns    map[int64]bool
	rolledBackTxns   []int64
	getBinlogCursors []int64
	errOnGetBinlog   error
}

func (r *psSafetyRpcStub) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }

func (r *psSafetyRpcStub) CommitTransaction(_ *base.Spec, _ int64, _ []*ttypes.TTabletCommitInfo, _ bool, _ ...*fe.TCcrPartitionSource) (*fe.TCommitTxnResult_, error) {
	return &fe.TCommitTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (r *psSafetyRpcStub) RollbackTransaction(_ *base.Spec, txnId int64) (*fe.TRollbackTxnResult_, error) {
	r.rolledBackTxns = append(r.rolledBackTxns, txnId)
	st := &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	if r.committedTxns != nil && r.committedTxns[txnId] {
		st.StatusCode = tstatus.TStatusCode_INTERNAL_ERROR
		st.ErrorMsgs = []string{"transaction is already COMMITTED"}
	}
	return &fe.TRollbackTxnResult_{Status: st}, nil
}

func (r *psSafetyRpcStub) GetBinlog(_ *base.Spec, prev, _ int64) (*fe.TGetBinlogResult_, error) {
	r.getBinlogCursors = append(r.getBinlogCursors, prev)
	if r.errOnGetBinlog != nil {
		return nil, r.errOnGetBinlog
	}
	return nil, errors.New("stop getBinlog")
}

func (r *psSafetyRpcStub) LockBinlog(_ *base.Spec, _ string, _, commitSeq int64) (*fe.TLockBinlogResult_, error) {
	return &fe.TLockBinlogResult_{
		Status:          &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		LockedCommitSeq: &commitSeq,
	}, nil
}

type psSafetyThriftFactory struct {
	droppedTables   map[int64]bool
	droppedTableMap map[int64]int64
}

func (f *psSafetyThriftFactory) NewThriftMeta(*base.Spec, rpc.IRpcFactory, []int64) (*ThriftMeta, error) {
	dropped := make(map[int64]struct{}, len(f.droppedTables))
	for id, ok := range f.droppedTables {
		if ok {
			dropped[id] = struct{}{}
		}
	}
	return &ThriftMeta{
		droppedTables:   dropped,
		droppedTableMap: f.droppedTableMap,
	}, nil
}

func psNewDB(t *testing.T, jobName string, mode SyncType, state SyncState, seq int64) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ps_safety.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	require.NoError(t, db.AddJob(jobName, "{}", "S1"))
	p := NewJobProgress(jobName, mode, db)
	p.NextWithPersist(seq, state, Done, "")
	return db
}

func psReloadProgress(t *testing.T, db storage.DB, jobName string) *JobProgress {
	t.Helper()
	p, err := NewJobProgressFromJson(jobName, db)
	require.NoError(t, err)
	p.LockedCommitSeq = p.PrevCommitSeq
	return p
}

// =========================================================================
// 1. Source vs Destination Table ID confusion in Pipeline & Serial Upsert
// =========================================================================

func TestPartialSyncSourceTableProgress_PipelineAndSerial(t *testing.T) {
	t.Run("pipeline_matching_cross_disjoint_ids", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			destID int64
		}{
			{"matching_id", 11},
			{"other_source_id", 12},
			{"disjoint_id", 21},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := psNewDB(t, "ps_job", DBSync, DBTablesIncrementalSync, 100)
				p := psReloadProgress(t, db, "ps_job")
				p.TableMapping = map[int64]int64{11: tc.destID, 12: 31, 13: 32}
				p.TableCommitSeqMap = map[int64]int64{11: 100, 12: 100, 13: 120}

				j := &Job{
					Name:     "ps_job",
					SyncType: DBSync,
					srcMeta:  &psSafetyMetaStub{tableNames: map[int64]string{11: "t11", 12: "t12", 13: "t13"}},
					db:       db,
					progress: p,
				}
				j.initializePipelineContext()
				defer j.resetPipeline()

				seq, kind := int64(101), fe.TBinlogType_UPSERT
				payload := `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":5}]}}}`
				txn, err := j.buildTxnContext(&fe.TBinlog{Type: &kind, CommitSeq: &seq, Data: &payload})
				require.NoError(t, err)
				require.NotNil(t, txn)
				require.Equal(t, []int64{tc.destID}, txn.DestTableIds)
				txn.TxnId = 701

				j.applyTxn(txn)
				p.DoneSubCheckpoint(CommitPipeline, &PipelineInMemoryData{})

				saved := psReloadProgress(t, db, "ps_job")
				require.Equal(t, seq, saved.PrevCommitSeq)
				require.Equal(t, map[int64]int64{11: 101, 12: 100, 13: 120}, saved.TableCommitSeqMap)
			})
		}
	})

	t.Run("pipeline_cross_table_txn_no_torn_replay", func(t *testing.T) {
		db := psNewDB(t, "ps_torn", DBSync, DBTablesIncrementalSync, 100)
		p := psReloadProgress(t, db, "ps_torn")
		p.TableMapping = map[int64]int64{11: 12, 12: 31, 13: 32}
		p.TableCommitSeqMap = map[int64]int64{11: 100, 12: 100, 13: 200}

		j := &Job{
			Name:     "ps_torn",
			SyncType: DBSync,
			srcMeta:  &psSafetyMetaStub{tableNames: map[int64]string{11: "t11", 12: "t12", 13: "t13"}},
			db:       db,
			progress: p,
		}
		j.initializePipelineContext()
		defer j.resetPipeline()

		kind := fe.TBinlogType_UPSERT
		seq := int64(101)
		payload := `{"commitSeq":101,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":5}]},"12":{"partitionRecords":[{"partitionId":121,"version":5}]}}}`
		txn, err := j.buildTxnContext(&fe.TBinlog{Type: &kind, CommitSeq: &seq, Data: &payload})
		require.NoError(t, err)
		require.NotNil(t, txn)
		require.Len(t, txn.TableRecords, 2)

		txn.TxnId = 701
		j.applyTxn(txn)
		require.Equal(t, int64(101), j.progress.TableCommitSeqMap[11])
		require.Equal(t, int64(101), j.progress.TableCommitSeqMap[12])

		// Replaying the already-committed cross-table txn must filter both tables completely (nil txn).
		replayed, err := j.buildTxnContext(&fe.TBinlog{Type: &kind, CommitSeq: &seq, Data: &payload})
		require.NoError(t, err)
		require.Nil(t, replayed)
	})

	t.Run("pipeline_rollback_committed_txn_preserves_source_table_progress_across_json_reload", func(t *testing.T) {
		db := psNewDB(t, "ps_rb", DBSync, DBTablesIncrementalSync, 100)
		p := psReloadProgress(t, db, "ps_rb")
		p.TableMapping = map[int64]int64{11: 12, 12: 31, 13: 32}
		p.TableCommitSeqMap = map[int64]int64{11: 100, 12: 100, 13: 200}
		p.NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{
				{CommitSeq: 101, TxnId: 701, DestTableIds: []int64{31}, TableRecords: []*record.TableRecord{{Id: 12}}},
				{CommitSeq: 102, TxnId: 702, DestTableIds: []int64{12}, TableRecords: []*record.TableRecord{{Id: 11}}},
			},
			CommitableTxn: &TxnContext{CommitSeq: 101, TxnId: 701, DestTableIds: []int64{31}, TableRecords: []*record.TableRecord{{Id: 12}}},
		})

		errStop := errors.New("stop")
		rpcStub := &psSafetyRpcStub{
			committedTxns:  map[int64]bool{702: true}, // 701 rolled back; 702 (src 11 -> dest 12) already committed
			errOnGetBinlog: errStop,
		}
		j := &Job{
			Name:     "ps_rb",
			SyncType: DBSync,
			srcMeta:  &psSafetyMetaStub{tableNames: map[int64]string{11: "t11", 12: "t12", 13: "t13"}},
			db:       db,
			progress: psReloadProgress(t, db, "ps_rb"),
			factory:  NewFactory(rpcStub, nil, nil, nil),
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		err := j.pipelineSync()
		if err == nil {
			err = j.pipelineSync()
		}
		require.ErrorIs(t, err, errStop)
		// Source table 11 advanced to 102; source table 12 remained at 100!
		require.Equal(t, int64(102), j.progress.TableCommitSeqMap[11])
		require.Equal(t, int64(100), j.progress.TableCommitSeqMap[12])

		kind := fe.TBinlogType_UPSERT
		seq101 := int64(101)
		payload101 := `{"commitSeq":101,"tableRecords":{"12":{"partitionRecords":[{"partitionId":121,"version":5}]}}}`
		txn101, err := j.buildTxnContext(&fe.TBinlog{Type: &kind, CommitSeq: &seq101, Data: &payload101})
		require.NoError(t, err)
		require.NotNil(t, txn101, "uncommitted src table 12 seq 101 must NOT be silently dropped")

		seq102 := int64(102)
		payload102 := `{"commitSeq":102,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"version":6}]}}}`
		txn102, err := j.buildTxnContext(&fe.TBinlog{Type: &kind, CommitSeq: &seq102, Data: &payload102})
		require.NoError(t, err)
		require.Nil(t, txn102, "already-committed src table 11 seq 102 must be filtered to avoid double write")
	})

	t.Run("serial_handleUpsert_committed_uses_src_table_id_after_json_reload", func(t *testing.T) {
		db := psNewDB(t, "ps_serial", DBSync, DBTablesIncrementalSync, 100)
		p := psReloadProgress(t, db, "ps_serial")
		p.TableMapping = map[int64]int64{11: 12, 12: 31, 13: 32}
		p.TableCommitSeqMap = map[int64]int64{11: 100, 12: 100, 13: 200}
		p.CommitSeq = 101
		p.NextSubCheckpoint(CommitTransaction, map[string]any{
			"commit_seq":     101,
			"txn_id":         701,
			"dest_table_ids": []int64{12},
			"table_records":  []*record.TableRecord{{Id: 11}},
			"label":          "lbl_101",
		})
		p.InMemoryData = nil

		j := &Job{
			Name:     "ps_serial",
			SyncType: DBSync,
			Dest:     base.Spec{Database: "dest_db"},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
			ctx:      context.Background(),
		}

		require.NoError(t, j.handleUpsert(nil))
		saved := psReloadProgress(t, db, "ps_serial")
		require.Equal(t, map[int64]int64{11: 101, 12: 100, 13: 200}, saved.TableCommitSeqMap)
	})
}

// =========================================================================
// 2. Partition-level PartialSync DDL filtering & exit loop
// =========================================================================

func TestPartialSyncPartitionDDLFilterAndExitLoop(t *testing.T) {
	t.Run("dbsync_partition_ddls_filtered_accurately_and_exits_catchup", func(t *testing.T) {
		db := psNewDB(t, "ps_part_db", DBSync, DBTablesIncrementalSync, 120)
		p := psReloadProgress(t, db, "ps_part_db")
		p.TableMapping = map[int64]int64{100: 200, 101: 201}
		p.TableNameMapping = map[int64]string{100: "t1", 101: "t2"}
		p.TableCommitSeqMap = nil
		p.PartitionCommitSeqMap = map[int64]int64{9001: 150}
		p.TablePartitionCommitSeqMap = map[int64]map[string]int64{100: {"p1": 150}}
		p.Persist()

		destSpec := &psSafetySpecStub{}
		srcMeta := &psSafetyMetaStub{tableNames: map[int64]string{100: "t1", 101: "t2"}}
		destMeta := &psSafetyMetaStub{tableNames: map[int64]string{200: "t1", 201: "t2"}}
		j := &Job{
			Name:     "ps_part_db",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			srcMeta:  srcMeta,
			destMeta: destMeta,
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		// 1) TRUNCATE covered partition p1 -> skipped
		seq := int64(125)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncP1 := `{"dbId":1,"tblId":100,"table":"t1","isEntireTable":false,"rawSql":"PARTITIONS (p1)"}`
		err, back := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncP1})
		require.NoError(t, err)
		require.False(t, back)
		require.Empty(t, destSpec.truncatedTables)

		// 2) TRUNCATE mixed partitions (p1, p2) -> only uncovered p2 is truncated
		seq = 126
		truncMixed := `{"dbId":1,"tblId":100,"table":"t1","isEntireTable":false,"rawSql":"PARTITIONS (p1, p2)"}`
		err, back = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncMixed})
		require.NoError(t, err)
		require.False(t, back)
		require.Equal(t, []string{"t1 PARTITIONS (p2)"}, destSpec.truncatedTables)

		// 3) TRUNCATE on unrelated table t2 (id=101) with same partition name p1 -> executed normally
		seq = 127
		truncOther := `{"dbId":1,"tblId":101,"table":"t2","isEntireTable":false,"rawSql":"PARTITIONS (p1)"}`
		err, back = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncOther})
		require.NoError(t, err)
		require.False(t, back)
		require.Equal(t, []string{"t1 PARTITIONS (p2)", "t2 PARTITIONS (p1)"}, destSpec.truncatedTables)

		// 4) DROP_PARTITION: p1 skipped, p2 executed
		dropPartTyp := fe.TBinlogType_DROP_PARTITION
		seq = 128
		dropP1 := `{"tableId":100,"sql":"DROP PARTITION p1","partitionName":"p1","isTempPartition":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &dropPartTyp, Data: &dropP1})
		require.NoError(t, err)
		require.Empty(t, destSpec.droppedParts)

		seq = 129
		dropP2 := `{"tableId":100,"sql":"DROP PARTITION p2","partitionName":"p2","isTempPartition":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &dropPartTyp, Data: &dropP2})
		require.NoError(t, err)
		require.Equal(t, []string{"t1.p2"}, destSpec.droppedParts)

		// 5) ADD_PARTITION: p1 skipped, p3 executed
		addPartTyp := fe.TBinlogType_ADD_PARTITION
		seq = 130
		addP1 := `{"dbId":1,"tableId":100,"sql":"ADD PARTITION p1 VALUES LESS THAN (\"10\")","isTempPartition":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &addPartTyp, Data: &addP1})
		require.NoError(t, err)
		require.Empty(t, destSpec.addedParts)

		seq = 131
		addP3 := `{"dbId":1,"tableId":100,"sql":"ADD PARTITION p3 VALUES LESS THAN (\"30\")","isTempPartition":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &addPartTyp, Data: &addP3})
		require.NoError(t, err)
		require.Equal(t, []string{"t1.p3"}, destSpec.addedParts)

		// 6) REPLACE_PARTITIONS on covered p1 -> skipped (stays in DBTablesIncrementalSync, does not re-trigger DBPartialSync)
		repPartTyp := fe.TBinlogType_REPLACE_PARTITIONS
		seq = 132
		repP1 := `{"dbId":1,"tblId":100,"tblName":"t1","partitions":["p1"],"tempPartitions":["tp1"],"strictRange":true,"useTempPartitionName":false}`
		err, back = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &repPartTyp, Data: &repP1})
		require.NoError(t, err)
		require.False(t, back)
		require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)

		// 7) RENAME_PARTITION on covered partitionId 9001 -> skipped
		renPartTyp := fe.TBinlogType_RENAME_PARTITION
		seq = 133
		renP1 := `{"db":1,"tb":100,"p":9001,"oP":"p1_old","nP":"p1"}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &renPartTyp, Data: &renP1})
		require.NoError(t, err)
		require.Empty(t, destSpec.renamedParts)

		// 8) UPSERT into covered p1(9001) at seq 135 -> filtered out
		upsert := &record.Upsert{
			CommitSeq: 135,
			TableRecords: map[int64]*record.TableRecord{
				100: {Id: 100, PartitionRecords: []record.PartitionRecord{{Id: 9001, Version: 2}}},
			},
		}
		related, err := j.getRelatedTableRecords(upsert)
		require.NoError(t, err)
		require.Empty(t, related)

		// 9) Advance past 150 -> clears PartitionCommitSeqMap & TablePartitionCommitSeqMap and exits DBTablesIncrementalSync!
		j.afterHandleBinlog(200)
		saved := psReloadProgress(t, db, "ps_part_db")
		require.Equal(t, DBIncrementalSync, j.progress.SyncState)
		require.Nil(t, j.progress.PartitionCommitSeqMap)
		require.Nil(t, j.progress.TablePartitionCommitSeqMap)
		require.Equal(t, DBIncrementalSync, saved.SyncState)
		require.Nil(t, saved.PartitionCommitSeqMap)
		require.Nil(t, saved.TablePartitionCommitSeqMap)
	})

	t.Run("legacy_checkpoint_partition_only_without_name_map_protects_and_exits", func(t *testing.T) {
		db := psNewDB(t, "ps_legacy_part", DBSync, DBTablesIncrementalSync, 120)
		p := psReloadProgress(t, db, "ps_legacy_part")
		p.TableMapping = map[int64]int64{100: 200}
		p.TableNameMapping = map[int64]string{100: "t1"}
		p.TableCommitSeqMap = nil
		p.PartitionCommitSeqMap = map[int64]int64{9001: 150}
		p.TablePartitionCommitSeqMap = nil
		p.Persist()

		destSpec := &psSafetySpecStub{}
		j := &Job{
			Name:     "ps_legacy_part",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{},
			destMeta: &psSafetyMetaStub{tableNames: map[int64]string{200: "t1"}},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		seq := int64(125)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncData := `{"dbId":1,"tblId":100,"table":"t1","isEntireTable":false,"rawSql":"PARTITIONS (p1)"}`
		err, _ := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncData})
		require.NoError(t, err)
		require.Empty(t, destSpec.truncatedTables, "restored partition must not be truncated even under legacy checkpoint")

		j.afterHandleBinlog(200)
		require.Equal(t, DBIncrementalSync, j.progress.SyncState)
		require.Nil(t, j.progress.PartitionCommitSeqMap)
	})

	t.Run("entire_table_truncate_with_covered_partition_escalates_to_whole_table_partial_sync", func(t *testing.T) {
		db := psNewDB(t, "ps_entire_trunc", DBSync, DBTablesIncrementalSync, 120)
		p := psReloadProgress(t, db, "ps_entire_trunc")
		p.TableMapping = map[int64]int64{100: 200}
		p.TableNameMapping = map[int64]string{100: "t1"}
		p.PartitionCommitSeqMap = map[int64]int64{9001: 150}
		p.TablePartitionCommitSeqMap = map[int64]map[string]int64{100: {"p1": 150}}
		p.Persist()

		destSpec := &psSafetySpecStub{}
		j := &Job{
			Name:     "ps_entire_trunc",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{tableNames: map[int64]string{100: "t1"}},
			destMeta: &psSafetyMetaStub{tableNames: map[int64]string{200: "t1"}},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		seq := int64(125)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncEntire := `{"dbId":1,"tblId":100,"table":"t1","isEntireTable":true,"rawSql":""}`
		err, back := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncEntire})
		require.NoError(t, err)
		require.True(t, back)
		require.Empty(t, destSpec.truncatedTables, "must not directly truncate entire table when a partition is already restored")
		require.Equal(t, DBPartialSync, j.progress.SyncState)
		require.NotNil(t, j.progress.PartialSyncData)
		require.Equal(t, int64(100), j.progress.PartialSyncData.TableId)
		require.Empty(t, j.progress.PartialSyncData.Partitions)
	})

	t.Run("tablesync_partition_partial_sync_protects_and_clears_map", func(t *testing.T) {
		db := psNewDB(t, "ps_part_tbl", TableSync, TableIncrementalSync, 120)
		p := psReloadProgress(t, db, "ps_part_tbl")
		p.PartitionCommitSeqMap = map[int64]int64{9001: 150}
		p.TablePartitionCommitSeqMap = map[int64]map[string]int64{100: {"p1": 150}}
		p.Persist()

		destSpec := &psSafetySpecStub{}
		j := &Job{
			Name:     "ps_part_tbl",
			SyncType: TableSync,
			Src:      base.Spec{Database: "src_db", Table: "t1", TableId: 100},
			Dest:     base.Spec{Database: "dest_db", Table: "t1_dest", TableId: 200},
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{tableNames: map[int64]string{100: "t1"}},
			destMeta: &psSafetyMetaStub{tableNames: map[int64]string{200: "t1_dest"}},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		seq := int64(125)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncData := `{"dbId":1,"tblId":100,"table":"t1","isEntireTable":false,"rawSql":"PARTITIONS (p1)"}`
		err, _ := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq, Type: &truncTyp, Data: &truncData})
		require.NoError(t, err)
		require.Empty(t, destSpec.truncatedTables)

		j.afterHandleBinlog(200)
		saved := psReloadProgress(t, db, "ps_part_tbl")
		require.Equal(t, TableIncrementalSync, saved.SyncState)
		require.Nil(t, saved.PartitionCommitSeqMap)
		require.Nil(t, saved.TablePartitionCommitSeqMap)
	})
}

// =========================================================================
// 3. DropTable & TruncateTable target table identity safety + mapping cleanup
// =========================================================================

func TestPartialSyncDropAndTruncateIdentitySafety(t *testing.T) {
	t.Run("old_drop_and_truncate_do_not_harm_recreated_same_name_table", func(t *testing.T) {
		db := psNewDB(t, "ps_identity", DBSync, DBTablesIncrementalSync, 99)
		p := psReloadProgress(t, db, "ps_identity")
		// Old table t1 (src=10, dest=20) is gone on target; recreated t1 (src=11, dest=21) is restored to 150.
		p.TableMapping = map[int64]int64{10: 20, 11: 21}
		p.TableNameMapping = map[int64]string{10: "t1", 11: "t1"}
		p.TableCommitSeqMap = map[int64]int64{11: 150}
		p.Persist()

		destSpec := &psSafetySpecStub{}
		destMeta := &psSafetyMetaStub{tableNames: map[int64]string{21: "t1"}}
		j := &Job{
			Name:     "ps_identity",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{},
			destMeta: destMeta,
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		// Old table (src=10) TRUNCATE TABLE t1 must NOT truncate recreated table t1 (dest=21).
		seq100 := int64(100)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncData := `{"dbId":1,"tblId":10,"table":"t1","isEntireTable":true,"rawSql":""}`
		err, _ := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq100, Type: &truncTyp, Data: &truncData})
		require.NoError(t, err)
		require.Empty(t, destSpec.truncatedTables)
		require.NotContains(t, j.progress.TableMapping, int64(10))
		require.Equal(t, int64(21), j.progress.TableMapping[11])

		// Restore stale mapping {10: 20} and replay old DROP_TABLE(10, "t1"): must NOT drop recreated t1 (dest=21).
		j.progress.TableMapping[10] = 20
		j.progress.TableNameMapping[10] = "t1"
		seq101 := int64(101)
		dropTyp := fe.TBinlogType_DROP_TABLE
		dropData := `{"dbId":1,"tableId":10,"tableName":"t1","isView":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq101, Type: &dropTyp, Data: &dropData})
		require.NoError(t, err)
		require.Empty(t, destSpec.dropTables)
		require.NotContains(t, j.progress.TableMapping, int64(10))
		require.Equal(t, int64(21), j.progress.TableMapping[11])

		// Replay new table CREATE_TABLE(11, "t1") -> filtered by TableCommitSeqMap[11]=150, recreated t1 stays intact!
		seq110 := int64(110)
		createTyp := fe.TBinlogType_CREATE_TABLE
		createData := `{"dbId":1,"tableId":11,"tableName":"t1","sql":"CREATE TABLE t1 (k int)"}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq110, Type: &createTyp, Data: &createData})
		require.NoError(t, err)
		require.True(t, j.IsBinlogCommitted(11, 110))
		require.Empty(t, destSpec.dropTables)
	})

	t.Run("shared_dest_id_conflict_prevents_drop_and_truncate", func(t *testing.T) {
		db := psNewDB(t, "ps_shared_dest", DBSync, DBTablesIncrementalSync, 99)
		p := psReloadProgress(t, db, "ps_shared_dest")
		p.TableMapping = map[int64]int64{10: 21, 11: 21}
		p.TableNameMapping = map[int64]string{10: "t1", 11: "t1"}
		p.TableCommitSeqMap = map[int64]int64{11: 150}

		destSpec := &psSafetySpecStub{}
		destMeta := &psSafetyMetaStub{tableNames: map[int64]string{21: "t1"}}
		j := &Job{
			Name:     "ps_shared_dest",
			SyncType: DBSync,
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{},
			destMeta: destMeta,
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		// TRUNCATE for old src=10 must not truncate shared dest=21; cleans only old mapping 10.
		seq100 := int64(100)
		truncTyp := fe.TBinlogType_TRUNCATE_TABLE
		truncData := `{"dbId":1,"tblId":10,"table":"t1","isEntireTable":true,"rawSql":""}`
		err, _ := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq100, Type: &truncTyp, Data: &truncData})
		require.NoError(t, err)
		require.Empty(t, destSpec.truncatedTables)
		require.NotContains(t, j.progress.TableMapping, int64(10))
		require.Equal(t, int64(21), j.progress.TableMapping[11])

		// DROP for old src=10 when sharing dest=21 must not drop dest=21; cleans only old mapping 10.
		j.progress.TableMapping[10] = 21
		j.progress.TableNameMapping[10] = "t1"
		seq101 := int64(101)
		dropTyp := fe.TBinlogType_DROP_TABLE
		dropData := `{"dbId":1,"tableId":10,"tableName":"t1","isView":false}`
		err, _ = j.handleBinlog(&fe.TBinlog{CommitSeq: &seq101, Type: &dropTyp, Data: &dropData})
		require.NoError(t, err)
		require.Empty(t, destSpec.dropTables)
		require.NotContains(t, j.progress.TableMapping, int64(10))
		require.Equal(t, int64(21), j.progress.TableMapping[11])
	})

	t.Run("partial_sync_cleanup_conflicting_mappings", func(t *testing.T) {
		destMeta := &psSafetyMetaStub{
			tableNames: map[int64]string{
				21: "t1",     // newly restored table for src 11
				22: "t1_old", // old table for src 8 still alive under renamed name
				// dest 20 (for src 9) is gone on target
			},
		}
		p := &JobProgress{
			TableMapping: map[int64]int64{
				8:  22, // old renamed table still alive -> keep mapping, refresh name
				9:  20, // same-name old table whose dest 20 is gone -> clean
				10: 21, // stale entry sharing dest 21 -> clean
			},
			TableNameMapping: map[int64]string{
				8:  "t1",
				9:  "t1",
				10: "t1",
				7:  "t1", // orphan name-only entry -> clean
			},
		}
		j := &Job{SyncType: DBSync, destMeta: destMeta, progress: p}

		j.cleanupConflictingMappingsForTable(11, 21, "t1")
		require.Equal(t, map[int64]int64{8: 22}, p.TableMapping)
		require.Equal(t, map[int64]string{8: "t1_old"}, p.TableNameMapping)
	})
}

// =========================================================================
// 4. handlePartialSyncTableNotFound: no MaxInt64 deadlock, DROP & RECOVER work
// =========================================================================

func TestPartialSyncTableNotFoundNoMaxInt64DeadlockAndAllowsDropAndRecover(t *testing.T) {
	t.Run("legacy_fe_no_maxint64_allows_drop_and_exits", func(t *testing.T) {
		db := psNewDB(t, "ps_drop_nofe", DBSync, DBPartialSync, 100)
		p := psReloadProgress(t, db, "ps_drop_nofe")
		p.SubSyncState = BeginCreateSnapshot
		p.TableMapping = map[int64]int64{100: 200}
		p.TableNameMapping = map[int64]string{100: "t1"}
		p.PartialSyncData = &JobPartialSyncData{TableId: 100, Table: "t1"}

		destSpec := &psSafetySpecStub{}
		j := &Job{
			Name:     "ps_drop_nofe",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    destSpec,
			srcMeta:  &psSafetyMetaStub{},
			destMeta: &psSafetyMetaStub{tableNames: map[int64]string{200: "t1"}},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, &psSafetyThriftFactory{droppedTables: map[int64]bool{100: true}}),
			ctx:      context.Background(),
		}

		require.NoError(t, j.handlePartialSyncTableNotFound())
		require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)
		require.NotEqual(t, int64(math.MaxInt64), j.progress.TableCommitSeqMap[100], "must not write math.MaxInt64 sentinel")
		require.Contains(t, j.progress.DroppedPartialSyncTables, int64(100))

		// Non-drop binlogs (and upserts) for table 100 are skipped before DROP_TABLE.
		require.True(t, j.IsBinlogCommitted(100, 120))
		upsert := &record.Upsert{
			CommitSeq: 120,
			TableRecords: map[int64]*record.TableRecord{
				100: {Id: 100, PartitionRecords: []record.PartitionRecord{{Id: 1001, Version: 2}}},
			},
		}
		require.Empty(t, j.getDbSyncTableRecords(upsert))

		// DROP_TABLE(100, "t1") executes, drops orphan dest table, cleans all maps, and exits DBTablesIncrementalSync.
		seq150 := int64(150)
		dropTyp := fe.TBinlogType_DROP_TABLE
		dropData := `{"dbId":1,"tableId":100,"tableName":"t1","isView":false}`
		err, back := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq150, Type: &dropTyp, Data: &dropData})
		require.NoError(t, err)
		require.False(t, back)
		require.Equal(t, []string{"t1(force=true)"}, destSpec.dropTables)
		require.NotContains(t, j.progress.TableMapping, int64(100))
		require.NotContains(t, j.progress.DroppedPartialSyncTables, int64(100))
		require.Equal(t, DBIncrementalSync, j.progress.SyncState)
	})

	t.Run("legacy_fe_allows_recover_table_and_never_deadlocks_DBTablesIncrementalSync", func(t *testing.T) {
		db := psNewDB(t, "ps_recover", DBSync, DBPartialSync, 100)
		p := psReloadProgress(t, db, "ps_recover")
		p.SubSyncState = BeginCreateSnapshot
		p.TableMapping = map[int64]int64{100: 200}
		p.TableNameMapping = map[int64]string{100: "t1"}
		p.PartialSyncData = &JobPartialSyncData{TableId: 100, Table: "t1"}

		j := &Job{
			Name:     "ps_recover",
			SyncType: DBSync,
			Src:      base.Spec{Database: "src_db"},
			Dest:     base.Spec{Database: "dest_db"},
			IDest:    &psSafetySpecStub{},
			srcMeta:  &psSafetyMetaStub{},
			destMeta: &psSafetyMetaStub{tableNames: map[int64]string{200: "t1"}},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, &psSafetyThriftFactory{droppedTables: map[int64]bool{100: true}}),
			ctx:      context.Background(),
		}

		require.NoError(t, j.handlePartialSyncTableNotFound())
		require.Equal(t, DBTablesIncrementalSync, j.progress.SyncState)

		// Even if DROP_TABLE hasn't arrived yet, advancing commitSeq does NOT deadlock in DBTablesIncrementalSync.
		j.afterHandleBinlog(180)
		require.Equal(t, DBIncrementalSync, j.progress.SyncState)
		// Non-drop binlogs for table 100 remain filtered until DROP/RECOVER arrives.
		require.True(t, j.IsBinlogCommitted(100, 190))

		// RECOVER_INFO(100, "t1") must NOT be skipped; clears dropped marker and triggers DBPartialSync.
		seq200 := int64(200)
		recTyp := fe.TBinlogType_RECOVER_INFO
		recData := `{"dbId":1,"tableId":100,"tableName":"t1","partitionId":-1}`
		err, back := j.handleBinlog(&fe.TBinlog{CommitSeq: &seq200, Type: &recTyp, Data: &recData})
		require.NoError(t, err)
		require.True(t, back)
		require.Equal(t, DBPartialSync, j.progress.SyncState)
		require.NotContains(t, j.progress.DroppedPartialSyncTables, int64(100))
		require.NotNil(t, j.progress.PartialSyncData)
		require.Equal(t, int64(100), j.progress.PartialSyncData.TableId)
	})

	t.Run("legacy_checkpoint_with_maxint64_migrates_and_allows_recover", func(t *testing.T) {
		db := psNewDB(t, "ps_legacy_max", DBSync, DBTablesIncrementalSync, 100)
		p := psReloadProgress(t, db, "ps_legacy_max")
		p.TableCommitSeqMap = map[int64]int64{100: math.MaxInt64}
		p.Persist()

		j := &Job{
			Name:     "ps_legacy_max",
			SyncType: DBSync,
			IDest:    &psSafetySpecStub{},
			db:       db,
			progress: p,
			factory:  NewFactory(&psSafetyRpcStub{}, nil, nil, nil),
		}

		// RECOVER_INFO must not be swallowed even when loaded from an older checkpoint with math.MaxInt64.
		ri := &record.RecoverInfo{TableId: 100, TableName: "t1", PartitionId: -1}
		require.False(t, j.IsRecoverInfoCommitted(ri, 200))

		// afterHandleBinlog migrates legacy MaxInt64 into DroppedPartialSyncTables and exits DBTablesIncrementalSync.
		j.afterHandleBinlog(200)
		require.Equal(t, DBIncrementalSync, j.progress.SyncState)
		require.Nil(t, j.progress.TableCommitSeqMap)
		require.Contains(t, j.progress.DroppedPartialSyncTables, int64(100))
	})
}
