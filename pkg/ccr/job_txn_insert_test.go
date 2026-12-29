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
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
	"go.uber.org/mock/gomock"
)

func testTxnInsertSubTxnInfo(stid, tableId, tabletId int64) *festruct.TSubTxnInfo {
	return &festruct.TSubTxnInfo{
		SubTxnId:          utils.ThriftValueWrapper(stid),
		TableId:           utils.ThriftValueWrapper(tableId),
		TabletCommitInfos: []*ttypes.TTabletCommitInfo{{TabletId: tabletId, BackendId: 1}},
	}
}

func testSubTxnIds(subTxnInfos []*festruct.TSubTxnInfo) []int64 {
	ids := make([]int64, 0, len(subTxnInfos))
	for _, info := range subTxnInfos {
		ids = append(ids, info.GetSubTxnId())
	}
	return ids
}

// testTxnInsertCommitFeRpc records the txn insert commit request. The other
// methods of rpc.IFeRpc are not expected to be called.
type testTxnInsertCommitFeRpc struct {
	rpc.IFeRpc

	commits   int
	txnId     int64
	subTxnIds []int64
}

func (f *testTxnInsertCommitFeRpc) CommitTransactionForTxnInsert(_ *base.Spec, txnId int64, isTxnInsert bool,
	subTxnInfos []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error) {
	f.commits++
	f.txnId = txnId
	f.subTxnIds = testSubTxnIds(subTxnInfos)
	if !isTxnInsert {
		return nil, fmt.Errorf("commit of a txn insert with isTxnInsert = false")
	}
	return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

// A syncer without the sub txn order fix may persist the CommitTransaction
// checkpoint of a non-pipeline txn insert with the sub txns out of order, and
// exit before the commit. After the upgrade, the recovery commits the sub txns
// from that checkpoint, so they must be sorted at the commit entry too.
func TestRecoverTxnInsertCommitCheckpointCommitsSubTxnsInOrder(t *testing.T) {
	const (
		jobName = "test_recover_txn_insert_commit"
		txnId   = int64(100)
	)

	ctrl := gomock.NewController(t)
	feRpc := &testTxnInsertCommitFeRpc{}
	rpcFactory := NewMockIRpcFactory(ctrl)
	rpcFactory.EXPECT().NewFeRpc(gomock.Any()).Return(feRpc, nil).Times(1)

	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	require.NoError(t, err)

	// The checkpoint as the old syncer persisted it: statement order is
	// 100, 103, 107, but the list is in map iteration order.
	oldCheckpoint, err := json.Marshal(map[string]any{
		"commit_seq":     int64(1000),
		"txn_id":         txnId,
		"dest_table_ids": []int64{20001, 20002},
		"is_txn_insert":  true,
		"source_stid":    []int64{500, 503, 507},
		"desc_stid":      []int64{100, 103, 107},
		"sub_txn_infos": []*festruct.TSubTxnInfo{
			testTxnInsertSubTxnInfo(107, 20001, 30007),
			testTxnInsertSubTxnInfo(100, 20001, 30000),
			testTxnInsertSubTxnInfo(103, 20002, 30003),
		},
		"label": "ccrj-test:1000",
	})
	require.NoError(t, err)

	progress := NewJobProgress(jobName, DBSync, db)
	progress.SyncState = DBIncrementalSync
	progress.SubSyncState = CommitTransaction
	progress.CommitSeq = 1000
	progress.PersistData = string(oldCheckpoint)

	job := &Job{
		Name:     jobName,
		SyncType: DBSync,
		factory:  NewFactory(rpcFactory, nil, nil, nil),
		progress: progress,
		db:       db,
		ctx:      context.Background(),
	}

	require.NoError(t, job.recoverIncrementalSync())
	require.Equal(t, 1, feRpc.commits)
	require.Equal(t, txnId, feRpc.txnId)
	require.Equal(t, []int64{100, 103, 107}, feRpc.subTxnIds)
	require.Equal(t, Done, job.progress.SubSyncState)
}

type txnInsertStubRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	rpc.IBeRpc

	mu              sync.Mutex
	beginTxnInsFn   func(spec *base.Spec, label string, tableIds []int64, stidNum int64) (*festruct.TBeginTxnResult_, error)
	commitTxnInsFn  func(spec *base.Spec, txnId int64, isTxnInsert bool, subTxnInfos []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error)
	rollbackTxnFn   func(spec *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error)
	ingestBeFn      func(ctx context.Context, req *bestruct.TIngestBinlogRequest, opts ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error)
	ingestedTxnIds  []int64
	committedTxns   int
	committedSubIds []int64
	rolledBackTxns  []int64
}

func (s *txnInsertStubRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return s, nil }
func (s *txnInsertStubRpc) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return s, nil }

func (s *txnInsertStubRpc) BeginTransactionForTxnInsert(spec *base.Spec, label string, tableIds []int64, stidNum int64) (*festruct.TBeginTxnResult_, error) {
	if s.beginTxnInsFn != nil {
		return s.beginTxnInsFn(spec, label, tableIds, stidNum)
	}
	return nil, fmt.Errorf("unexpected BeginTransactionForTxnInsert")
}

func (s *txnInsertStubRpc) CommitTransactionForTxnInsert(spec *base.Spec, txnId int64, isTxnInsert bool, subTxnInfos []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error) {
	s.mu.Lock()
	s.committedTxns++
	s.committedSubIds = testSubTxnIds(subTxnInfos)
	s.mu.Unlock()
	if s.commitTxnInsFn != nil {
		return s.commitTxnInsFn(spec, txnId, isTxnInsert, subTxnInfos)
	}
	return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

func (s *txnInsertStubRpc) RollbackTransaction(spec *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	s.mu.Lock()
	s.rolledBackTxns = append(s.rolledBackTxns, txnId)
	s.mu.Unlock()
	if s.rollbackTxnFn != nil {
		return s.rollbackTxnFn(spec, txnId)
	}
	return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

func (s *txnInsertStubRpc) IngestBinlog(ctx context.Context, req *bestruct.TIngestBinlogRequest, opts ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	s.mu.Lock()
	s.ingestedTxnIds = append(s.ingestedTxnIds, req.GetTxnId())
	s.mu.Unlock()
	if s.ingestBeFn != nil {
		return s.ingestBeFn(ctx, req, opts...)
	}
	return &bestruct.TIngestBinlogResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

type txnInsertStubThriftMetaFactory struct {
	fn func(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error)
}

func (f *txnInsertStubThriftMetaFactory) NewThriftMeta(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	return f.fn(spec, rpcFactory, tableIds)
}

func buildTxnInsertTestThriftMeta(spec *base.Spec, tableId int64, tableName string, partId int64, partRange string,
	indexId, tabletId, replicaId, backendId, version int64) *ThriftMeta {
	m := NewMeta(spec)
	m.Id = 1
	m.Backends[backendId] = &base.Backend{Id: backendId, Host: "127.0.0.1", BePort: 9060, HttpPort: 8040}
	tm := &TableMeta{
		DatabaseMeta:      &m.DatabaseMeta,
		Id:                tableId,
		Name:              tableName,
		BaseIndexId:       indexId,
		PartitionIdMap:    make(map[int64]*PartitionMeta),
		PartitionRangeMap: make(map[string]*PartitionMeta),
	}
	pm := &PartitionMeta{
		TableMeta:    tm,
		Id:           partId,
		Name:         "p1",
		Range:        partRange,
		IndexIdMap:   make(map[int64]*IndexMeta),
		IndexNameMap: make(map[string]*IndexMeta),
	}
	im := &IndexMeta{
		PartitionMeta: pm,
		Id:            indexId,
		Name:          tableName,
		IsBaseIndex:   true,
		TabletMetas:   btree.NewMap[int64, *TabletMeta](2),
		ReplicaMetas:  btree.NewMap[int64, *ReplicaMeta](2),
	}
	tab := &TabletMeta{
		IndexMeta:    im,
		Id:           tabletId,
		ReplicaMetas: btree.NewMap[int64, *ReplicaMeta](2),
	}
	rep := &ReplicaMeta{
		TabletMeta: tab,
		Id:         replicaId,
		TabletId:   tabletId,
		BackendId:  backendId,
		Version:    version,
	}
	tab.ReplicaMetas.Set(replicaId, rep)
	im.TabletMetas.Set(tabletId, tab)
	im.ReplicaMetas.Set(replicaId, rep)
	pm.IndexIdMap[indexId] = im
	pm.IndexNameMap[tableName] = im
	tm.PartitionIdMap[partId] = pm
	tm.PartitionRangeMap[partRange] = pm
	m.Tables[tableId] = tm
	m.TableName2IdMap[tableName] = tableId
	return &ThriftMeta{
		meta:                m,
		droppedPartitions:   map[int64]struct{}{},
		droppedTables:       map[int64]struct{}{},
		droppedIndexes:      map[int64]struct{}{},
		droppedIndexMap:     map[int64]int64{},
		droppedTableMap:     map[int64]int64{},
		droppedPartitionMap: map[int64]int64{},
	}
}

func newTxnInsertTestJob(t *testing.T, stub *txnInsertStubRpc) (*Job, storage.DB) {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "txn_insert.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	require.NoError(t, db.AddJob("txn_job", "{}", "S1"))

	progress := NewJobProgress("txn_job", TableSync, db)
	progress.NextWithPersist(100, TableIncrementalSync, Done, "")

	metaFactory := &txnInsertStubThriftMetaFactory{
		fn: func(spec *base.Spec, _ rpc.IRpcFactory, _ []int64) (*ThriftMeta, error) {
			if spec.TableId == 11 {
				return buildTxnInsertTestThriftMeta(spec, 11, "t1", 111, "[0,10)", 1001, 5001, 6001, 100, 10), nil
			}
			return buildTxnInsertTestThriftMeta(spec, 21, "t1", 211, "[0,10)", 2001, 7001, 8001, 200, 1), nil
		},
	}

	job := &Job{
		Name:               "txn_job",
		SyncType:           TableSync,
		Src:                base.Spec{TableId: 11, Table: "t1"},
		Dest:               base.Spec{TableId: 21, Table: "t1"},
		db:                 db,
		progress:           progress,
		jobFactory:         NewJobFactory(),
		concurrencyManager: rpc.NewConcurrencyManager(),
		ctx:                context.Background(),
		factory: &Factory{
			IRpcFactory:       stub,
			ThriftMetaFactory: metaFactory,
		},
	}
	return job, db
}

func TestBuildSubTxnIdMapValidation(t *testing.T) {
	t.Run("valid_mapping", func(t *testing.T) {
		m, err := buildSubTxnIdMap([]int64{1001, 1002, 1003}, []int64{2001, 2002, 2003})
		require.NoError(t, err)
		require.Equal(t, map[int64]int64{1001: 2001, 1002: 2002, 1003: 2003}, m)
	})

	cases := []struct {
		name   string
		source []int64
		dest   []int64
	}{
		{name: "empty_source", source: nil, dest: nil},
		{name: "empty_dest", source: []int64{1001, 1002}, dest: nil},
		{name: "fewer_dest", source: []int64{1001, 1002}, dest: []int64{2001}},
		{name: "more_dest", source: []int64{1001}, dest: []int64{2001, 2002}},
		{name: "zero_source_stid", source: []int64{1001, 0}, dest: []int64{2001, 2002}},
		{name: "zero_dest_stid", source: []int64{1001, 1002}, dest: []int64{2001, 0}},
		{name: "negative_dest_stid", source: []int64{1001}, dest: []int64{-1}},
		{name: "duplicate_source_stid", source: []int64{1001, 1001}, dest: []int64{2001, 2002}},
		{name: "duplicate_dest_stid", source: []int64{1001, 1002}, dest: []int64{2001, 2001}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := buildSubTxnIdMap(tc.source, tc.dest)
			require.Error(t, err)
			require.Nil(t, m)
		})
	}
}

func TestPipelinePrepareIngestJobMapsSubTxnIdsAndCommitsOrdered(t *testing.T) {
	for round := 0; round < 100; round++ {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		ctx := &TxnContext{
			CommitSeq:    101,
			TxnId:        9999,
			IsTxnInsert:  true,
			SourceStids:  []int64{1001, 1002, 1003},
			DestStids:    []int64{2001, 2002, 2003},
			DestTableIds: []int64{21},
			TableRecords: []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 7, Stid: 1003},
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
					{Id: 111, Range: "[0,10)", Version: 6, Stid: 1002},
				},
			}},
		}

		ingestJob, err := job.prepareIngestJob(ctx)
		require.NoError(t, err)
		require.Len(t, ingestJob.tabletIngestJobs, 3)

		var assignedStids []int64
		for _, h := range ingestJob.tabletIngestJobs {
			assignedStids = append(assignedStids, h.stid)
			ingestJob.appendSubTxnCommitInfos(h.stid, h.destTableId, &ttypes.TTabletCommitInfo{
				TabletId:  h.destTablet.Id,
				BackendId: 200,
			})
		}
		require.Equal(t, []int64{2003, 2001, 2002}, assignedStids)

		ctx.SubTxnInfos = ingestJob.GetSubTxnInfos()
		resync, err := job.commitTxn(ctx)
		require.NoError(t, err)
		require.Nil(t, resync)
		require.Equal(t, 1, stub.committedTxns)
		require.Equal(t, []int64{2001, 2002, 2003}, stub.committedSubIds, "round %d", round)
	}
}

func TestPipelineBeginTxnRejectsSubTxnCountMismatchAndRollsBack(t *testing.T) {
	stub := &txnInsertStubRpc{
		beginTxnInsFn: func(_ *base.Spec, _ string, _ []int64, stidNum int64) (*festruct.TBeginTxnResult_, error) {
			require.Equal(t, int64(2), stidNum)
			txnId := int64(8801)
			return &festruct.TBeginTxnResult_{
				Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				TxnId:     &txnId,
				SubTxnIds: []int64{2001}, // mismatch: expected 2
			}, nil
		},
	}
	job, _ := newTxnInsertTestJob(t, stub)
	job.initializePipelineContext()
	job.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

	ctx := &TxnContext{
		CommitSeq:    101,
		IsTxnInsert:  true,
		SourceStids:  []int64{1001, 1002},
		DestTableIds: []int64{21},
		TableRecords: []*record.TableRecord{{
			Id:       11,
			IndexIds: []int64{1001},
			PartitionRecords: []record.PartitionRecord{
				{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
				{Id: 111, Range: "[0,10)", Version: 6, Stid: 1002},
			},
		}},
	}

	err := job.beginTxn(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "count mismatch")
	require.Empty(t, stub.ingestedTxnIds)
	require.Equal(t, 0, stub.committedTxns)

	// Pipeline reset followed by rollbackPipeline must roll back the already-begun txn 8801.
	job.resetPipeline()
	require.True(t, job.isNeedRollbackPipeline())
	require.NoError(t, job.rollbackPipeline())
	require.Equal(t, RollbackPipeline, job.progress.SubSyncState)

	// Simulate rollback step execution.
	data := job.progress.InMemoryData.(*PipelineInMemoryData)
	require.Len(t, data.RunningTxnList, 1)
	_, err = job.rollbackTxn(data.RunningTxnList[0])
	require.NoError(t, err)
	require.Equal(t, []int64{8801}, stub.rolledBackTxns)
}

func TestPipelinePrepareIngestJobRejectsMismatchAndMissingStid(t *testing.T) {
	t.Run("stid_count_mismatch", func(t *testing.T) {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		ctx := &TxnContext{
			CommitSeq:    101,
			TxnId:        9999,
			IsTxnInsert:  true,
			SourceStids:  []int64{1001, 1002},
			DestStids:    []int64{2001}, // mismatch
			DestTableIds: []int64{21},
			TableRecords: []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
					{Id: 111, Range: "[0,10)", Version: 6, Stid: 1002},
				},
			}},
		}

		ingestJob, err := job.prepareIngestJob(ctx)
		require.Error(t, err)
		require.Nil(t, ingestJob)
		require.Empty(t, stub.ingestedTxnIds)
		require.Equal(t, 0, stub.committedTxns)
	})

	t.Run("missing_partition_stid_mapping", func(t *testing.T) {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		ctx := &TxnContext{
			CommitSeq:    101,
			TxnId:        9999,
			IsTxnInsert:  true,
			SourceStids:  []int64{1001, 1002},
			DestStids:    []int64{2001, 2002},
			DestTableIds: []int64{21},
			TableRecords: []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
					{Id: 111, Range: "[0,10)", Version: 6, Stid: 9999}, // not in SourceStids
				},
			}},
		}

		ingestJob, err := job.prepareIngestJob(ctx)
		require.Error(t, err)
		require.Nil(t, ingestJob)
		require.Contains(t, err.Error(), "dest sub txn id not found")
		require.Empty(t, stub.ingestedTxnIds)
	})

	t.Run("zero_partition_stid", func(t *testing.T) {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		ctx := &TxnContext{
			CommitSeq:    101,
			TxnId:        9999,
			IsTxnInsert:  true,
			SourceStids:  []int64{1001},
			DestStids:    []int64{2001},
			DestTableIds: []int64{21},
			TableRecords: []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 0},
				},
			}},
		}

		ingestJob, err := job.prepareIngestJob(ctx)
		require.Error(t, err)
		require.Nil(t, ingestJob)
		require.Contains(t, err.Error(), "invalid source sub txn id")
		require.Empty(t, stub.ingestedTxnIds)
	})
}

func TestPipelineCommitTxnRejectsEmptyOrMismatchedSubTxnInfos(t *testing.T) {
	cases := []struct {
		name string
		ctx  *TxnContext
	}{
		{
			name: "empty_sub_txn_infos",
			ctx: &TxnContext{
				CommitSeq:   101,
				TxnId:       9999,
				IsTxnInsert: true,
				SourceStids: []int64{1001, 1002},
				DestStids:   []int64{2001, 2002},
				SubTxnInfos: nil,
			},
		},
		{
			name: "stid_count_mismatch",
			ctx: &TxnContext{
				CommitSeq:   101,
				TxnId:       9999,
				IsTxnInsert: true,
				SourceStids: []int64{1001, 1002},
				DestStids:   []int64{2001},
				SubTxnInfos: []*festruct.TSubTxnInfo{testTxnInsertSubTxnInfo(2001, 21, 7001)},
			},
		},
		{
			name: "unknown_sub_txn_id",
			ctx: &TxnContext{
				CommitSeq:   101,
				TxnId:       9999,
				IsTxnInsert: true,
				SourceStids: []int64{1001},
				DestStids:   []int64{2001},
				SubTxnInfos: []*festruct.TSubTxnInfo{testTxnInsertSubTxnInfo(9999, 21, 7001)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &txnInsertStubRpc{}
			job, _ := newTxnInsertTestJob(t, stub)

			resync, err := job.commitTxn(tc.ctx)
			require.Error(t, err)
			require.Nil(t, resync)
			require.Equal(t, 0, stub.committedTxns, "CommitTransactionForTxnInsert must not be called")
		})
	}
}

func TestPipelineLaunchIngestJobRejectsEmptySubTxnInfos(t *testing.T) {
	stub := &txnInsertStubRpc{}
	job, _ := newTxnInsertTestJob(t, stub)
	job.initializePipelineContext()
	defer job.resetPipeline()

	linkCh := make(chan any, 1)
	prevCh := job.pipelineCtx.NextTxnLink
	job.pipelineCtx.NextTxnLink = linkCh

	ctx := &TxnContext{
		CommitSeq:    101,
		TxnId:        9999,
		IsTxnInsert:  true,
		SourceStids:  []int64{1001},
		DestStids:    []int64{2001},
		DestTableIds: []int64{21},
		TableRecords: []*record.TableRecord{{
			Id:       11,
			IndexIds: []int64{1001},
			PartitionRecords: []record.PartitionRecord{
				// Temp partition is skipped, producing zero tablet ingest jobs and empty subTxnInfos.
				{Id: 111, Range: "[0,10)", Version: 5, IsTemp: true, Stid: 1001},
			},
		}},
		Link: TxnLink{Prev: prevCh, Next: linkCh},
	}

	require.NoError(t, job.launchIngestJob(ctx))
	res := <-job.pipelineCtx.CommitCh
	require.Error(t, res.Err)
	require.Contains(t, res.Err.Error(), "empty subTxnInfos")
	require.Empty(t, res.SubTxnInfos)
}

func TestHandleUpsertTxnInsertMismatchAndEmptySubTxnRollback(t *testing.T) {
	t.Run("begin_transaction_mismatch_transitions_to_rollback", func(t *testing.T) {
		stub := &txnInsertStubRpc{
			beginTxnInsFn: func(_ *base.Spec, _ string, _ []int64, stidNum int64) (*festruct.TBeginTxnResult_, error) {
				require.Equal(t, int64(2), stidNum)
				txnId := int64(7701)
				return &festruct.TBeginTxnResult_{
					Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					TxnId:     &txnId,
					SubTxnIds: []int64{}, // mismatch: empty
				}, nil
			},
		}
		job, _ := newTxnInsertTestJob(t, stub)

		kind := festruct.TBinlogType_UPSERT
		seq := int64(101)
		payload := `{"commitSeq":101,"label":"lbl_101","stids":[1001,1002],"tableRecords":{"11":{"indexIds":[1001],"partitionRecords":[{"partitionId":111,"range":"[0,10)","version":5,"stid":1001},{"partitionId":111,"range":"[0,10)","version":6,"stid":1002}]}}}`
		binlog := &festruct.TBinlog{Type: &kind, CommitSeq: &seq, Data: &payload}

		err := job.handleUpsert(binlog)
		require.Error(t, err)
		require.Contains(t, err.Error(), "count mismatch")
		require.Equal(t, RollbackTransaction, job.progress.SubSyncState)
		require.Empty(t, stub.ingestedTxnIds)
		require.Equal(t, 0, stub.committedTxns)

		// Next handleUpsert executes RollbackTransaction and rolls back txn 7701.
		require.NoError(t, job.handleUpsert(nil))
		require.Equal(t, []int64{7701}, stub.rolledBackTxns)
		require.Equal(t, Done, job.progress.SubSyncState)
	})

	t.Run("ingest_binlog_checkpoint_mismatch_transitions_to_rollback", func(t *testing.T) {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		checkpoint, err := json.Marshal(map[string]any{
			"commit_seq":     int64(101),
			"txn_id":         int64(7702),
			"dest_table_ids": []int64{21},
			"is_txn_insert":  true,
			"source_stid":    []int64{1001, 1002},
			"desc_stid":      []int64{2001}, // mismatch
			"label":          "lbl_101",
			"table_records": []*record.TableRecord{{
				Id:       11,
				IndexIds: []int64{1001},
				PartitionRecords: []record.PartitionRecord{
					{Id: 111, Range: "[0,10)", Version: 5, Stid: 1001},
					{Id: 111, Range: "[0,10)", Version: 6, Stid: 1002},
				},
			}},
		})
		require.NoError(t, err)

		job.progress.SubSyncState = IngestBinlog
		job.progress.CommitSeq = 101
		job.progress.PersistData = string(checkpoint)
		job.progress.InMemoryData = nil

		err = job.handleUpsert(nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "count mismatch")
		require.Equal(t, RollbackTransaction, job.progress.SubSyncState)
		require.Empty(t, stub.ingestedTxnIds)
		require.Equal(t, 0, stub.committedTxns)
	})

	t.Run("commit_transaction_checkpoint_empty_subtxninfos_transitions_to_rollback", func(t *testing.T) {
		stub := &txnInsertStubRpc{}
		job, _ := newTxnInsertTestJob(t, stub)

		checkpoint, err := json.Marshal(map[string]any{
			"commit_seq":     int64(101),
			"txn_id":         int64(7703),
			"dest_table_ids": []int64{21},
			"is_txn_insert":  true,
			"source_stid":    []int64{1001, 1002},
			"desc_stid":      []int64{2001, 2002},
			"sub_txn_infos":  []*festruct.TSubTxnInfo{},
			"label":          "lbl_101",
		})
		require.NoError(t, err)

		job.progress.SubSyncState = CommitTransaction
		job.progress.CommitSeq = 101
		job.progress.PersistData = string(checkpoint)
		job.progress.InMemoryData = nil

		err = job.handleUpsert(nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "subTxnInfos is empty")
		require.Equal(t, RollbackTransaction, job.progress.SubSyncState)
		require.Equal(t, 0, stub.committedTxns)
	})
}

func TestIngestBinlogJobRejectsEmptyStidMapAndZeroStidForTxnInsert(t *testing.T) {
	stub := &txnInsertStubRpc{}
	job, _ := newTxnInsertTestJob(t, stub)

	ingestCtx := NewIngestContext(101, 9999, nil, nil, nil).withTxnInsert(true)
	ingestJob, err := NewIngestBinlogJob(ingestCtx, job)
	require.Error(t, err)
	require.Nil(t, ingestJob)
	require.Contains(t, err.Error(), "stid mapping is empty")

	// Direct guard in handleReplica: never fall back to main txnId when isTxnInsert is true.
	ingestJob = &IngestBinlogJob{
		ccrJob:         job,
		txnId:          9999,
		isTxnInsert:    true,
		srcBackendMap:  map[int64]*base.Backend{100: {Id: 100, Host: "127.0.0.1", HttpPort: 8040}},
		destBackendMap: map[int64]*base.Backend{200: {Id: 200, Host: "127.0.0.1", BePort: 9060}},
	}
	h := &tabletIngestBinlogHandler{
		ingestJob:       ingestJob,
		stid:            0, // invalid for txn insert
		binlogVersion:   5,
		srcTablet:       &TabletMeta{Id: 5001},
		destTablet:      &TabletMeta{Id: 7001},
		destPartitionId: 211,
		destTableId:     21,
	}
	ok := h.handleReplica(context.Background(), &ReplicaMeta{BackendId: 100}, &ReplicaMeta{Id: 8001, TabletId: 7001, BackendId: 200})
	require.False(t, ok)
	require.Error(t, ingestJob.Error())
	require.Empty(t, stub.ingestedTxnIds)
}
