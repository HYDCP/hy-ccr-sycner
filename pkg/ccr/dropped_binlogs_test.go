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
	utils "github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/stretchr/testify/require"
)

type dropRollupCall struct {
	tableName string
	indexName string
}

type specifiedBinlogReq struct {
	table         string
	tableId       int64
	prevCommitSeq int64
	numAcquired   int64
}

type dropBinlogTestHarness struct {
	t   *testing.T
	db  storage.DB
	sql *fakeMysql

	mu sync.Mutex

	// binlogs stores DB-level binlogs in ascending commitSeq order.
	binlogs []*festruct.TBinlog
	// maxVisibleSeq limits GetBinlog batch queries (numAcquired > 1) so tests can
	// pause between commit seqs; 0 means no cap.
	maxVisibleSeq int64

	// Source/dest table metadata keyed by tableId.
	srcTables  map[int64]*festruct.TGetMetaTableMeta
	destTables map[int64]*festruct.TGetMetaTableMeta
	// DB-level dropped index metadata returned by source GetTableMeta.
	droppedIndexMap map[int64]int64
	droppedIndexes  []int64

	// Simulated dest state and call counters.
	nextTxnId         int64
	failNextCommitSeq map[int64]int
	committedTxns     []int64
	rolledBackTxns    []int64
	ingestedTablets   []int64
	dropRollupCalls   []dropRollupCall
	dropRollupErr     func(tableName, indexName string) error
	specifiedReqs     []specifiedBinlogReq
}

func newDropBinlogTestHarness(t *testing.T) *dropBinlogTestHarness {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "dropped_binlogs.db"))
	require.NoError(t, err)
	return &dropBinlogTestHarness{
		t:                 t,
		db:                db,
		sql:               newFakeMysql(t, nil),
		srcTables:         make(map[int64]*festruct.TGetMetaTableMeta),
		destTables:        make(map[int64]*festruct.TGetMetaTableMeta),
		droppedIndexMap:   make(map[int64]int64),
		nextTxnId:         5000,
		failNextCommitSeq: make(map[int64]int),
	}
}

func makeMetaTable(tableId int64, tableName string, partitionId int64, indexes map[int64]string, withReplicas bool) *festruct.TGetMetaTableMeta {
	metaIndexes := make([]*festruct.TGetMetaIndexMeta, 0, len(indexes))
	for idxId, idxName := range indexes {
		tabletId := idxId*10 + 1
		var replicas []*festruct.TGetMetaReplicaMeta
		if withReplicas {
			replicaId := tabletId*10 + 1
			replicas = []*festruct.TGetMetaReplicaMeta{
				{
					Id:        utils.ThriftValueWrapper(replicaId),
					BackendId: utils.ThriftValueWrapper(int64(1)),
					Version:   utils.ThriftValueWrapper(int64(100)),
				},
			}
		}
		metaIndexes = append(metaIndexes, &festruct.TGetMetaIndexMeta{
			Id:   utils.ThriftValueWrapper(idxId),
			Name: utils.ThriftValueWrapper(idxName),
			Tablets: []*festruct.TGetMetaTabletMeta{
				{
					Id:       utils.ThriftValueWrapper(tabletId),
					Replicas: replicas,
				},
			},
		})
	}
	return &festruct.TGetMetaTableMeta{
		Id:   utils.ThriftValueWrapper(tableId),
		Name: utils.ThriftValueWrapper(tableName),
		Partitions: []*festruct.TGetMetaPartitionMeta{
			{
				Id:             utils.ThriftValueWrapper(partitionId),
				Name:           utils.ThriftValueWrapper("p1"),
				Range:          utils.ThriftValueWrapper("[0, 100)"),
				VisibleVersion: utils.ThriftValueWrapper(int64(1)),
				Indexes:        metaIndexes,
			},
		},
	}
}

func makeUpsertBinlog(t *testing.T, commitSeq, tableId, partitionId, version int64, indexIds []int64) *festruct.TBinlog {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"commitSeq": commitSeq,
		"txnId":     commitSeq * 10,
		"timeStamp": commitSeq * 1000,
		"label":     fmt.Sprintf("upsert_%d", commitSeq),
		"dbId":      int64(100),
		"tableRecords": map[string]any{
			fmt.Sprintf("%d", tableId): map[string]any{
				"partitionRecords": []map[string]any{
					{
						"partitionId":     partitionId,
						"range":           "[0, 100)",
						"version":         version,
						"isTempPartition": false,
					},
				},
				"indexIds": indexIds,
			},
		},
	})
	require.NoError(t, err)
	binlogType := festruct.TBinlogType_UPSERT
	return &festruct.TBinlog{
		CommitSeq: utils.ThriftValueWrapper(commitSeq),
		Type:      &binlogType,
		DbId:      utils.ThriftValueWrapper(int64(100)),
		TableIds:  []int64{tableId},
		Data:      utils.ThriftValueWrapper(string(payload)),
	}
}

func makeDropRollupBinlog(t *testing.T, commitSeq, tableId int64, tableName string, indexId int64, indexName string) *festruct.TBinlog {
	t.Helper()
	payload, err := json.Marshal(record.DropRollup{
		DbId:      100,
		TableId:   tableId,
		TableName: tableName,
		IndexId:   indexId,
		IndexName: indexName,
	})
	require.NoError(t, err)
	binlogType := festruct.TBinlogType_DROP_ROLLUP
	return &festruct.TBinlog{
		CommitSeq: utils.ThriftValueWrapper(commitSeq),
		Type:      &binlogType,
		DbId:      utils.ThriftValueWrapper(int64(100)),
		TableIds:  []int64{tableId},
		Data:      utils.ThriftValueWrapper(string(payload)),
	}
}

func (h *dropBinlogTestHarness) newJob(syncType SyncType, srcTable, destTable string, srcTableId, destTableId int64, tableMapping map[int64]int64, prevCommitSeq int64) *Job {
	h.t.Helper()
	host, port := h.sql.hostPort()
	jobName := fmt.Sprintf("drop_binlog_job_%s", syncType)
	srcSpec := base.Spec{
		Frontend: base.Frontend{Host: "src", Port: "9030"},
		Database: "src_db",
		DbId:     100,
		Table:    srcTable,
		TableId:  srcTableId,
	}
	destSpec := base.Spec{
		Frontend: base.Frontend{Host: host, Port: port},
		Database: "dest_db",
		DbId:     200,
		Table:    destTable,
		TableId:  destTableId,
	}

	syncState := TableIncrementalSync
	if syncType == DBSync {
		syncState = DBIncrementalSync
	}

	progress := NewJobProgress(jobName, syncType, h.db)
	progress.SyncState = syncState
	progress.SubSyncState = Done
	progress.PrevCommitSeq = prevCommitSeq
	progress.CommitSeq = prevCommitSeq
	progress.PrevTxnId = -1
	if tableMapping != nil {
		progress.TableMapping = utils.CopyMap(tableMapping)
	}
	progress.Persist()

	return h.buildJobWithProgress(jobName, syncType, srcSpec, destSpec, progress)
}

func (h *dropBinlogTestHarness) restartJob(prev *Job) *Job {
	h.t.Helper()
	progress, err := NewJobProgressFromJson(prev.Name, h.db)
	require.NoError(h.t, err)
	return h.buildJobWithProgress(prev.Name, prev.SyncType, prev.Src, prev.Dest, progress)
}

func (h *dropBinlogTestHarness) buildJobWithProgress(jobName string, syncType SyncType, srcSpec, destSpec base.Spec, progress *JobProgress) *Job {
	fe := &dropBinlogFeRpc{h: h}
	be := &dropBinlogBeRpc{h: h}
	factory := NewFactory(
		&dropBinlogRpcFactory{fe: fe, be: be},
		&dropBinlogMetaFactory{},
		&dropBinlogSpecerFactory{h: h},
		DefaultThriftMetaFactory,
	)
	ctx, cancel := context.WithCancel(context.Background())
	h.t.Cleanup(cancel)
	j := &Job{
		Name:               jobName,
		Id:                 "id-1",
		SyncType:           syncType,
		Src:                srcSpec,
		Dest:               destSpec,
		ISrc:               &dropBinlogSpecer{h: h, isSrc: true},
		IDest:              &dropBinlogSpecer{h: h, isSrc: false},
		srcMeta:            &dropBinlogMeta{},
		destMeta:           &dropBinlogMeta{},
		State:              JobRunning,
		factory:            factory,
		progress:           progress,
		db:                 h.db,
		jobFactory:         NewJobFactory(),
		concurrencyManager: rpc.NewConcurrencyManager(),
		ctx:                ctx,
		cancel:             cancel,
	}
	j.Extra.InterruptCh = make(chan any, 1)
	progress.isDeleted = &j.isDeleted
	return j
}

type dropBinlogRpcFactory struct {
	fe rpc.IFeRpc
	be rpc.IBeRpc
}

func (f *dropBinlogRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return f.fe, nil }
func (f *dropBinlogRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return f.be, nil }

type dropBinlogMetaFactory struct{}

func (f *dropBinlogMetaFactory) NewMeta(*base.Spec) Metaer { return &dropBinlogMeta{} }

type dropBinlogMeta struct{ Metaer }

func (m *dropBinlogMeta) IsMaterializedViewTable(int64) (bool, error) { return false, nil }

type dropBinlogSpecerFactory struct{ h *dropBinlogTestHarness }

func (f *dropBinlogSpecerFactory) NewSpecer(spec *base.Spec) base.Specer {
	return &dropBinlogSpecer{h: f.h, isSrc: spec.Host == "src"}
}

type dropBinlogSpecer struct {
	base.Specer
	h     *dropBinlogTestHarness
	isSrc bool
}

func (s *dropBinlogSpecer) DropRollup(tableName, indexName string) error {
	s.h.mu.Lock()
	s.h.dropRollupCalls = append(s.h.dropRollupCalls, dropRollupCall{
		tableName: tableName,
		indexName: indexName,
	})
	errFn := s.h.dropRollupErr
	s.h.mu.Unlock()
	if errFn != nil {
		return errFn(tableName, indexName)
	}
	return nil
}

type dropBinlogBeRpc struct {
	rpc.IBeRpc
	h *dropBinlogTestHarness
}

func (b *dropBinlogBeRpc) IngestBinlog(_ context.Context, req *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	b.h.mu.Lock()
	b.h.ingestedTablets = append(b.h.ingestedTablets, req.GetLocalTabletId())
	b.h.mu.Unlock()
	return &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

type dropBinlogFeRpc struct {
	rpc.IFeRpc
	h *dropBinlogTestHarness
}

func (fe *dropBinlogFeRpc) GetBackends(spec *base.Spec) (*festruct.TGetBackendMetaResult_, error) {
	brpcPort := ttypes.TPort(8060)
	return &festruct.TGetBackendMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Backends: []*ttypes.TBackend{
			{
				Id:       utils.ThriftValueWrapper(int64(1)),
				Host:     spec.Host,
				BePort:   9060,
				HttpPort: 8040,
				BrpcPort: &brpcPort,
			},
		},
	}, nil
}

func (fe *dropBinlogFeRpc) GetTableMeta(spec *base.Spec, tableIds []int64) (*festruct.TGetMetaResult_, error) {
	fe.h.mu.Lock()
	defer fe.h.mu.Unlock()

	var source map[int64]*festruct.TGetMetaTableMeta
	dbMeta := &festruct.TGetMetaDBMeta{
		Id:   utils.ThriftValueWrapper(spec.DbId),
		Name: utils.ThriftValueWrapper(spec.Database),
	}
	if spec.Host == "src" {
		source = fe.h.srcTables
		dbMeta.DroppedIndexMap = utils.CopyMap(fe.h.droppedIndexMap)
		dbMeta.DroppedIndexes = append([]int64(nil), fe.h.droppedIndexes...)
	} else {
		source = fe.h.destTables
	}

	tables := make([]*festruct.TGetMetaTableMeta, 0, len(tableIds))
	for _, tid := range tableIds {
		if tm, ok := source[tid]; ok {
			tables = append(tables, tm)
		}
	}
	dbMeta.Tables = tables
	return &festruct.TGetMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		DbMeta: dbMeta,
	}, nil
}

func (fe *dropBinlogFeRpc) GetBinlog(spec *base.Spec, prevCommitSeq, numAcquired int64) (*festruct.TGetBinlogResult_, error) {
	fe.h.mu.Lock()
	defer fe.h.mu.Unlock()

	if numAcquired == 1 {
		fe.h.specifiedReqs = append(fe.h.specifiedReqs, specifiedBinlogReq{
			table:         spec.Table,
			tableId:       spec.TableId,
			prevCommitSeq: prevCommitSeq,
			numAcquired:   numAcquired,
		})
	}

	// Simulate Doris FE TableBinlog vs DBBinlog filtering:
	// when spec.Table != "", FE only returns binlogs belonging to spec.TableId.
	matched := make([]*festruct.TBinlog, 0, numAcquired)
	for _, bl := range fe.h.binlogs {
		seq := bl.GetCommitSeq()
		if seq <= prevCommitSeq {
			continue
		}
		if numAcquired > 1 && fe.h.maxVisibleSeq > 0 && seq > fe.h.maxVisibleSeq {
			continue
		}
		if spec.Table != "" {
			belongs := false
			for _, tid := range bl.GetTableIds() {
				if tid == spec.TableId {
					belongs = true
					break
				}
			}
			if !belongs {
				continue
			}
		}
		matched = append(matched, bl)
		if int64(len(matched)) >= numAcquired {
			break
		}
	}

	if len(matched) == 0 {
		return &festruct.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
		}, nil
	}
	return &festruct.TGetBinlogResult_{
		Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Binlogs: matched,
	}, nil
}

func (fe *dropBinlogFeRpc) BeginTransaction(_ *base.Spec, _ string, _ []int64) (*festruct.TBeginTxnResult_, error) {
	fe.h.mu.Lock()
	defer fe.h.mu.Unlock()
	fe.h.nextTxnId++
	txnId := fe.h.nextTxnId
	return &festruct.TBeginTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		TxnId:  utils.ThriftValueWrapper(txnId),
		DbId:   utils.ThriftValueWrapper(int64(200)),
	}, nil
}

func (fe *dropBinlogFeRpc) CommitTransaction(_ *base.Spec, txnId int64, _ []*ttypes.TTabletCommitInfo, _ bool, _ ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	fe.h.mu.Lock()
	defer fe.h.mu.Unlock()
	if rem := fe.h.failNextCommitSeq[txnId]; rem > 0 {
		fe.h.failNextCommitSeq[txnId] = rem - 1
		return nil, errors.New("injected commit error")
	}
	if rem := fe.h.failNextCommitSeq[-1]; rem > 0 {
		fe.h.failNextCommitSeq[-1] = rem - 1
		return nil, errors.New("injected commit error")
	}
	fe.h.committedTxns = append(fe.h.committedTxns, txnId)
	return &festruct.TCommitTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (fe *dropBinlogFeRpc) RollbackTransaction(_ *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	fe.h.mu.Lock()
	defer fe.h.mu.Unlock()
	fe.h.rolledBackTxns = append(fe.h.rolledBackTxns, txnId)
	return &festruct.TRollbackTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (fe *dropBinlogFeRpc) LockBinlog(_ *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	return &festruct.TLockBinlogResult_{
		Status:          &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		LockedCommitSeq: utils.ThriftValueWrapper(commitSeq),
	}, nil
}

// TestTableSyncSkipsOtherTableDropRollup verifies that a TableSync job for table A
// does not query other tables' DROP ROLLUP commit seqs (e.g. table B's 102) from
// table A's binlog stream, so it does not get stuck in either commit mode.
func TestTableSyncSkipsOtherTableDropRollup(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)

			h := newDropBinlogTestHarness(t)
			h.srcTables[1001] = makeMetaTable(1001, "tbl_a", 10, map[int64]string{1001: "tbl_a"}, true)
			h.destTables[2001] = makeMetaTable(2001, "tbl_a_dest", 20, map[int64]string{2001: "tbl_a_dest"}, false)
			// DB-level dropped index map includes table B's DROP ROLLUP at seq 102 and
			// additional unrelated dropped indexes.
			h.droppedIndexMap = map[int64]int64{
				9001: 99,
				9002: 102, // table B DROP ROLLUP interleaved between A's 101 and 103
				9003: 105,
			}
			h.droppedIndexes = []int64{9001, 9002, 9003}
			h.binlogs = []*festruct.TBinlog{
				makeUpsertBinlog(t, 101, 1001, 10, 2, []int64{1001}),
				makeDropRollupBinlog(t, 102, 1002, "tbl_b", 9002, "r_b"),
				makeUpsertBinlog(t, 103, 1001, 10, 3, []int64{1001}),
			}

			job := h.newJob(TableSync, "tbl_a", "tbl_a_dest", 1001, 2001, nil, 100)
			require.NoError(t, job.incrementalSync())

			require.Equal(t, int64(103), job.progress.PrevCommitSeq)
			require.Len(t, h.committedTxns, 2)
			require.Empty(t, h.dropRollupCalls, "table B's DROP ROLLUP must not be executed on dest table A")
			require.Empty(t, h.specifiedReqs, "TableSync must not call GetSpecifiedBinlog for other tables' dropped indexes")
			require.Empty(t, job.Extra.DroppedIndexes)
			require.Empty(t, job.Extra.CachedBinlogs)
			require.Empty(t, job.Extra.AppliedBinlogs)
		})
	}
}

// TestTableSyncAppliesOwnDropRollupAndPrunesState verifies that a TableSync job still
// applies its own table's future DROP ROLLUP ahead of time while skipping other tables'
// entries, retains compensation state until the safe commit seq passes 103, avoids
// executing DROP ROLLUP twice, and prunes CachedBinlogs/AppliedBinlogs/DroppedIndexes
// once PrevCommitSeq reaches 103.
func TestTableSyncAppliesOwnDropRollupAndPrunesState(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)

			h := newDropBinlogTestHarness(t)
			// Source table A already dropped rollup index 1101 ("r_a") at seq 103.
			h.srcTables[1001] = makeMetaTable(1001, "tbl_a", 10, map[int64]string{1001: "tbl_a"}, true)
			h.destTables[2001] = makeMetaTable(2001, "tbl_a_dest", 20, map[int64]string{2001: "tbl_a_dest", 2101: "r_a"}, false)
			h.droppedIndexMap = map[int64]int64{
				1101: 103, // table A rollup dropped at 103
				9002: 102, // table B rollup dropped at 102 (must be ignored)
			}
			h.droppedIndexes = []int64{1101, 9002}
			h.binlogs = []*festruct.TBinlog{
				makeUpsertBinlog(t, 101, 1001, 10, 2, []int64{1001, 1101}),
				makeDropRollupBinlog(t, 102, 1002, "tbl_b", 9002, "r_b"),
				makeDropRollupBinlog(t, 103, 1001, "tbl_a", 1101, "r_a"),
				makeUpsertBinlog(t, 104, 1001, 10, 3, []int64{1001}),
			}

			job := h.newJob(TableSync, "tbl_a", "tbl_a_dest", 1001, 2001, nil, 100)

			// Phase 1: only expose up to seq 101 so we can inspect state before 103 is consumed.
			h.maxVisibleSeq = 101
			require.NoError(t, job.incrementalSync())

			require.Equal(t, int64(101), job.progress.PrevCommitSeq)
			require.Equal(t, []dropRollupCall{{tableName: "tbl_a_dest", indexName: "r_a"}}, h.dropRollupCalls)
			require.Len(t, h.specifiedReqs, 1)
			require.Equal(t, int64(102), h.specifiedReqs[0].prevCommitSeq, "should query only own table's seq 103 (prev=102)")
			require.Contains(t, job.Extra.CachedBinlogs, int64(103))
			require.Contains(t, job.Extra.AppliedBinlogs, int64(103))
			require.Contains(t, job.Extra.DroppedIndexes, int64(1101))
			require.NotContains(t, job.Extra.DroppedIndexes, int64(9002))

			// Phase 2: expose remaining binlogs (103 DROP ROLLUP, 104 UPSERT) and catch up.
			h.maxVisibleSeq = 0
			require.NoError(t, job.incrementalSync())

			require.Equal(t, int64(104), job.progress.PrevCommitSeq)
			require.Len(t, h.committedTxns, 2)
			require.Len(t, h.dropRollupCalls, 1, "already-applied DROP ROLLUP at 103 must not execute a second time")
			require.Empty(t, job.Extra.CachedBinlogs, "expired CachedBinlogs must be pruned once safe seq >= 103")
			require.Empty(t, job.Extra.AppliedBinlogs, "expired AppliedBinlogs must be pruned once safe seq >= 103")
			require.Empty(t, job.Extra.DroppedIndexes, "expired DroppedIndexes must be pruned once safe seq >= 103")
			require.Empty(t, job.Extra.droppedIndexSeqs)
		})
	}
}

// TestDropRollupPreservedOnRollbackAndRecoveredOnRestart checks both rollback reuse
// (compensation state survives rollback and source GC of droppedIndexMap) and restart
// recovery (rebuilding state idempotently with allowNotExists=true).
func TestDropRollupPreservedOnRollbackAndRecoveredOnRestart(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback/pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)

			h := newDropBinlogTestHarness(t)
			h.srcTables[1001] = makeMetaTable(1001, "tbl_a", 10, map[int64]string{1001: "tbl_a"}, true)
			h.destTables[2001] = makeMetaTable(2001, "tbl_a_dest", 20, map[int64]string{2001: "tbl_a_dest"}, false)
			h.droppedIndexMap = map[int64]int64{1101: 103}
			h.droppedIndexes = []int64{1101}
			h.binlogs = []*festruct.TBinlog{
				makeUpsertBinlog(t, 101, 1001, 10, 2, []int64{1001, 1101}),
				makeUpsertBinlog(t, 102, 1001, 10, 3, []int64{1001, 1101}),
				makeDropRollupBinlog(t, 103, 1001, "tbl_a", 1101, "r_a"),
			}

			job := h.newJob(TableSync, "tbl_a", "tbl_a_dest", 1001, 2001, nil, 100)

			// Commit 101 first; 103 is applied ahead of time.
			h.maxVisibleSeq = 101
			require.NoError(t, job.incrementalSync())
			require.Equal(t, int64(101), job.progress.PrevCommitSeq)
			require.Len(t, h.dropRollupCalls, 1)

			// Fail commit of 102 once to trigger rollback.
			h.maxVisibleSeq = 102
			h.failNextCommitSeq[-1] = 1
			err := job.incrementalSync()
			require.Error(t, err)

			// Simulate source GC clearing droppedIndexMap before 102 is replayed.
			h.mu.Lock()
			h.droppedIndexMap = map[int64]int64{}
			h.droppedIndexes = nil
			h.mu.Unlock()

			// Compensation state for 103/1101 must still be intact after rollback.
			require.Contains(t, job.Extra.CachedBinlogs, int64(103))
			require.Contains(t, job.Extra.AppliedBinlogs, int64(103))
			require.Contains(t, job.Extra.DroppedIndexes, int64(1101))

			// Replay 102 and consume 103; 102 reuses Extra.DroppedIndexes[1101] without
			// re-fetching or re-executing DROP ROLLUP.
			h.maxVisibleSeq = 0
			require.NoError(t, job.incrementalSync())
			// In non-pipeline mode, the first call after CommitTransaction failure runs
			// RollbackTransaction recovery and returns; run once more to complete catch-up.
			if job.progress.PrevCommitSeq < 103 {
				require.NoError(t, job.incrementalSync())
			}

			require.Equal(t, int64(103), job.progress.PrevCommitSeq)
			require.NotEmpty(t, h.rolledBackTxns)
			require.Len(t, h.dropRollupCalls, 1)
			require.Len(t, h.specifiedReqs, 1)
			require.Empty(t, job.Extra.CachedBinlogs)
			require.Empty(t, job.Extra.AppliedBinlogs)
			require.Empty(t, job.Extra.DroppedIndexes)
		})

		t.Run(fmt.Sprintf("restart/pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)

			h := newDropBinlogTestHarness(t)
			h.srcTables[1001] = makeMetaTable(1001, "tbl_a", 10, map[int64]string{1001: "tbl_a"}, true)
			h.destTables[2001] = makeMetaTable(2001, "tbl_a_dest", 20, map[int64]string{2001: "tbl_a_dest"}, false)
			h.droppedIndexMap = map[int64]int64{1101: 103}
			h.droppedIndexes = []int64{1101}
			h.binlogs = []*festruct.TBinlog{
				makeUpsertBinlog(t, 101, 1001, 10, 2, []int64{1001, 1101}),
				makeUpsertBinlog(t, 102, 1001, 10, 3, []int64{1001, 1101}),
				makeDropRollupBinlog(t, 103, 1001, "tbl_a", 1101, "r_a"),
			}

			job := h.newJob(TableSync, "tbl_a", "tbl_a_dest", 1001, 2001, nil, 100)
			h.maxVisibleSeq = 101
			require.NoError(t, job.incrementalSync())
			require.Equal(t, int64(101), job.progress.PrevCommitSeq)

			// Simulate process restart: in-memory Extra maps are lost, and dest already
			// dropped rollup r_a during 101.
			h.dropRollupErr = func(_, indexName string) error {
				return fmt.Errorf("Materialized view [%s] does not exist", indexName)
			}
			restarted := h.restartJob(job)
			require.Empty(t, restarted.Extra.AppliedBinlogs)
			require.Empty(t, restarted.Extra.DroppedIndexes)

			h.maxVisibleSeq = 0
			require.NoError(t, restarted.incrementalSync())

			require.Equal(t, int64(103), restarted.progress.PrevCommitSeq)
			require.Len(t, h.committedTxns, 2)
			// 101 called DropRollup once before restart; 102 called it once idempotently
			// after restart (allowNotExists=true); 103 hit AppliedBinlogs and skipped.
			require.Len(t, h.dropRollupCalls, 2)
			require.Empty(t, restarted.Extra.CachedBinlogs)
			require.Empty(t, restarted.Extra.AppliedBinlogs)
			require.Empty(t, restarted.Extra.DroppedIndexes)
		})
	}
}

// TestDBSyncApplyDroppedBinlogsAvoidsFullRescanAndPrunes verifies that DBSync jobs
// do not fetch unrelated tables' dropped indexes or pollute Extra.DroppedIndexes when
// DB-level droppedIndexMap contains many unrelated entries, while still applying
// matched tables' DROP ROLLUP and pruning state after passing the safe commit seq.
func TestDBSyncApplyDroppedBinlogsAvoidsFullRescanAndPrunes(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		t.Run(fmt.Sprintf("pipeline=%t", pipeline), func(t *testing.T) {
			withFlag(t, &featurePipelineCommit, pipeline)

			h := newDropBinlogTestHarness(t)
			h.srcTables[1001] = makeMetaTable(1001, "tbl_a", 10, map[int64]string{1001: "tbl_a"}, true)
			h.srcTables[1002] = makeMetaTable(1002, "tbl_b", 11, map[int64]string{1002: "tbl_b"}, true)
			h.destTables[2001] = makeMetaTable(2001, "tbl_a", 20, map[int64]string{2001: "tbl_a"}, false)
			h.destTables[2002] = makeMetaTable(2002, "tbl_b", 21, map[int64]string{2002: "tbl_b"}, false)

			// Populate 200 unrelated dropped index entries in the DB-level map.
			for i := int64(0); i < 200; i++ {
				idxId := int64(50000) + i
				h.droppedIndexMap[idxId] = 200 + i
				h.droppedIndexes = append(h.droppedIndexes, idxId)
			}
			// Plus table A's own rollup dropped at 104.
			h.droppedIndexMap[1101] = 104
			h.droppedIndexes = append(h.droppedIndexes, 1101)

			h.binlogs = []*festruct.TBinlog{
				makeUpsertBinlog(t, 101, 1002, 11, 2, []int64{1002}),
				makeUpsertBinlog(t, 102, 1002, 11, 3, []int64{1002}),
				makeUpsertBinlog(t, 103, 1001, 10, 2, []int64{1001, 1101}),
				makeDropRollupBinlog(t, 104, 1001, "tbl_a", 1101, "r_a"),
			}

			job := h.newJob(DBSync, "", "", 0, 0, map[int64]int64{1001: 2001, 1002: 2002}, 100)

			// Step 1: process two upserts of table B (no dropped indexes involved).
			h.maxVisibleSeq = 102
			require.NoError(t, job.incrementalSync())
			require.Equal(t, int64(102), job.progress.PrevCommitSeq)
			require.Empty(t, h.specifiedReqs, "table B upserts must not query any of the 200 unrelated dropped index seqs")
			require.Empty(t, job.Extra.DroppedIndexes)

			// Step 2: process table A upsert at 103 (references dropped index 1101 -> 104).
			h.maxVisibleSeq = 103
			require.NoError(t, job.incrementalSync())
			require.Equal(t, int64(103), job.progress.PrevCommitSeq)
			require.Len(t, h.specifiedReqs, 1, "only the matched index 1101's seq 104 should be fetched")
			require.Equal(t, int64(103), h.specifiedReqs[0].prevCommitSeq)
			require.Equal(t, []dropRollupCall{{tableName: "tbl_a", indexName: "r_a"}}, h.dropRollupCalls)
			require.Len(t, job.Extra.DroppedIndexes, 1)
			require.Contains(t, job.Extra.DroppedIndexes, int64(1101))

			// Step 3: consume 104 DROP ROLLUP and confirm all compensation state is pruned.
			h.maxVisibleSeq = 0
			require.NoError(t, job.incrementalSync())
			require.Equal(t, int64(104), job.progress.PrevCommitSeq)
			require.Len(t, h.dropRollupCalls, 1)
			require.Empty(t, job.Extra.CachedBinlogs)
			require.Empty(t, job.Extra.AppliedBinlogs)
			require.Empty(t, job.Extra.DroppedIndexes)
			require.Empty(t, job.Extra.droppedIndexSeqs)
		})
	}
}

func TestSafeDroppedBinlogCommitSeqRespectsInflightTxns(t *testing.T) {
	j := &Job{
		progress: &JobProgress{
			PrevCommitSeq: 105,
			SubSyncState:  CommitPipeline,
			InMemoryData: &PipelineInMemoryData{
				RunningTxnList: []*TxnContext{
					{CommitSeq: 103},
					{CommitSeq: 104},
				},
			},
		},
	}
	j.Extra.CachedBinlogs = map[int64]*festruct.TBinlog{
		102: {CommitSeq: utils.ThriftValueWrapper(int64(102))},
		103: {CommitSeq: utils.ThriftValueWrapper(int64(103))},
		105: {CommitSeq: utils.ThriftValueWrapper(int64(105))},
	}
	j.Extra.AppliedBinlogs = map[int64]any{
		102: struct{}{},
		103: struct{}{},
		105: struct{}{},
	}
	j.recordDroppedIndex(1000, 102)
	j.recordDroppedIndex(1001, 103)
	j.recordDroppedIndex(1002, 105)

	// While txn 103 is still in-flight, safe commit seq must stay at 102 (103 - 1).
	safeSeq := j.safeDroppedBinlogCommitSeq()
	require.Equal(t, int64(102), safeSeq)
	j.pruneDroppedBinlogState(safeSeq)

	require.NotContains(t, j.Extra.CachedBinlogs, int64(102))
	require.Contains(t, j.Extra.CachedBinlogs, int64(103))
	require.Contains(t, j.Extra.CachedBinlogs, int64(105))
	require.NotContains(t, j.Extra.AppliedBinlogs, int64(102))
	require.Contains(t, j.Extra.AppliedBinlogs, int64(103))
	require.NotContains(t, j.Extra.DroppedIndexes, int64(1000))
	require.Contains(t, j.Extra.DroppedIndexes, int64(1001))

	// Once SubSyncState returns to Done (even if stale InMemoryData remains), PrevCommitSeq is safe.
	j.progress.SubSyncState = Done
	safeSeq = j.safeDroppedBinlogCommitSeq()
	require.Equal(t, int64(105), safeSeq)
	j.pruneDroppedBinlogState(safeSeq)

	require.Empty(t, j.Extra.CachedBinlogs)
	require.Empty(t, j.Extra.AppliedBinlogs)
	require.Empty(t, j.Extra.DroppedIndexes)
	require.Empty(t, j.Extra.droppedIndexSeqs)
}
