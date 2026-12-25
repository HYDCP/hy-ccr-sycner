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
	"math"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/tidwall/btree"
)

type fakeReviewSpecer struct {
	base.Specer
	mu                 sync.Mutex
	partialSnapshotErr error
	droppedTables      []string
}

func (s *fakeReviewSpecer) GetValidBackupJob(string) (string, error) { return "", nil }
func (s *fakeReviewSpecer) CheckTableExistsByName(string) (bool, error) {
	return false, nil
}

func (s *fakeReviewSpecer) CreatePartialSnapshot(snapshotName, table string, partitions []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.partialSnapshotErr
}

func (s *fakeReviewSpecer) DropTable(tableName string, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.droppedTables = append(s.droppedTables, tableName)
	return nil
}

type fakeReviewSpecerFactory struct {
	src  *fakeReviewSpecer
	dest *fakeReviewSpecer
}

func (f *fakeReviewSpecerFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakeReviewThriftMetaFactory struct {
	env             *resyncEnv
	droppedTables   map[int64]struct{}
	droppedTableMap map[int64]int64
	srcMeta         *Meta
	destMeta        *Meta
}

func (f *fakeReviewThriftMetaFactory) NewThriftMeta(spec *base.Spec, _ rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	f.env.record("thrift.NewThriftMeta(%s,%v)", spec.Host, tableIds)
	m := NewMeta(spec)
	if spec.Host == "src" && f.srcMeta != nil {
		m = f.srcMeta
	} else if spec.Host != "src" && f.destMeta != nil {
		m = f.destMeta
	}
	return &ThriftMeta{
		meta:            m,
		droppedTables:   f.droppedTables,
		droppedTableMap: f.droppedTableMap,
	}, nil
}

type fakeReviewFeRpc struct {
	*fakeResyncFeRpc
	mu        sync.Mutex
	nextTxnId int64
}

func (f *fakeReviewFeRpc) BeginTransaction(spec *base.Spec, label string, tableIds []int64) (*festruct.TBeginTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextTxnId++
	txnId := f.nextTxnId
	dbId := int64(1)
	resp := festruct.NewTBeginTxnResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.TxnId = &txnId
	resp.DbId = &dbId
	return resp, nil
}

type fakeReviewRpcFactory struct {
	fe *fakeReviewFeRpc
}

func (f *fakeReviewRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return f.fe, nil }
func (f *fakeReviewRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	panic("fake: NewBeRpc is not expected")
}

func newReviewJob(t *testing.T, srcSpec *fakeReviewSpecer, destSpec *fakeReviewSpecer,
	thrift *fakeReviewThriftMetaFactory, fe *fakeReviewFeRpc, srcMeta, destMeta *fakeResyncMeta) (*resyncFixture, *Job) {
	t.Helper()
	f := newResyncFixture(t)
	if srcMeta != nil {
		f.srcMeta = srcMeta
	}
	if destMeta != nil {
		f.destMeta = destMeta
	}
	if fe == nil {
		fe = &fakeReviewFeRpc{fakeResyncFeRpc: f.fe, nextTxnId: 500}
	}
	if thrift == nil {
		thrift = &fakeReviewThriftMetaFactory{env: f.env}
	} else {
		thrift.env = f.env
	}
	f.factory = NewFactory(
		&fakeReviewRpcFactory{fe: fe},
		&fakeResyncMetaFactory{src: f.srcMeta, dest: f.destMeta},
		&fakeReviewSpecerFactory{src: srcSpec, dest: destSpec},
		thrift,
	)
	j := f.newJob(DBSync, "", "", nil)
	j.progress.TableNameMapping = map[int64]string{resyncSrcTableId: "t"}
	j.progress.Persist()
	return f, j
}

func makeDropTableBinlog(t *testing.T, commitSeq, tableId int64, tableName string) *festruct.TBinlog {
	t.Helper()
	raw, err := json.Marshal(&record.DropTable{
		TableId:   tableId,
		TableName: tableName,
	})
	if err != nil {
		t.Fatalf("marshal DropTable: %v", err)
	}
	data := string(raw)
	typ := festruct.TBinlogType_DROP_TABLE
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &typ,
		Data:      &data,
	}
}

func TestCcrResyncPartialSyncDroppedTableWithDropSeq(t *testing.T) {
	srcSpec := &fakeReviewSpecer{partialSnapshotErr: base.ErrBackupTableNotFound}
	destSpec := &fakeReviewSpecer{}
	thrift := &fakeReviewThriftMetaFactory{
		droppedTables:   map[int64]struct{}{resyncSrcTableId: {}},
		droppedTableMap: map[int64]int64{resyncSrcTableId: 105},
	}
	f, j := newReviewJob(t, srcSpec, destSpec, thrift, nil, nil, nil)
	f.destMeta.tableNames[resyncDestTableId] = "t"

	// Start a partial resync for commit 100 while TableMapping[1001] -> 2001 still exists.
	if err := j.NewPartialSnapshot(resyncSrcTableId, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}

	// Source table is dropped before/during CreatePartialSnapshot (drop commitSeq = 105).
	if err := j.partialSync(); err != nil {
		t.Fatalf("partialSync: %v", err)
	}
	expectState(t, "after dropped table partialSync", j.progress, DBTablesIncrementalSync, Done)

	// Binlogs before dropSeq (e.g. 104) are still filtered out.
	if !j.IsBinlogCommitted(resyncSrcTableId, 104) {
		t.Fatalf("expected binlog 104 before dropSeq 105 to be filtered")
	}

	// The DROP_TABLE binlog at commitSeq 105 must execute, drop the target table, and clear mappings.
	j.progress.CommitSeq = 105
	if err := j.handleDropTable(makeDropTableBinlog(t, 105, resyncSrcTableId, "t")); err != nil {
		t.Fatalf("handleDropTable: %v", err)
	}
	j.afterHandleBinlog(105)

	if len(destSpec.droppedTables) != 1 || destSpec.droppedTables[0] != "t" {
		t.Fatalf("dest DropTable calls = %v, want [t]", destSpec.droppedTables)
	}
	if _, ok := j.progress.TableMapping[resyncSrcTableId]; ok {
		t.Fatalf("TableMapping still contains dropped src table %d", resyncSrcTableId)
	}
	if _, ok := j.progress.TableNameMapping[resyncSrcTableId]; ok {
		t.Fatalf("TableNameMapping still contains dropped src table %d", resyncSrcTableId)
	}
	if j.progress.SyncState != DBIncrementalSync {
		t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
	}
	_ = f
}

func TestCcrResyncPartialSyncDroppedTableWithoutDropSeq(t *testing.T) {
	srcSpec := &fakeReviewSpecer{partialSnapshotErr: base.ErrBackupTableNotFound}
	destSpec := &fakeReviewSpecer{}
	// Older FE: dropped_tables contains the table, but dropped_table_map has no commit seq.
	thrift := &fakeReviewThriftMetaFactory{
		droppedTables: map[int64]struct{}{resyncSrcTableId: {}},
	}
	f, j := newReviewJob(t, srcSpec, destSpec, thrift, nil, nil, nil)
	f.destMeta.tableNames[resyncDestTableId] = "t"

	if err := j.NewPartialSnapshot(resyncSrcTableId, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	if err := j.partialSync(); err != nil {
		t.Fatalf("partialSync: %v", err)
	}
	expectState(t, "after dropped table partialSync (old FE)", j.progress, DBTablesIncrementalSync, Done)

	// Non-DROP binlogs for the dropped table are still skipped.
	if !j.IsBinlogCommitted(resyncSrcTableId, 104) {
		t.Fatalf("expected non-drop binlog 104 to be filtered when dropSeq is unknown")
	}

	// DROP_TABLE binlog must still execute and clean up TableCommitSeqMap sentinel so DBIncrementalSync resumes.
	j.progress.CommitSeq = 105
	if err := j.handleDropTable(makeDropTableBinlog(t, 105, resyncSrcTableId, "t")); err != nil {
		t.Fatalf("handleDropTable: %v", err)
	}
	j.afterHandleBinlog(105)

	if len(destSpec.droppedTables) != 1 || destSpec.droppedTables[0] != "t" {
		t.Fatalf("dest DropTable calls = %v, want [t]", destSpec.droppedTables)
	}
	if _, ok := j.progress.TableMapping[resyncSrcTableId]; ok {
		t.Fatalf("TableMapping still contains dropped src table %d", resyncSrcTableId)
	}
	if _, ok := j.progress.TableCommitSeqMap[resyncSrcTableId]; ok {
		t.Fatalf("TableCommitSeqMap still contains sentinel for dropped src table %d", resyncSrcTableId)
	}
	if j.progress.SyncState != DBIncrementalSync {
		t.Fatalf("SyncState = %s, want %s", j.progress.SyncState, DBIncrementalSync)
	}
}

func TestCcrResyncPartialSyncDroppedTableGenericHandleWithoutDropSeq(t *testing.T) {
	// Verify the generic HandleBinlog path (job_handle.go) also does not swallow DROP_TABLE under MaxInt64 sentinel.
	destSpec := &fakeReviewSpecer{}
	_, j := newReviewJob(t, &fakeReviewSpecer{}, destSpec, nil, nil, nil, nil)
	j.progress.SyncState = DBTablesIncrementalSync
	j.progress.CommitSeq = 105
	j.progress.TableCommitSeqMap = map[int64]int64{resyncSrcTableId: math.MaxInt64}

	var handled bool
	fn := buildGenericHandleMethod[*record.DropTable](&testDropTableHandle{
		onHandle: func(job *Job, commitSeq int64, r *record.DropTable) error {
			handled = true
			return nil
		},
	})
	if err := fn(j, makeDropTableBinlog(t, 105, resyncSrcTableId, "t")); err != nil {
		t.Fatalf("generic handle drop table: %v", err)
	}
	if !handled {
		t.Fatalf("expected DROP_TABLE to be executed in generic handler when TableCommitSeqMap has MaxInt64 sentinel")
	}
}

type testDropTableHandle struct {
	onHandle func(job *Job, commitSeq int64, r *record.DropTable) error
}

func (h *testDropTableHandle) Handle(job *Job, commitSeq int64, r *record.DropTable) error {
	return h.onHandle(job, commitSeq, r)
}
func (h *testDropTableHandle) IsIdempotent() bool { return true }
func (h *testDropTableHandle) IsBinlogCommitted(*Job, *record.DropTable) (bool, error) {
	return false, nil
}

func TestCcrResyncPartialSyncRenamedTableTracksOldDestTable(t *testing.T) {
	srcSpec := &fakeReviewSpecer{partialSnapshotErr: base.ErrBackupTableNotFound}
	destSpec := &fakeReviewSpecer{}
	thrift := &fakeReviewThriftMetaFactory{}
	f, j := newReviewJob(t, srcSpec, destSpec, thrift, nil, nil, nil)
	f.srcMeta.tableNames[resyncSrcTableId] = "u"
	f.destMeta.tableNames[resyncDestTableId] = "t"

	if err := j.NewPartialSnapshot(resyncSrcTableId, "t", []string{"p1"}, false, false); err != nil {
		t.Fatalf("NewPartialSnapshot: %v", err)
	}
	if err := j.partialSync(); err != nil {
		t.Fatalf("partialSync: %v", err)
	}

	expectState(t, "after renamed table partialSync", j.progress, DBPartialSync, BeginCreateSnapshot)
	if j.progress.PartialSyncData == nil || j.progress.PartialSyncData.Table != "u" ||
		j.progress.PartialSyncData.OldDestTableId != resyncDestTableId ||
		j.progress.PartialSyncData.OldDestTableName != "t" {
		t.Fatalf("PartialSyncData = %+v, want Table=u OldDestTableId=%d OldDestTableName=t",
			j.progress.PartialSyncData, resyncDestTableId)
	}
	stored, _ := f.stored()
	if stored.PartialSyncData == nil || stored.PartialSyncData.OldDestTableId != resyncDestTableId ||
		stored.PartialSyncData.OldDestTableName != "t" {
		t.Fatalf("persisted PartialSyncData = %+v, want OldDestTableId=%d OldDestTableName=t",
			stored.PartialSyncData, resyncDestTableId)
	}
}

func makeMinimalThriftMetaForIngest(spec *base.Spec, tableId, partitionId, indexId int64, tableName, partitionRange string) *Meta {
	m := NewMeta(spec)
	m.Backends = map[int64]*base.Backend{}
	tableMeta := &TableMeta{
		DatabaseMeta:      &m.DatabaseMeta,
		Id:                tableId,
		Name:              tableName,
		BaseIndexId:       indexId,
		PartitionIdMap:    map[int64]*PartitionMeta{},
		PartitionRangeMap: map[string]*PartitionMeta{},
	}
	part := &PartitionMeta{
		TableMeta:    tableMeta,
		Id:           partitionId,
		Name:         "p1",
		Range:        partitionRange,
		IndexIdMap:   map[int64]*IndexMeta{},
		IndexNameMap: map[string]*IndexMeta{},
	}
	idx := &IndexMeta{
		PartitionMeta: part,
		Id:            indexId,
		Name:          tableName,
		IsBaseIndex:   true,
		TabletMetas:   btree.NewMap[int64, *TabletMeta](degree),
		ReplicaMetas:  btree.NewMap[int64, *ReplicaMeta](degree),
	}
	part.IndexIdMap[indexId] = idx
	part.IndexNameMap[tableName] = idx
	tableMeta.PartitionIdMap[partitionId] = part
	tableMeta.PartitionRangeMap[partitionRange] = part
	m.Tables[tableId] = tableMeta
	m.TableName2IdMap[tableName] = tableId
	return m
}

func TestCcrResyncPipelineLaunchIngestRace(t *testing.T) {
	srcSpec := &base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"}
	destSpec := &base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"}

	srcPartitionId := int64(3001)
	destPartitionId := int64(4001)
	indexId := int64(5001)
	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"

	thrift := &fakeReviewThriftMetaFactory{
		srcMeta:  makeMinimalThriftMetaForIngest(srcSpec, resyncSrcTableId, srcPartitionId, indexId, "t", partRange),
		destMeta: makeMinimalThriftMetaForIngest(destSpec, resyncDestTableId, destPartitionId, indexId, "t", partRange),
	}
	_, j := newReviewJob(t, &fakeReviewSpecer{}, &fakeReviewSpecer{}, thrift, nil, nil, nil)

	const iterations = 20
	for i := 0; i < iterations; i++ {
		cancelCtx, cancel := context.WithCancel(context.Background())
		j.pipelineCtx = &JobPipelineContext{
			CommitCh: make(chan TxnIngestResult, 4),
			Context:  cancelCtx,
			Cancel:   cancel,
		}
		data := &PipelineInMemoryData{}
		j.progress.InMemoryData = data

		ctxA := &TxnContext{
			CommitSeq:    int64(101 + i*2),
			Label:        "label_a",
			DestTableIds: []int64{resyncDestTableId},
			TableRecords: []*record.TableRecord{
				{
					Id:       resyncSrcTableId,
					IndexIds: []int64{indexId},
					PartitionRecords: []record.PartitionRecord{
						{
							Id:        srcPartitionId,
							Range:     partRange,
							Version:   2,
							PrevToken: "tok-1",
							Token:     "tok-2",
						},
					},
				},
			},
		}
		ctxB := &TxnContext{
			CommitSeq:    int64(102 + i*2),
			Label:        "label_b",
			DestTableIds: []int64{resyncDestTableId},
		}

		if err := j.beginTxn(ctxA); err != nil {
			cancel()
			t.Fatalf("iter %d beginTxn(A): %v", i, err)
		}
		if err := j.launchIngestJob(ctxA); err != nil {
			cancel()
			t.Fatalf("iter %d launchIngestJob(A): %v", i, err)
		}
		// Immediately start txn B on the main goroutine before consuming A's CommitCh result:
		// beginTxn(B) calls PersistInMemoryData -> json.Marshal(RunningTxnList), reading ctxA.
		if err := j.beginTxn(ctxB); err != nil {
			cancel()
			t.Fatalf("iter %d beginTxn(B): %v", i, err)
		}

		gotCtx, err := j.pipelineCtx.takeNextCommitableTxn(true)
		cancel()
		if err != nil {
			t.Fatalf("iter %d takeNextCommitableTxn: %v", i, err)
		}
		if gotCtx != ctxA {
			t.Fatalf("iter %d got ctx %v, want ctxA", i, gotCtx)
		}
		if len(gotCtx.CcrSources) != 1 || gotCtx.CcrSources[0].GetTargetPartitionId() != destPartitionId ||
			gotCtx.CcrSources[0].GetPrevToken() != "tok-1" || gotCtx.CcrSources[0].GetToken() != "tok-2" {
			t.Fatalf("iter %d unexpected CcrSources: %+v", i, gotCtx.CcrSources)
		}
	}
}
