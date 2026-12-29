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
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/tidwall/btree"
)

const (
	pipelineRollbackJobName     = "pipeline_meta_rollback_job"
	pipelineRollbackSrcTableId  = int64(1001)
	pipelineRollbackDestTableId = int64(2001)
	pipelineRollbackSrcPartId   = int64(3001)
	pipelineRollbackDestPartId  = int64(4001)
	pipelineRollbackIndexId     = int64(5001)
)

type fakePipelineRollbackFeRpc struct {
	rpc.IFeRpc

	mu               sync.Mutex
	nextTxnId        int64
	binlogBatches    [][]*festruct.TBinlog
	getBinlogSeqs    []int64
	beginTxnIds      []int64
	committedTxnIds  []int64
	rolledBackTxnIds []int64
	rollbackStatus   map[int64]*tstatus.TStatus
	rollbackErrs     map[int64][]error
	rollbackNilResp  map[int64]bool
	commitStatus     *tstatus.TStatus
	onRollback       func(txnId int64)
}

func (f *fakePipelineRollbackFeRpc) GetBinlog(_ *base.Spec, commitSeq int64, _ int64) (*festruct.TGetBinlogResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getBinlogSeqs = append(f.getBinlogSeqs, commitSeq)
	resp := festruct.NewTGetBinlogResult_()
	if len(f.binlogBatches) == 0 {
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
		return resp, nil
	}
	batch := f.binlogBatches[0]
	f.binlogBatches = f.binlogBatches[1:]
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.Binlogs = batch
	return resp, nil
}

func (f *fakePipelineRollbackFeRpc) BeginTransaction(_ *base.Spec, _ string, _ []int64) (*festruct.TBeginTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextTxnId == 0 {
		f.nextTxnId = 501
	}
	txnId := f.nextTxnId
	f.nextTxnId++
	f.beginTxnIds = append(f.beginTxnIds, txnId)
	resp := festruct.NewTBeginTxnResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.TxnId = &txnId
	return resp, nil
}

func (f *fakePipelineRollbackFeRpc) CommitTransaction(_ *base.Spec, txnId int64, _ []*ttypes.TTabletCommitInfo,
	_ bool, _ ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committedTxnIds = append(f.committedTxnIds, txnId)
	resp := festruct.NewTCommitTxnResult_()
	if f.commitStatus != nil {
		resp.Status = f.commitStatus
	} else {
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	}
	return resp, nil
}

func (f *fakePipelineRollbackFeRpc) RollbackTransaction(_ *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	f.mu.Lock()
	f.rolledBackTxnIds = append(f.rolledBackTxnIds, txnId)
	cb := f.onRollback
	var injectedErr error
	if errs := f.rollbackErrs[txnId]; len(errs) > 0 {
		injectedErr = errs[0]
		f.rollbackErrs[txnId] = errs[1:]
	}
	nilResp := f.rollbackNilResp[txnId]
	status := f.rollbackStatus[txnId]
	f.mu.Unlock()

	if cb != nil {
		cb(txnId)
	}
	if injectedErr != nil {
		return nil, injectedErr
	}
	if nilResp {
		return nil, nil
	}
	resp := festruct.NewTRollbackTxnResult_()
	if status != nil {
		resp.Status = status
	} else {
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	}
	return resp, nil
}

func (f *fakePipelineRollbackFeRpc) LockBinlog(_ *base.Spec, _ string, _ int64, _ int64) (*festruct.TLockBinlogResult_, error) {
	resp := festruct.NewTLockBinlogResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return resp, nil
}

func (f *fakePipelineRollbackFeRpc) snapshotRolledBack() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.rolledBackTxnIds))
	copy(out, f.rolledBackTxnIds)
	return out
}

func (f *fakePipelineRollbackFeRpc) snapshotCommitted() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.committedTxnIds))
	copy(out, f.committedTxnIds)
	return out
}

func (f *fakePipelineRollbackFeRpc) snapshotGetBinlogSeqs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.getBinlogSeqs))
	copy(out, f.getBinlogSeqs)
	return out
}

type fakePipelineRollbackBeRpc struct {
	ingestFn func(ctx context.Context, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error)
}

func (b *fakePipelineRollbackBeRpc) IngestBinlog(ctx context.Context, req *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	if b.ingestFn != nil {
		return b.ingestFn(ctx, req)
	}
	resp := bestruct.NewTIngestBinlogResult_()
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	return resp, nil
}

type fakePipelineRollbackRpcFactory struct {
	fe    rpc.IFeRpc
	feErr error
	feNil bool
	be    rpc.IBeRpc
}

func (f *fakePipelineRollbackRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) {
	if f.feErr != nil {
		return nil, f.feErr
	}
	if f.feNil {
		return nil, nil
	}
	return f.fe, nil
}

func (f *fakePipelineRollbackRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	return f.be, nil
}

type fakePipelineRollbackSpecer struct {
	base.Specer
	mu             sync.Mutex
	snapshotCalls  int
	existingBackup string
}

func (s *fakePipelineRollbackSpecer) GetValidBackupJob(string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.existingBackup, nil
}

func (s *fakePipelineRollbackSpecer) CreateSnapshot(string, []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshotCalls++
	return nil
}

type fakePipelineRollbackSpecFactory struct {
	src  *fakePipelineRollbackSpecer
	dest *fakePipelineRollbackSpecer
}

func (f *fakePipelineRollbackSpecFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakePipelineRollbackThriftMetaFactory struct {
	mu           sync.Mutex
	destCalls    int
	destCallErrs []error
	// If destCallErrs is exhausted, return a valid ThriftMeta for prepare.
	onDestCall func(call int) error
}

func buildValidThriftMeta(spec *base.Spec, tableId, partId int64) *ThriftMeta {
	meta := NewMeta(spec)
	meta.Backends[1] = &base.Backend{
		Id:       1,
		Host:     spec.Host + "-be",
		BePort:   9060,
		HttpPort: 8040,
		BrpcPort: 8060,
	}
	tableMeta := &TableMeta{
		DatabaseMeta:      &meta.DatabaseMeta,
		Id:                tableId,
		Name:              "tbl",
		BaseIndexId:       pipelineRollbackIndexId,
		PartitionIdMap:    make(map[int64]*PartitionMeta),
		PartitionRangeMap: make(map[string]*PartitionMeta),
	}
	meta.Tables[tableId] = tableMeta
	meta.TableName2IdMap["tbl"] = tableId

	partMeta := &PartitionMeta{
		TableMeta:      tableMeta,
		Id:             partId,
		Name:           "p1",
		Range:          "[types: [0]; keys: [100])",
		VisibleVersion: 100,
		IndexIdMap:     make(map[int64]*IndexMeta),
		IndexNameMap:   make(map[string]*IndexMeta),
	}
	tableMeta.PartitionIdMap[partId] = partMeta
	tableMeta.PartitionRangeMap[partMeta.Range] = partMeta

	indexMeta := &IndexMeta{
		PartitionMeta: partMeta,
		Id:            pipelineRollbackIndexId,
		Name:          "tbl",
		IsBaseIndex:   true,
		TabletMetas:   btree.NewMap[int64, *TabletMeta](degree),
		ReplicaMetas:  btree.NewMap[int64, *ReplicaMeta](degree),
	}
	partMeta.IndexIdMap[pipelineRollbackIndexId] = indexMeta
	partMeta.IndexNameMap["tbl"] = indexMeta

	return &ThriftMeta{
		meta:              meta,
		droppedTables:     make(map[int64]struct{}),
		droppedPartitions: make(map[int64]struct{}),
		droppedIndexes:    make(map[int64]struct{}),
	}
}

// holdFirstTxnInFlight blocks the first launched pipeline txn on its TxnLink so a second
// upsert binlog is deterministically launched while the first txn is still in RunningTxnList,
// without triggering handleReplica's gls.GoID under Go 1.20 -race checkptr.
func holdFirstTxnInFlight(t *testing.T, j *Job) {
	t.Helper()
	j.initializePipelineContext()
	link := j.pipelineCtx.NextTxnLink
	<-link // Drain initial token so txn 1 stays in-flight until test cleanup.
	t.Cleanup(func() {
		select {
		case link <- struct{}{}:
		default:
		}
	})
}

func (f *fakePipelineRollbackThriftMetaFactory) NewThriftMeta(spec *base.Spec, _ rpc.IRpcFactory, _ []int64) (*ThriftMeta, error) {
	if spec.Host == "src" {
		return buildValidThriftMeta(spec, pipelineRollbackSrcTableId, pipelineRollbackSrcPartId), nil
	}
	f.mu.Lock()
	f.destCalls++
	call := f.destCalls
	var err error
	if len(f.destCallErrs) > 0 {
		err = f.destCallErrs[0]
		f.destCallErrs = f.destCallErrs[1:]
	}
	cb := f.onDestCall
	f.mu.Unlock()

	if cb != nil {
		if cbErr := cb(call); cbErr != nil {
			return nil, cbErr
		}
	}
	if err != nil {
		return nil, err
	}
	return buildValidThriftMeta(spec, pipelineRollbackDestTableId, pipelineRollbackDestPartId), nil
}

func (f *fakePipelineRollbackThriftMetaFactory) getDestCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.destCalls
}

type pipelineRollbackFixture struct {
	t          *testing.T
	db         storage.DB
	fe         *fakePipelineRollbackFeRpc
	be         *fakePipelineRollbackBeRpc
	rpcFactory *fakePipelineRollbackRpcFactory
	thriftMeta *fakePipelineRollbackThriftMetaFactory
	srcSpecer  *fakePipelineRollbackSpecer
	destSpecer *fakePipelineRollbackSpecer
	factory    *Factory
	destHost   string
	destPort   string
}

func newPipelineRollbackFixture(t *testing.T) *pipelineRollbackFixture {
	t.Helper()
	withPipelineCommit(t, true)
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	if err != nil {
		t.Fatalf("NewSQLiteDB: %v", err)
	}

	fe := &fakePipelineRollbackFeRpc{
		nextTxnId:       501,
		rollbackStatus:  make(map[int64]*tstatus.TStatus),
		rollbackErrs:    make(map[int64][]error),
		rollbackNilResp: make(map[int64]bool),
	}
	be := &fakePipelineRollbackBeRpc{}
	rpcFactory := &fakePipelineRollbackRpcFactory{fe: fe, be: be}
	thriftMeta := &fakePipelineRollbackThriftMetaFactory{}
	srcSpecer := &fakePipelineRollbackSpecer{}
	destSpecer := &fakePipelineRollbackSpecer{}

	factory := NewFactory(
		rpcFactory,
		&fakeResyncMetaFactory{
			src:  &fakeResyncMeta{env: &resyncEnv{}, side: "src", tableNames: map[int64]string{pipelineRollbackSrcTableId: "tbl"}},
			dest: &fakeResyncMeta{env: &resyncEnv{}, side: "dest", tableNames: map[int64]string{pipelineRollbackDestTableId: "tbl"}},
		},
		&fakePipelineRollbackSpecFactory{src: srcSpecer, dest: destSpecer},
		thriftMeta,
	)

	return &pipelineRollbackFixture{
		t:          t,
		db:         db,
		fe:         fe,
		be:         be,
		rpcFactory: rpcFactory,
		thriftMeta: thriftMeta,
		srcSpecer:  srcSpecer,
		destSpecer: destSpecer,
		factory:    factory,
		destHost:   "dest",
		destPort:   "9030",
	}
}

func (f *pipelineRollbackFixture) useFakeMysql() *fakeMysql {
	f.t.Helper()
	m := newFakeMysql(f.t, nil)
	f.destHost, f.destPort = m.hostPort()
	return m
}

func (f *pipelineRollbackFixture) newJob() *Job {
	f.t.Helper()
	src := base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db", DbId: 10}
	dest := base.Spec{Frontend: base.Frontend{Host: f.destHost, Port: f.destPort, ThriftPort: "9020"}, Database: "dest_db", DbId: 20}
	j := &Job{
		Name:               pipelineRollbackJobName,
		SyncType:           DBSync,
		Src:                src,
		ISrc:               f.factory.NewSpecer(&src),
		srcMeta:            f.factory.NewMeta(&src),
		Dest:               dest,
		IDest:              f.factory.NewSpecer(&dest),
		destMeta:           f.factory.NewMeta(&dest),
		State:              JobRunning,
		Extra:              JobExtra{InterruptCh: make(chan any, 1)},
		factory:            f.factory,
		db:                 f.db,
		stop:               make(chan struct{}),
		concurrencyManager: rpc.NewConcurrencyManager(),
		ctx:                context.Background(),
	}
	p := NewJobProgress(j.Name, DBSync, f.db)
	p.isDeleted = &j.isDeleted
	p.SyncState = DBIncrementalSync
	p.SubSyncState = Done
	p.CommitSeq = 100
	p.PrevCommitSeq = 100
	p.PrevTxnId = -1
	p.TableMapping = map[int64]int64{pipelineRollbackSrcTableId: pipelineRollbackDestTableId}
	p.Persist()
	j.progress = p
	return j
}

func (f *pipelineRollbackFixture) recoverJob() *Job {
	f.t.Helper()
	src := base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db", DbId: 10}
	dest := base.Spec{Frontend: base.Frontend{Host: f.destHost, Port: f.destPort, ThriftPort: "9020"}, Database: "dest_db", DbId: 20}
	j := &Job{
		Name:               pipelineRollbackJobName,
		SyncType:           DBSync,
		Src:                src,
		ISrc:               f.factory.NewSpecer(&src),
		srcMeta:            f.factory.NewMeta(&src),
		Dest:               dest,
		IDest:              f.factory.NewSpecer(&dest),
		destMeta:           f.factory.NewMeta(&dest),
		State:              JobRunning,
		Extra:              JobExtra{InterruptCh: make(chan any, 1)},
		factory:            f.factory,
		db:                 f.db,
		stop:               make(chan struct{}),
		concurrencyManager: rpc.NewConcurrencyManager(),
		ctx:                context.Background(),
	}
	if err := j.recoverJobProgress(); err != nil {
		f.t.Fatalf("recoverJobProgress: %v", err)
	}
	return j
}

func (f *pipelineRollbackFixture) storedProgress() *JobProgress {
	f.t.Helper()
	p, err := NewJobProgressFromJson(pipelineRollbackJobName, f.db)
	if err != nil {
		f.t.Fatalf("NewJobProgressFromJson: %v", err)
	}
	return p
}

func makeUpsertBinlog(t *testing.T, commitSeq int64, version int64) *festruct.TBinlog {
	t.Helper()
	up := &record.Upsert{
		CommitSeq: commitSeq,
		TxnID:     commitSeq * 10,
		TimeStamp: 1700000000 + commitSeq,
		Label:     "lbl_" + string(rune('a'+(commitSeq%26))),
		DbID:      10,
		TableRecords: map[int64]*record.TableRecord{
			pipelineRollbackSrcTableId: {
				Id: pipelineRollbackSrcTableId,
				PartitionRecords: []record.PartitionRecord{
					{
						Id:      pipelineRollbackSrcPartId,
						Range:   "[types: [0]; keys: [100])",
						Version: version,
					},
				},
				IndexIds: []int64{pipelineRollbackIndexId},
			},
		},
	}
	raw, err := json.Marshal(up)
	if err != nil {
		t.Fatalf("marshal upsert: %v", err)
	}
	data := string(raw)
	bt := festruct.TBinlogType_UPSERT
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &bt,
		Data:      &data,
	}
}

// TestPipelinePrepareMetaErrorRollsBackSingleInflightTxnBeforeFullSync verifies the primary
// Issue #74 scenario: BeginTransaction succeeds and persists txn 501 into RunningTxnList, then
// prepareIngestJobWithRetry fails twice with xerror.Meta. handleError switches to full sync,
// rolling back txn 501 before overwriting InMemoryData/PersistData.
func TestPipelinePrepareMetaErrorRollsBackSingleInflightTxnBeforeFullSync(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	j := f.newJob()

	f.fe.binlogBatches = [][]*festruct.TBinlog{
		{makeUpsertBinlog(t, 101, 2)},
	}
	f.thriftMeta.destCallErrs = []error{
		xerror.Errorf(xerror.Meta, "fake: dest table meta missing attempt 1"),
		xerror.Errorf(xerror.Meta, "fake: dest table meta missing attempt 2"),
	}

	err := j.sync()
	if !xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("sync err = %v, want xerror.Meta", err)
	}
	if f.thriftMeta.getDestCalls() != 2 {
		t.Fatalf("prepare dest meta calls = %d, want 2 (initial + 1 retry)", f.thriftMeta.getDestCalls())
	}
	if j.pipelineCtx != nil {
		t.Fatalf("pipelineCtx should be nil after launchTxn failure")
	}

	if panicErr := j.handleError(j.Name, err); panicErr != nil {
		t.Fatalf("handleError: %v", panicErr)
	}

	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501}) {
		t.Fatalf("rolled back txns = %v, want [501]", got)
	}
	if got := f.fe.snapshotCommitted(); len(got) != 0 {
		t.Fatalf("unexpected committed txns = %v", got)
	}

	stored := f.storedProgress()
	for name, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
		if p.SyncState != DBFullSync || p.SubSyncState != BeginCreateSnapshot {
			t.Fatalf("%s state = (%s, %s), want (DBFullSync, BeginCreateSnapshot)", name, p.SyncState, p.SubSyncState)
		}
		if p.PersistData != "" {
			t.Fatalf("%s PersistData = %q, want empty", name, p.PersistData)
		}
		if len(p.PendingRollbackTxns) != 0 {
			t.Fatalf("%s PendingRollbackTxns = %v, want empty", name, p.PendingRollbackTxns)
		}
	}
	if j.progress.InMemoryData != nil {
		t.Fatalf("InMemoryData = %v, want nil", j.progress.InMemoryData)
	}
}

// TestPipelinePrepareMetaErrorRollsBackMultipleInflightTxnsBeforeFullSync exercises concurrent
// pipeline execution under -race: txn 501 is in-flight in a background goroutine while txn 502
// completes BeginTransaction and fails prepare twice with xerror.Meta. Switching to full sync
// cancels pipelineCtx and rolls back both 501 and 502 without data races.
func TestPipelinePrepareMetaErrorRollsBackMultipleInflightTxnsBeforeFullSync(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	j := f.newJob()
	holdFirstTxnInFlight(t, j)
	pipelineCtx := j.pipelineCtx.Context

	f.fe.binlogBatches = [][]*festruct.TBinlog{
		{
			makeUpsertBinlog(t, 101, 2),
			makeUpsertBinlog(t, 102, 3),
		},
	}
	// Call 1 succeeds for txn 501; calls 2 and 3 fail with xerror.Meta for txn 502.
	f.thriftMeta.onDestCall = func(call int) error {
		if call == 1 {
			return nil
		}
		return xerror.Errorf(xerror.Meta, "fake: partition range missing on attempt %d", call)
	}

	err := j.sync()
	if !xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("sync err = %v, want xerror.Meta", err)
	}
	if f.thriftMeta.getDestCalls() != 3 {
		t.Fatalf("prepare dest meta calls = %d, want 3", f.thriftMeta.getDestCalls())
	}

	if panicErr := j.handleError(j.Name, err); panicErr != nil {
		t.Fatalf("handleError: %v", panicErr)
	}

	select {
	case <-pipelineCtx.Done():
	case <-time.After(3 * time.Second):
		t.Fatalf("expected pipeline context to be canceled")
	}

	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501, 502}) {
		t.Fatalf("rolled back txns = %v, want [501 502]", got)
	}
	if got := f.fe.snapshotCommitted(); len(got) != 0 {
		t.Fatalf("unexpected committed txns = %v", got)
	}

	stored := f.storedProgress()
	if stored.SyncState != DBFullSync || stored.SubSyncState != BeginCreateSnapshot || len(stored.PendingRollbackTxns) != 0 {
		t.Fatalf("unexpected stored progress: state=(%s,%s) pending=%v",
			stored.SyncState, stored.SubSyncState, stored.PendingRollbackTxns)
	}
}

// TestPipelinePrepareMetaErrorAlreadyCommittedAndAbortedTxns verifies that already-committed,
// already-aborted, and not-found destination transactions are treated as terminal during full
// sync switch without re-committing or polluting PrevTxnId/PendingRollbackTxns.
func TestPipelinePrepareMetaErrorAlreadyCommittedAndAbortedTxns(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	j := f.newJob()

	j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
		RunningTxnList: []*TxnContext{
			{CommitSeq: 101, TxnId: 501},
			{CommitSeq: 102, TxnId: 502},
			{CommitSeq: 103, TxnId: 503},
			{CommitSeq: 104, TxnId: 504},
		},
	})
	j.progress.PersistInMemoryData()

	f.fe.rollbackStatus[501] = &tstatus.TStatus{
		StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
		ErrorMsgs:  []string{"transaction [501] is already COMMITTED"},
	}
	f.fe.rollbackStatus[502] = &tstatus.TStatus{
		StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
		ErrorMsgs:  []string{"transaction [502] is already aborted"},
	}
	f.fe.rollbackStatus[503] = &tstatus.TStatus{
		StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
		ErrorMsgs:  []string{"transaction [503] not found"},
	}

	metaErr := xerror.Errorf(xerror.Meta, "fake: meta mismatch")
	if panicErr := j.handleError(j.Name, metaErr); panicErr != nil {
		t.Fatalf("handleError: %v", panicErr)
	}

	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501, 502, 503, 504}) {
		t.Fatalf("rolled back txns = %v, want [501 502 503 504]", got)
	}
	if got := f.fe.snapshotCommitted(); len(got) != 0 {
		t.Fatalf("committed txns = %v, want none", got)
	}

	stored := f.storedProgress()
	if stored.SyncState != DBFullSync || stored.SubSyncState != BeginCreateSnapshot {
		t.Fatalf("stored state = (%s, %s), want (DBFullSync, BeginCreateSnapshot)", stored.SyncState, stored.SubSyncState)
	}
	if len(stored.PendingRollbackTxns) != 0 {
		t.Fatalf("PendingRollbackTxns = %v, want empty", stored.PendingRollbackTxns)
	}
	if stored.PrevTxnId != -1 {
		t.Fatalf("PrevTxnId = %d, want -1 (must not carry pre-snapshot committed txn)", stored.PrevTxnId)
	}
}

// TestPipelinePrepareMetaErrorRollbackReplyLostPersistsAndRetriesAfterRestart verifies that when
// a rollback RPC fails (e.g. lost reply) while switching to full sync, full sync transition is
// not blocked, the unconfirmed txn id is persisted in PendingRollbackTxns, and a restarted job
// retries and clears it on the next sync tick.
func TestPipelinePrepareMetaErrorRollbackReplyLostPersistsAndRetriesAfterRestart(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	j := f.newJob()
	holdFirstTxnInFlight(t, j)

	f.fe.binlogBatches = [][]*festruct.TBinlog{
		{
			makeUpsertBinlog(t, 101, 2),
			makeUpsertBinlog(t, 102, 3),
		},
	}
	f.thriftMeta.onDestCall = func(call int) error {
		if call == 1 {
			return nil
		}
		return xerror.Errorf(xerror.Meta, "fake: meta error on call %d", call)
	}
	// Txn 501 loses its rollback reply on the first attempt; txn 502 rolls back cleanly.
	f.fe.rollbackErrs[501] = []error{
		xerror.Errorf(xerror.Normal, "fake: connection reset while waiting rollback reply"),
	}
	// On retry after restart, FE reports txn 501 was already aborted by the first request.
	f.fe.rollbackStatus[501] = &tstatus.TStatus{
		StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
		ErrorMsgs:  []string{"transaction [501] is already aborted"},
	}

	err := j.sync()
	if !xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("sync err = %v, want xerror.Meta", err)
	}
	if panicErr := j.handleError(j.Name, err); panicErr != nil {
		t.Fatalf("handleError: %v", panicErr)
	}

	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501, 502}) {
		t.Fatalf("initial rollback attempts = %v, want [501 502]", got)
	}

	storedAfterSwitch := f.storedProgress()
	if storedAfterSwitch.SyncState != DBFullSync || storedAfterSwitch.SubSyncState != BeginCreateSnapshot {
		t.Fatalf("state after switch = (%s, %s), want (DBFullSync, BeginCreateSnapshot)",
			storedAfterSwitch.SyncState, storedAfterSwitch.SubSyncState)
	}
	if !reflect.DeepEqual(storedAfterSwitch.PendingRollbackTxns, []int64{501}) {
		t.Fatalf("PendingRollbackTxns after switch = %v, want [501]", storedAfterSwitch.PendingRollbackTxns)
	}

	// Simulate process restart from SQLite and run one sync tick.
	restarted := f.recoverJob()
	if !reflect.DeepEqual(restarted.progress.PendingRollbackTxns, []int64{501}) {
		t.Fatalf("recovered PendingRollbackTxns = %v, want [501]", restarted.progress.PendingRollbackTxns)
	}

	if err := restarted.sync(); err != nil {
		t.Fatalf("restarted sync failed: %v", err)
	}

	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501, 502, 501}) {
		t.Fatalf("rollback calls after restart = %v, want [501 502 501]", got)
	}
	storedAfterRetry := f.storedProgress()
	if len(storedAfterRetry.PendingRollbackTxns) != 0 {
		t.Fatalf("PendingRollbackTxns after retry = %v, want empty", storedAfterRetry.PendingRollbackTxns)
	}
	if len(restarted.progress.PendingRollbackTxns) != 0 {
		t.Fatalf("memory PendingRollbackTxns after retry = %v, want empty", restarted.progress.PendingRollbackTxns)
	}
}

// TestPipelinePrepareNormalErrorRetainsStateForNextTickRollback verifies the counter-example:
// a non-Meta error during prepare must NOT switch to full sync; it keeps the pipeline state
// and rolls back inflight txns on the next tick via RollbackPipeline (applying any txn found
// already committed without duplicate writes).
func TestPipelinePrepareNormalErrorRetainsStateForNextTickRollback(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	f.useFakeMysql()
	j := f.newJob()
	holdFirstTxnInFlight(t, j)

	f.fe.binlogBatches = [][]*festruct.TBinlog{
		{
			makeUpsertBinlog(t, 101, 2),
			makeUpsertBinlog(t, 102, 3),
		},
	}
	f.thriftMeta.onDestCall = func(call int) error {
		if call == 1 {
			return nil
		}
		return xerror.Errorf(xerror.Normal, "fake: transient rpc error")
	}
	// Txn 501 is found already committed during RollbackPipeline; 502 is rolled back normally.
	f.fe.rollbackStatus[501] = &tstatus.TStatus{
		StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
		ErrorMsgs:  []string{"transaction [501] is already COMMITTED"},
	}

	err := j.sync()
	if err == nil || xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("sync err = %v, want non-Meta error", err)
	}
	// Non-Meta error is not retried inside prepareIngestJobWithRetry.
	if f.thriftMeta.getDestCalls() != 2 {
		t.Fatalf("prepare dest meta calls = %d, want 2", f.thriftMeta.getDestCalls())
	}

	if panicErr := j.handleError(j.Name, err); panicErr != nil {
		t.Fatalf("handleError: %v", panicErr)
	}

	// Must remain in incremental pipeline state, not switched to full sync, and not rolled back yet.
	if got := f.fe.snapshotRolledBack(); len(got) != 0 {
		t.Fatalf("unexpected rollback during normal error handleError: %v", got)
	}
	stored := f.storedProgress()
	if stored.SyncState != DBIncrementalSync || stored.SubSyncState != LaunchTransaction {
		t.Fatalf("state after normal error = (%s, %s), want (DBIncrementalSync, LaunchTransaction)",
			stored.SyncState, stored.SubSyncState)
	}

	// Next tick enters RollbackPipeline, applies already-committed 501, rolls back 502, and ends in Done/CommitPipeline.
	if err := j.sync(); err != nil {
		t.Fatalf("next tick sync failed: %v", err)
	}
	if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{501, 502}) {
		t.Fatalf("next tick rolled back txns = %v, want [501 502]", got)
	}
	if got := f.fe.snapshotCommitted(); len(got) != 0 {
		t.Fatalf("already-committed txn must not be re-committed: %v", got)
	}
	if j.progress.PrevCommitSeq != 101 {
		t.Fatalf("PrevCommitSeq = %d, want 101 (applied committed txn 501)", j.progress.PrevCommitSeq)
	}
	if seqs := f.fe.snapshotGetBinlogSeqs(); !reflect.DeepEqual(seqs, []int64{100, 101}) {
		t.Fatalf("GetBinlog commitSeqs = %v, want [100 101] (must not re-fetch committed seq 101)", seqs)
	}
}

// TestPipelinePrepareMetaErrorFirstRetrySucceeds verifies the counter-example where the first
// prepare attempt hits xerror.Meta and the immediate retry succeeds: no rollback or full sync
// should be triggered, and the txn commits cleanly.
func TestPipelinePrepareMetaErrorFirstRetrySucceeds(t *testing.T) {
	f := newPipelineRollbackFixture(t)
	f.useFakeMysql()
	j := f.newJob()

	f.fe.binlogBatches = [][]*festruct.TBinlog{
		{makeUpsertBinlog(t, 101, 2)},
	}
	f.thriftMeta.destCallErrs = []error{
		xerror.Errorf(xerror.Meta, "fake: transient stale meta on first attempt"),
	}

	if err := j.sync(); err != nil {
		t.Fatalf("sync failed: %v", err)
	}
	if f.thriftMeta.getDestCalls() != 2 {
		t.Fatalf("prepare dest meta calls = %d, want 2", f.thriftMeta.getDestCalls())
	}
	if got := f.fe.snapshotRolledBack(); len(got) != 0 {
		t.Fatalf("unexpected rollback on retry success: %v", got)
	}
	if got := f.fe.snapshotCommitted(); !reflect.DeepEqual(got, []int64{501}) {
		t.Fatalf("committed txns = %v, want [501]", got)
	}
	stored := f.storedProgress()
	if stored.SyncState != DBIncrementalSync || stored.PrevCommitSeq != 101 {
		t.Fatalf("stored progress = (%s, prevCommitSeq=%d), want (DBIncrementalSync, 101)",
			stored.SyncState, stored.PrevCommitSeq)
	}
}

// TestNewSnapshotCleanupDefensiveSafety verifies edge cases:
// 1) InMemoryData == nil after restart (persisted RunningTxnList in PersistData),
// 2) active pipelineCtx (with nil and non-nil Cancel),
// 3) deleted job does not send RPC or panic,
// 4) nil factory / nil RPC / RPC error does not panic and records PendingRollbackTxns,
// 5) NewPartialSnapshot also cleans up inflight pipeline txns and pipelineCtx.
func TestNewSnapshotCleanupDefensiveSafety(t *testing.T) {
	t.Run("persisted running txns when InMemoryData is nil", func(t *testing.T) {
		f := newPipelineRollbackFixture(t)
		j := f.newJob()
		j.progress.NextSubCheckpoint(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 601}, {CommitSeq: 102, TxnId: 602}},
		})

		restarted := f.recoverJob()
		if restarted.progress.InMemoryData != nil {
			t.Fatalf("expected nil InMemoryData after recover")
		}
		if err := restarted.NewSnapshot(restarted.progress.CommitSeq, "switch after restart"); err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{601, 602}) {
			t.Fatalf("rolled back txns = %v, want [601 602]", got)
		}
	})

	t.Run("clears active pipelineCtx with and without Cancel", func(t *testing.T) {
		f := newPipelineRollbackFixture(t)
		j := f.newJob()
		canceled := false
		j.pipelineCtx = &JobPipelineContext{
			Cancel: func() { canceled = true },
		}
		if err := j.NewSnapshot(100, "clear ctx"); err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		if !canceled || j.pipelineCtx != nil {
			t.Fatalf("canceled=%v pipelineCtx=%v, want true and nil", canceled, j.pipelineCtx)
		}

		// Also safe when Cancel is nil.
		j.pipelineCtx = &JobPipelineContext{NextCommitSeq: 100}
		if err := j.NewSnapshot(100, "clear ctx nil cancel"); err != nil {
			t.Fatalf("NewSnapshot nil cancel: %v", err)
		}
		if j.pipelineCtx != nil {
			t.Fatalf("pipelineCtx should be nil")
		}
	})

	t.Run("deleted job skips rollback RPC", func(t *testing.T) {
		f := newPipelineRollbackFixture(t)
		j := f.newJob()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 701}},
		})
		j.isDeleted.Store(true)

		if err := j.NewSnapshot(100, "deleted"); err != nil {
			t.Fatalf("NewSnapshot: %v", err)
		}
		if got := f.fe.snapshotRolledBack(); len(got) != 0 {
			t.Fatalf("deleted job must not issue rollback RPC, got %v", got)
		}
	})

	t.Run("nil factory and nil rpc do not panic and retain pending rollbacks", func(t *testing.T) {
		f := newPipelineRollbackFixture(t)
		j := f.newJob()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 801}},
		})
		j.factory = nil

		if err := j.NewSnapshot(100, "nil factory"); err != nil {
			t.Fatalf("NewSnapshot nil factory: %v", err)
		}
		if !reflect.DeepEqual(f.storedProgress().PendingRollbackTxns, []int64{801}) {
			t.Fatalf("PendingRollbackTxns = %v, want [801]", f.storedProgress().PendingRollbackTxns)
		}

		// Nil FeRpc returned by factory also does not panic and retains pending rollback.
		j2 := f.newJob()
		j2.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 102, TxnId: 802}},
		})
		f.rpcFactory.feNil = true
		if err := j2.NewSnapshot(100, "nil rpc"); err != nil {
			t.Fatalf("NewSnapshot nil rpc: %v", err)
		}
		if !reflect.DeepEqual(f.storedProgress().PendingRollbackTxns, []int64{802}) {
			t.Fatalf("PendingRollbackTxns = %v, want [802]", f.storedProgress().PendingRollbackTxns)
		}
		f.rpcFactory.feNil = false
	})

	t.Run("NewPartialSnapshot rolls back inflight pipeline txns and clears pipelineCtx", func(t *testing.T) {
		f := newPipelineRollbackFixture(t)
		j := f.newJob()
		canceled := false
		j.pipelineCtx = &JobPipelineContext{Cancel: func() { canceled = true }}
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 901}},
		})
		j.progress.PersistInMemoryData()

		if err := j.NewPartialSnapshot(pipelineRollbackSrcTableId, "tbl", []string{"p1"}, false, false); err != nil {
			t.Fatalf("NewPartialSnapshot: %v", err)
		}
		if !canceled || j.pipelineCtx != nil {
			t.Fatalf("canceled=%v pipelineCtx=%v, want true and nil", canceled, j.pipelineCtx)
		}
		if got := f.fe.snapshotRolledBack(); !reflect.DeepEqual(got, []int64{901}) {
			t.Fatalf("rolled back txns = %v, want [901]", got)
		}
		stored := f.storedProgress()
		if stored.SyncState != DBPartialSync || stored.SubSyncState != BeginCreateSnapshot {
			t.Fatalf("stored state = (%s, %s), want (DBPartialSync, BeginCreateSnapshot)", stored.SyncState, stored.SubSyncState)
		}
	})
}
