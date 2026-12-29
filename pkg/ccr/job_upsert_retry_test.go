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
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

const (
	upsertRetryJobName     = "test_upsert_retry_job"
	upsertRetrySrcDbId     = int64(100)
	upsertRetryDestDbId    = int64(200)
	upsertRetrySrcTableId  = int64(1001)
	upsertRetryDestTableId = int64(2001)
	upsertRetrySrcPartId   = int64(3001)
	upsertRetryDestPartId  = int64(4001)
	upsertRetrySrcIndexId  = int64(5001)
	upsertRetryDestIndexId = int64(6001)
	upsertRetrySrcTablet   = int64(7001)
	upsertRetryDestTablet  = int64(8001)
	upsertRetrySrcBackend  = int64(11)
	upsertRetryDestBackend = int64(22)
	upsertRetryTableName   = "t_upsert_retry"
)

type upsertRetryMeta struct {
	Metaer

	mu                sync.Mutex
	tableNames        map[int64]string
	tableIds          map[string]int64
	getTableErrQueue  []error
	getTableNameCalls int
}

func (m *upsertRetryMeta) GetTable(tableId int64) (*TableMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.getTableErrQueue) > 0 {
		err := m.getTableErrQueue[0]
		m.getTableErrQueue = m.getTableErrQueue[1:]
		if err != nil {
			return nil, err
		}
	}
	name, ok := m.tableNames[tableId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "table %d not found", tableId)
	}
	return &TableMeta{Id: tableId, Name: name, Type: record.TableTypeOlap}, nil
}

func (m *upsertRetryMeta) GetTableNameById(tableId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getTableNameCalls++
	name, ok := m.tableNames[tableId]
	if !ok {
		return "", xerror.Errorf(xerror.Meta, "table %d not found", tableId)
	}
	return name, nil
}

func (m *upsertRetryMeta) GetTableId(tableName string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.tableIds[tableName]
	if !ok {
		return 0, xerror.Errorf(xerror.Meta, "table %s not found", tableName)
	}
	return id, nil
}

func (m *upsertRetryMeta) GetPartitionName(tableId, partitionId int64) (string, error) {
	return "p0", nil
}

type upsertRetryMetaFactory struct {
	src, dest *upsertRetryMeta
}

func (f *upsertRetryMetaFactory) NewMeta(spec *base.Spec) Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type upsertRetryBeRpc struct {
	rpc.IBeRpc

	mu            sync.Mutex
	ingestedTxns  []int64
	ingestedPairs []string
}

func (b *upsertRetryBeRpc) IngestBinlog(_ context.Context, req *bestruct.TIngestBinlogRequest,
	_ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ingestedTxns = append(b.ingestedTxns, req.GetTxnId())
	b.ingestedPairs = append(b.ingestedPairs, fmt.Sprintf("txn=%d:ver=%d", req.GetTxnId(), req.GetBinlogVersion()))
	return &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

type upsertRetryFeRpc struct {
	rpc.IFeRpc

	mu sync.Mutex

	// Source binlog stream: each entry has commitSeq and simulated SUM delta.
	binlogs     []*festruct.TBinlog
	deltaBySeq  map[int64]int64
	getBinlogSq []int64
	lockSeqs    []int64

	// Dest transaction simulation.
	nextTxnId           int64
	begunTxns           []int64
	begunLabels         []string
	txnToSeq            map[int64]int64
	committedTxns       []int64
	committedSeqs       []int64
	rolledBackTxns      []int64
	committedSum        int64
	getTableMetaFailCnt int // number of dest GetTableMeta calls that fail with Meta error

	// Optional hooks for fault injection.
	commitErrQueue   []error
	commitResQueue   []*festruct.TCommitTxnResult_
	rollbackStatuses map[int64]*tstatus.TStatus
	onAfterCommit    func(txnId, commitSeq int64)
}

func (f *upsertRetryFeRpc) GetBinlog(_ *base.Spec, commitSeq int64, _ int64) (*festruct.TGetBinlogResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getBinlogSq = append(f.getBinlogSq, commitSeq)

	var matched []*festruct.TBinlog
	for _, b := range f.binlogs {
		if b.GetCommitSeq() > commitSeq {
			matched = append(matched, b)
		}
	}
	resp := festruct.NewTGetBinlogResult_()
	if len(matched) == 0 {
		resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ}
		return resp, nil
	}
	resp.Status = &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	resp.Binlogs = matched
	return resp, nil
}

func (f *upsertRetryFeRpc) LockBinlog(_ *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lockSeqs = append(f.lockSeqs, commitSeq)
	return &festruct.TLockBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (f *upsertRetryFeRpc) BeginTransaction(_ *base.Spec, label string, _ []int64) (*festruct.TBeginTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextTxnId++
	txnId := f.nextTxnId
	f.begunTxns = append(f.begunTxns, txnId)
	f.begunLabels = append(f.begunLabels, label)

	// Extract commitSeq from label suffix ":<seq>" for SUM accounting.
	var seq int64
	if _, err := fmt.Sscanf(label[lastColon(label)+1:], "%d", &seq); err == nil {
		f.txnToSeq[txnId] = seq
	}

	return &festruct.TBeginTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		TxnId:  utils.ThriftValueWrapper(txnId),
		DbId:   utils.ThriftValueWrapper(upsertRetryDestDbId),
	}, nil
}

func lastColon(s string) int {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == ':' {
			return i
		}
	}
	return -1
}

func (f *upsertRetryFeRpc) CommitTransaction(_ *base.Spec, txnId int64, _ []*ttypes.TTabletCommitInfo,
	_ bool, _ ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	f.mu.Lock()
	if len(f.commitErrQueue) > 0 {
		err := f.commitErrQueue[0]
		f.commitErrQueue = f.commitErrQueue[1:]
		f.mu.Unlock()
		if err != nil {
			return nil, err
		}
		f.mu.Lock()
	}

	var customRes *festruct.TCommitTxnResult_
	if len(f.commitResQueue) > 0 {
		customRes = f.commitResQueue[0]
		f.commitResQueue = f.commitResQueue[1:]
	}

	seq := f.txnToSeq[txnId]
	f.committedTxns = append(f.committedTxns, txnId)
	f.committedSeqs = append(f.committedSeqs, seq)
	f.committedSum += f.deltaBySeq[seq]
	hook := f.onAfterCommit
	f.mu.Unlock()

	if hook != nil {
		hook(txnId, seq)
	}
	if customRes != nil {
		return customRes, nil
	}
	return &festruct.TCommitTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (f *upsertRetryFeRpc) RollbackTransaction(_ *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rolledBackTxns = append(f.rolledBackTxns, txnId)
	status := &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}
	if s, ok := f.rollbackStatuses[txnId]; ok {
		status = s
	}
	return &festruct.TRollbackTxnResult_{Status: status}, nil
}

func (f *upsertRetryFeRpc) GetBackends(spec *base.Spec) (*festruct.TGetBackendMetaResult_, error) {
	backendId := upsertRetrySrcBackend
	host := "127.0.0.1"
	if spec.Host != "src" {
		backendId = upsertRetryDestBackend
		host = "127.0.0.2"
	}
	brpcPort := ttypes.TPort(8060)
	return &festruct.TGetBackendMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Backends: []*ttypes.TBackend{
			{
				Id:       utils.ThriftValueWrapper(backendId),
				Host:     host,
				BePort:   ttypes.TPort(9060),
				HttpPort: ttypes.TPort(8040),
				BrpcPort: &brpcPort,
			},
		},
	}, nil
}

func (f *upsertRetryFeRpc) GetTableMeta(spec *base.Spec, _ []int64) (*festruct.TGetMetaResult_, error) {
	f.mu.Lock()
	isDest := spec.Host != "src"
	if isDest && f.getTableMetaFailCnt > 0 {
		f.getTableMetaFailCnt--
		f.mu.Unlock()
		// Non-OK status causes NewThriftMeta to return xerror.Meta.
		return &festruct.TGetMetaResult_{
			Status: &tstatus.TStatus{
				StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
				ErrorMsgs:  []string{"simulated stale table meta"},
			},
		}, nil
	}
	f.mu.Unlock()

	dbId := upsertRetrySrcDbId
	tableId := upsertRetrySrcTableId
	partId := upsertRetrySrcPartId
	indexId := upsertRetrySrcIndexId
	tabletId := upsertRetrySrcTablet
	backendId := upsertRetrySrcBackend
	if isDest {
		dbId = upsertRetryDestDbId
		tableId = upsertRetryDestTableId
		partId = upsertRetryDestPartId
		indexId = upsertRetryDestIndexId
		tabletId = upsertRetryDestTablet
		backendId = upsertRetryDestBackend
	}

	var replicas []*festruct.TGetMetaReplicaMeta
	if !isDest {
		// Keep src replica so version check passes; omit dest replicas so unit tests
		// running under `go test -race` do not hit modern-go/gls checkptr in handleReplica.
		replicas = []*festruct.TGetMetaReplicaMeta{
			{
				Id:        utils.ThriftValueWrapper(tabletId + 1),
				BackendId: utils.ThriftValueWrapper(backendId),
				Version:   utils.ThriftValueWrapper[int64](100),
			},
		}
	}

	return &festruct.TGetMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		DbMeta: &festruct.TGetMetaDBMeta{
			Id: utils.ThriftValueWrapper(dbId),
			Tables: []*festruct.TGetMetaTableMeta{
				{
					Id:   utils.ThriftValueWrapper(tableId),
					Name: utils.ThriftValueWrapper(upsertRetryTableName),
					Partitions: []*festruct.TGetMetaPartitionMeta{
						{
							Id:             utils.ThriftValueWrapper(partId),
							Name:           utils.ThriftValueWrapper("p0"),
							Range:          utils.ThriftValueWrapper("p0_range"),
							VisibleVersion: utils.ThriftValueWrapper[int64](100),
							Indexes: []*festruct.TGetMetaIndexMeta{
								{
									Id:   utils.ThriftValueWrapper(indexId),
									Name: utils.ThriftValueWrapper(upsertRetryTableName),
									Tablets: []*festruct.TGetMetaTabletMeta{
										{
											Id:       utils.ThriftValueWrapper(tabletId),
											Replicas: replicas,
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}, nil
}

type upsertRetryRpcFactory struct {
	fe *upsertRetryFeRpc
	be *upsertRetryBeRpc
}

func (f *upsertRetryRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return f.fe, nil }
func (f *upsertRetryRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return f.be, nil }

type upsertRetryFixture struct {
	t        *testing.T
	db       *recordingDB
	srcMeta  *upsertRetryMeta
	destMeta *upsertRetryMeta
	fe       *upsertRetryFeRpc
	be       *upsertRetryBeRpc
	factory  *Factory
}

func newUpsertRetryFixture(t *testing.T) *upsertRetryFixture {
	t.Helper()
	withPipelineCommit(t, false)
	withFlag(t, resyncNotContinuousPartitions, false)

	sqlite, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "ccr.db"))
	require.NoError(t, err)
	db := &recordingDB{DB: sqlite}

	srcMeta := &upsertRetryMeta{
		tableNames: map[int64]string{upsertRetrySrcTableId: upsertRetryTableName},
		tableIds:   map[string]int64{upsertRetryTableName: upsertRetrySrcTableId},
	}
	destMeta := &upsertRetryMeta{
		tableNames: map[int64]string{upsertRetryDestTableId: upsertRetryTableName},
		tableIds:   map[string]int64{upsertRetryTableName: upsertRetryDestTableId},
	}
	fe := &upsertRetryFeRpc{
		nextTxnId:        500,
		deltaBySeq:       make(map[int64]int64),
		txnToSeq:         make(map[int64]int64),
		rollbackStatuses: make(map[int64]*tstatus.TStatus),
	}
	be := &upsertRetryBeRpc{}
	factory := NewFactory(
		&upsertRetryRpcFactory{fe: fe, be: be},
		&upsertRetryMetaFactory{src: srcMeta, dest: destMeta},
		base.NewSpecerFactory(),
		DefaultThriftMetaFactory,
	)

	return &upsertRetryFixture{
		t:        t,
		db:       db,
		srcMeta:  srcMeta,
		destMeta: destMeta,
		fe:       fe,
		be:       be,
		factory:  factory,
	}
}

func makeUpsertBinlog(t *testing.T, commitSeq int64, version int64) *festruct.TBinlog {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"commitSeq": commitSeq,
		"txnId":     commitSeq * 10,
		"timeStamp": int64(1700000000000) + commitSeq,
		"label":     fmt.Sprintf("src_label_%d", commitSeq),
		"dbId":      upsertRetrySrcDbId,
		"tableRecords": map[string]any{
			fmt.Sprintf("%d", upsertRetrySrcTableId): map[string]any{
				"partitionRecords": []map[string]any{
					{
						"partitionId": upsertRetrySrcPartId,
						"range":       "p0_range",
						"version":     version,
					},
				},
				"indexIds": []int64{upsertRetrySrcIndexId},
			},
		},
	})
	require.NoError(t, err)

	typ := festruct.TBinlogType_UPSERT
	data := string(payload)
	return &festruct.TBinlog{
		CommitSeq: utils.ThriftValueWrapper(commitSeq),
		Type:      &typ,
		DbId:      utils.ThriftValueWrapper(upsertRetrySrcDbId),
		Data:      &data,
		TableIds:  []int64{upsertRetrySrcTableId},
	}
}

func (f *upsertRetryFixture) newJob(syncType SyncType, initCommitSeq int64, withTableCommitSeqMap bool) *Job {
	f.t.Helper()
	src := base.Spec{
		Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"},
		Database: "src_db",
		DbId:     upsertRetrySrcDbId,
	}
	dest := base.Spec{
		Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"},
		Database: "dest_db",
		DbId:     upsertRetryDestDbId,
	}
	if syncType == TableSync {
		src.Table, src.TableId = upsertRetryTableName, upsertRetrySrcTableId
		dest.Table, dest.TableId = upsertRetryTableName, upsertRetryDestTableId
	}
	j := &Job{
		Name:               upsertRetryJobName,
		Id:                 "upsert-retry-job-id",
		SyncType:           syncType,
		Src:                src,
		Dest:               dest,
		State:              JobRunning,
		Extra:              JobExtra{InterruptCh: make(chan any, 1)},
		factory:            f.factory,
		db:                 f.db,
		stop:               make(chan struct{}),
		concurrencyManager: rpc.NewConcurrencyManager(),
	}
	j.ISrc = f.factory.NewSpecer(&j.Src)
	j.IDest = f.factory.NewSpecer(&j.Dest)
	j.srcMeta = f.factory.NewMeta(&j.Src)
	j.destMeta = f.factory.NewMeta(&j.Dest)
	j.jobFactory = NewJobFactory()
	j.ctx, j.cancel = context.WithCancel(context.Background())
	f.t.Cleanup(j.cancel)

	j.progress = NewJobProgress(j.Name, j.SyncType, f.db)
	j.progress.isDeleted = &j.isDeleted
	if syncType == TableSync {
		j.progress.SyncState = TableIncrementalSync
	} else {
		j.progress.SyncState = DBIncrementalSync
		j.progress.TableMapping = map[int64]int64{upsertRetrySrcTableId: upsertRetryDestTableId}
		if withTableCommitSeqMap {
			// Include another table with a higher seq so afterHandleBinlog keeps
			// TableCommitSeqMap active and we can assert upsertRetryDestTableId advances.
			j.progress.TableCommitSeqMap = map[int64]int64{
				upsertRetryDestTableId: initCommitSeq,
				9999:                   initCommitSeq + 100,
			}
		}
	}
	j.progress.SubSyncState = Done
	j.progress.PrevCommitSeq = initCommitSeq
	j.progress.CommitSeq = initCommitSeq
	j.progress.LastCommitSeq = initCommitSeq
	j.progress.LockedCommitSeq = initCommitSeq - 256
	j.progress.PrevTxnId = -1
	j.progress.Persist()
	return j
}

func (f *upsertRetryFixture) restart(j *Job) *Job {
	f.t.Helper()
	jobJson, err := json.Marshal(j)
	require.NoError(f.t, err)
	restarted, err := NewJobFromJson(string(jobJson), f.db, f.factory)
	require.NoError(f.t, err)
	restarted.ctx, restarted.cancel = context.WithCancel(context.Background())
	require.NoError(f.t, restarted.recoverJobProgress())
	f.t.Cleanup(restarted.cancel)
	return restarted
}

func (f *upsertRetryFixture) storedProgress() *JobProgress {
	f.t.Helper()
	p, err := NewJobProgressFromJson(upsertRetryJobName, f.db)
	require.NoError(f.t, err)
	return p
}

// Issue #66 core regression:
// In classic mode, after StartHandle(101) and BeginTransaction(501), IngestBinlog hits a Meta
// error. handleUpsertWithRetry rolls back txn 501 (Rollback() resets CommitSeq to 100) and
// retries binlog 101 in txn 502. After txn 502 commits, persisted PrevCommitSeq/CommitSeq must
// advance to 101 (not stay at 100), so the next GetBinlog requests 101 and never duplicates 101.
func TestClassicUpsertIngestMetaErrorRollbackRetryPersistsCommitSeq(t *testing.T) {
	for _, tc := range []struct {
		name     string
		syncType SyncType
	}{
		{name: "DBSync", syncType: DBSync},
		{name: "TableSync", syncType: TableSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newUpsertRetryFixture(t)
			f.fe.binlogs = []*festruct.TBinlog{makeUpsertBinlog(t, 101, 2)}
			f.fe.deltaBySeq[101] = 10
			f.fe.getTableMetaFailCnt = 1 // Fail dest GetTableMeta once during IngestBinlog

			j := f.newJob(tc.syncType, 100, tc.syncType == DBSync)

			// Interrupt the incremental loop if an unfixed binary ever commits more than once
			// so the test fails cleanly on assertions instead of looping forever.
			origFe := f.fe
			f.fe.onAfterCommit = func(txnId, seq int64) {
				if len(origFe.committedTxns) >= 2 {
					select {
					case j.Extra.InterruptCh <- struct{}{}:
					default:
					}
				}
			}

			// WaitTransactionDoneWithContext on TOO_NEW needs a fake MySQL only when PrevTxnId != -1.
			// Let's serve VISIBLE for PrevTxnId=502 so the tick completes cleanly on TOO_NEW!
			mysql := newFakeMysql(t, nil)
			j.Dest.Host, j.Dest.Port = mysql.hostPort()

			err := j.sync()
			require.NoError(t, err)

			// Verify transaction lifecycle: txn 501 rolled back, txn 502 committed once.
			require.Equal(t, []int64{501, 502}, f.fe.begunTxns)
			require.Equal(t, []int64{501}, f.fe.rolledBackTxns)
			require.Equal(t, []int64{502}, f.fe.committedTxns)
			require.Equal(t, []int64{101}, f.fe.committedSeqs)
			require.Equal(t, int64(10), f.fe.committedSum, "event 101 must be applied exactly once (no duplicate SUM)")

			// Verify GetBinlog progression: first 100, then 101 (NOT 100 again!).
			require.Equal(t, []int64{100, 101}, f.fe.getBinlogSq)
			require.Equal(t, []int64{101}, f.fe.lockSeqs)

			// Verify both in-memory and SQLite-persisted progress.
			stored := f.storedProgress()
			for label, p := range map[string]*JobProgress{"memory": j.progress, "stored": stored} {
				require.Equal(t, Done, p.SubSyncState, label)
				require.Equal(t, int64(101), p.PrevCommitSeq, label)
				require.Equal(t, int64(101), p.CommitSeq, label)
				require.Equal(t, int64(101), p.LastCommitSeq, label)
				require.Equal(t, int64(-1), p.PrevTxnId, "%s: PrevTxnId consumed on TOO_NEW", label)
				if tc.syncType == DBSync {
					require.Equal(t, int64(101), p.TableCommitSeqMap[upsertRetryDestTableId], label)
				}
			}
		})
	}
}

// Issue #66 acceptance scenario: immediate restart right after the retry commit succeeds.
func TestClassicUpsertIngestMetaErrorRetryThenRestartNoDuplicate(t *testing.T) {
	f := newUpsertRetryFixture(t)
	f.fe.binlogs = []*festruct.TBinlog{makeUpsertBinlog(t, 101, 2)}
	f.fe.deltaBySeq[101] = 25
	f.fe.getTableMetaFailCnt = 1

	j := f.newJob(DBSync, 100, true)
	mysql := newFakeMysql(t, nil)
	j.Dest.Host, j.Dest.Port = mysql.hostPort()

	// Process single binlog 101 via handleBinlog (before the next GetBinlog in the loop),
	// then immediately restart before any subsequent GetBinlog.
	err, backToRunLoop := j.handleBinlog(f.fe.binlogs[0])
	require.NoError(t, err)
	require.False(t, backToRunLoop)

	// Immediately after retry commit, stored progress must already be 101/101 with PrevTxnId=502.
	storedBeforeRestart := f.storedProgress()
	require.Equal(t, Done, storedBeforeRestart.SubSyncState)
	require.Equal(t, int64(101), storedBeforeRestart.PrevCommitSeq)
	require.Equal(t, int64(101), storedBeforeRestart.CommitSeq)
	require.Equal(t, int64(101), storedBeforeRestart.LastCommitSeq)
	require.Equal(t, int64(502), storedBeforeRestart.PrevTxnId)
	require.Equal(t, int64(101), storedBeforeRestart.TableCommitSeqMap[upsertRetryDestTableId])

	// Simulate immediate process restart and run next sync tick.
	restarted := f.restart(j)
	require.Equal(t, int64(101), restarted.progress.PrevCommitSeq)
	require.Equal(t, int64(101), restarted.progress.CommitSeq)
	require.Equal(t, int64(502), restarted.progress.PrevTxnId)

	require.NoError(t, restarted.sync())
	require.Equal(t, []int64{101}, f.fe.getBinlogSq, "restarted job must fetch from 101, not 100")
	require.Equal(t, []int64{502}, f.fe.committedTxns)
	require.Equal(t, int64(25), f.fe.committedSum)
}

// Issue #66 acceptance scenario: same batch contains both 101 (Ingest Meta error) and 102.
func TestClassicUpsertIngestMetaErrorRetryWithFollowingBinlogInBatch(t *testing.T) {
	f := newUpsertRetryFixture(t)
	f.fe.binlogs = []*festruct.TBinlog{
		makeUpsertBinlog(t, 101, 2),
		makeUpsertBinlog(t, 102, 3),
	}
	f.fe.deltaBySeq[101] = 10
	f.fe.deltaBySeq[102] = 20
	f.fe.getTableMetaFailCnt = 1

	j := f.newJob(DBSync, 100, true)
	mysql := newFakeMysql(t, nil)
	j.Dest.Host, j.Dest.Port = mysql.hostPort()

	// Inspect persisted progress snapshots to confirm 101/101 was persisted BEFORE 102 began.
	require.NoError(t, j.sync())

	saw101Done := false
	for _, raw := range f.db.history() {
		var p JobProgress
		require.NoError(t, json.Unmarshal([]byte(raw), &p))
		if p.SubSyncState == Done && p.PrevCommitSeq == 101 && p.CommitSeq == 101 && p.PrevTxnId == 502 {
			saw101Done = true
			break
		}
	}
	require.True(t, saw101Done, "persisted progress must record Done at 101/101 after retry commit before 102")

	require.Equal(t, []int64{501, 502, 503}, f.fe.begunTxns)
	require.Equal(t, []int64{501}, f.fe.rolledBackTxns)
	require.Equal(t, []int64{502, 503}, f.fe.committedTxns)
	require.Equal(t, []int64{101, 102}, f.fe.committedSeqs)
	require.Equal(t, int64(30), f.fe.committedSum)
	require.Equal(t, []int64{100, 102}, f.fe.getBinlogSq)
	require.Equal(t, []int64{101}, f.fe.lockSeqs)

	stored := f.storedProgress()
	require.Equal(t, int64(102), stored.PrevCommitSeq)
	require.Equal(t, int64(102), stored.CommitSeq)
	require.Equal(t, int64(102), stored.TableCommitSeqMap[upsertRetryDestTableId])
}

// Issue #66 acceptance scenario: first Meta error occurs BEFORE BeginTransaction (in Done state).
func TestClassicUpsertMetaErrorBeforeBeginTransaction(t *testing.T) {
	f := newUpsertRetryFixture(t)
	f.fe.binlogs = []*festruct.TBinlog{makeUpsertBinlog(t, 101, 2)}
	f.fe.deltaBySeq[101] = 15

	j := f.newJob(DBSync, 100, true)
	// Remove table mapping so Done state queries srcMeta.GetTable -> returns Meta error once,
	// before BeginTransaction is ever called.
	j.progress.TableMapping = map[int64]int64{}
	j.progress.Persist()
	f.srcMeta.getTableErrQueue = []error{xerror.Errorf(xerror.Meta, "simulated stale src table meta")}

	mysql := newFakeMysql(t, nil)
	j.Dest.Host, j.Dest.Port = mysql.hostPort()

	require.NoError(t, j.sync())

	// No rollback needed; single BeginTransaction + single CommitTransaction.
	require.Empty(t, f.fe.rolledBackTxns)
	require.Equal(t, []int64{501}, f.fe.begunTxns)
	require.Equal(t, []int64{501}, f.fe.committedTxns)
	require.Equal(t, int64(15), f.fe.committedSum)
	require.Equal(t, []int64{100, 101}, f.fe.getBinlogSq)

	stored := f.storedProgress()
	require.Equal(t, Done, stored.SubSyncState)
	require.Equal(t, int64(101), stored.PrevCommitSeq)
	require.Equal(t, int64(101), stored.CommitSeq)
	require.Equal(t, int64(101), stored.LastCommitSeq)
}

// Verify retry checkpoints remain recoverable if commit fails / process restarts mid-retry.
func TestClassicUpsertRetryCommitFailureAndRecoveryPreservesCommitSeq(t *testing.T) {
	f := newUpsertRetryFixture(t)
	f.fe.binlogs = []*festruct.TBinlog{makeUpsertBinlog(t, 101, 2)}
	f.fe.deltaBySeq[101] = 40
	f.fe.getTableMetaFailCnt = 1
	// Second attempt fails at CommitTransaction (e.g., transient RPC error before commit completes).
	f.fe.commitErrQueue = []error{xerror.Errorf(xerror.Normal, "simulated commit rpc timeout")}

	j := f.newJob(DBSync, 100, true)
	mysql := newFakeMysql(t, nil)
	j.Dest.Host, j.Dest.Port = mysql.hostPort()

	err := j.sync()
	require.Error(t, err)

	// After retry commit RPC fails, progress must be in RollbackTransaction with CommitSeq=101 (NOT 100).
	storedMid := f.storedProgress()
	require.Equal(t, RollbackTransaction, storedMid.SubSyncState)
	require.Equal(t, int64(100), storedMid.PrevCommitSeq)
	require.Equal(t, int64(101), storedMid.CommitSeq)
	require.Equal(t, int64(101), storedMid.LastCommitSeq)

	// Suppose FE actually committed txn 502 before the RPC timed out: RollbackTransaction discovers isTxnCommitted.
	f.fe.rollbackStatuses[502] = txnCommittedStatus(502)

	restarted := f.restart(j)
	// First tick recovers RollbackTransaction -> discovers txn 502 already committed -> persists 101/101 Done.
	require.NoError(t, restarted.sync())

	storedAfterRecover := f.storedProgress()
	require.Equal(t, Done, storedAfterRecover.SubSyncState)
	require.Equal(t, int64(101), storedAfterRecover.PrevCommitSeq)
	require.Equal(t, int64(101), storedAfterRecover.CommitSeq)
	require.Equal(t, int64(502), storedAfterRecover.PrevTxnId)
	require.Equal(t, int64(101), storedAfterRecover.TableCommitSeqMap[upsertRetryDestTableId])

	// Second tick fetches from 101 (TOO_NEW), no re-execution of 101.
	require.NoError(t, restarted.sync())
	require.Equal(t, []int64{100, 101}, f.fe.getBinlogSq)
	require.Equal(t, []int64{501, 502}, f.fe.begunTxns)
}

// Verify that if a Meta error occurs after CommitTransaction and RollbackTransaction discovers the
// transaction was already committed, handleUpsertWithRetry does NOT re-execute the upsert binlog.
func TestClassicUpsertMetaErrorRollbackFindsCommittedDoesNotRetry(t *testing.T) {
	f := newUpsertRetryFixture(t)
	f.fe.binlogs = []*festruct.TBinlog{makeUpsertBinlog(t, 101, 2)}
	f.fe.deltaBySeq[101] = 33
	// Simulate a Meta error returned during CommitTransaction path, while txn 501 actually committed on FE.
	f.fe.commitErrQueue = []error{xerror.Errorf(xerror.Meta, "simulated txn not found during wait")}
	f.fe.rollbackStatuses[501] = txnCommittedStatus(501)

	j := f.newJob(DBSync, 100, true)
	mysql := newFakeMysql(t, nil)
	j.Dest.Host, j.Dest.Port = mysql.hostPort()

	require.NoError(t, j.sync())

	// Must NOT begin a second transaction for 101!
	require.Equal(t, []int64{501}, f.fe.begunTxns)
	require.Equal(t, []int64{501}, f.fe.rolledBackTxns)
	require.Empty(t, f.fe.committedTxns, "commit returned error before fake recorded it; rollback discovered committed")
	require.Equal(t, []int64{100, 101}, f.fe.getBinlogSq)

	stored := f.storedProgress()
	require.Equal(t, Done, stored.SubSyncState)
	require.Equal(t, int64(101), stored.PrevCommitSeq)
	require.Equal(t, int64(101), stored.CommitSeq)
	require.Equal(t, int64(101), stored.TableCommitSeqMap[upsertRetryDestTableId])
}

// Defense-in-depth: recovering a legacy buggy checkpoint left by an unfixed binary where
// CommitTransaction was persisted with PrevCommitSeq=100, CommitSeq=100, PersistData.commit_seq=101.
func TestClassicUpsertCommittedAdvancesMismatchedLegacyCheckpoint(t *testing.T) {
	f := newUpsertRetryFixture(t)
	j := f.newJob(DBSync, 100, true)

	legacyPersistData, err := json.Marshal(map[string]any{
		"commit_seq":     int64(101),
		"txn_id":         int64(502),
		"dest_table_ids": []int64{upsertRetryDestTableId},
		"table_records": []*record.TableRecord{
			{
				Id: upsertRetrySrcTableId,
				PartitionRecords: []record.PartitionRecord{
					{Id: upsertRetrySrcPartId, Range: "p0_range", Version: 2},
				},
			},
		},
		"commit_infos": []any{},
		"label":        "src_label_101",
	})
	require.NoError(t, err)

	// Simulate the corrupted checkpoint left by an unfixed syncer right before CommitTransaction.
	j.progress.PrevCommitSeq = 100
	j.progress.CommitSeq = 100
	j.progress.LastCommitSeq = 100
	j.progress.SubSyncState = CommitTransaction
	j.progress.PersistData = string(legacyPersistData)
	j.progress.Persist()

	restarted := f.restart(j)
	require.NoError(t, restarted.sync())

	stored := f.storedProgress()
	require.Equal(t, Done, stored.SubSyncState)
	require.Equal(t, int64(101), stored.PrevCommitSeq)
	require.Equal(t, int64(101), stored.CommitSeq)
	require.Equal(t, int64(101), stored.LastCommitSeq)
	require.Equal(t, int64(502), stored.PrevTxnId)
	require.Equal(t, int64(101), stored.TableCommitSeqMap[upsertRetryDestTableId])
}

// Verify CcrResync planned on the retry commit is persisted alongside 101/101.
func TestClassicUpsertIngestMetaErrorRetryPreservesCcrResync(t *testing.T) {
	f := newUpsertRetryFixture(t)
	withFlag(t, resyncNotContinuousPartitions, true)

	payload, err := json.Marshal(map[string]any{
		"commitSeq": int64(101),
		"txnId":     int64(1010),
		"timeStamp": int64(1700000000101),
		"label":     "src_label_101",
		"dbId":      upsertRetrySrcDbId,
		"tableRecords": map[string]any{
			fmt.Sprintf("%d", upsertRetrySrcTableId): map[string]any{
				"partitionRecords": []map[string]any{
					{
						"partitionId": upsertRetrySrcPartId,
						"range":       "p0_range",
						"version":     int64(2),
						"ptk":         "tok1",
						"tk":          "tok2",
					},
				},
				"indexIds": []int64{upsertRetrySrcIndexId},
			},
		},
	})
	require.NoError(t, err)
	typ := festruct.TBinlogType_UPSERT
	data := string(payload)
	binlog101 := &festruct.TBinlog{
		CommitSeq: utils.ThriftValueWrapper[int64](101),
		Type:      &typ,
		DbId:      utils.ThriftValueWrapper(upsertRetrySrcDbId),
		Data:      &data,
		TableIds:  []int64{upsertRetrySrcTableId},
	}

	f.fe.binlogs = []*festruct.TBinlog{binlog101}
	f.fe.deltaBySeq[101] = 10
	f.fe.getTableMetaFailCnt = 1
	f.fe.commitResQueue = []*festruct.TCommitTxnResult_{
		notContinuousCommitResult(upsertRetryDestPartId),
	}

	j := f.newJob(DBSync, 100, true)
	// Cancel context after commit so startCcrResync stops on waiting txn visibility,
	// leaving CcrResync persisted with the committed 101/101 progress for inspection.
	f.fe.onAfterCommit = func(txnId, seq int64) {
		j.cancel()
	}

	err = j.sync()
	require.ErrorIs(t, err, context.Canceled)

	stored := f.storedProgress()
	require.Equal(t, Done, stored.SubSyncState)
	require.Equal(t, int64(101), stored.PrevCommitSeq)
	require.Equal(t, int64(101), stored.CommitSeq)
	require.Equal(t, int64(101), stored.LastCommitSeq)
	require.Equal(t, int64(502), stored.PrevTxnId)
	require.NotNil(t, stored.CcrResync)
	require.Equal(t, []int64{upsertRetryDestPartId}, stored.CcrResync.DestPartitionIds)
	require.Equal(t, map[int64]int64{upsertRetryDestPartId: upsertRetrySrcPartId}, stored.CcrResync.SrcPartitionIds)
}
