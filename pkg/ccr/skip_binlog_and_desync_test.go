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
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type skipTestFeRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc

	mu            sync.Mutex
	getBinlogFn   func(spec *base.Spec, prevCommitSeq, batchSize int64) (*festruct.TGetBinlogResult_, error)
	beginTxnFn    func(spec *base.Spec, label string, tableIds []int64) (*festruct.TBeginTxnResult_, error)
	commitTxnFn   func(spec *base.Spec, txnId int64, commitInfos []*ttypes.TTabletCommitInfo) (*festruct.TCommitTxnResult_, error)
	getBinlogCnt  int
	beginTxnCnt   int
	commitTxnCnt  int
	committedTxns []int64
}

func (r *skipTestFeRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }

func (r *skipTestFeRpc) GetBinlog(spec *base.Spec, prevCommitSeq, batchSize int64) (*festruct.TGetBinlogResult_, error) {
	r.mu.Lock()
	r.getBinlogCnt++
	fn := r.getBinlogFn
	r.mu.Unlock()
	if fn != nil {
		return fn(spec, prevCommitSeq, batchSize)
	}
	return &festruct.TGetBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
	}, nil
}

func (r *skipTestFeRpc) BeginTransaction(spec *base.Spec, label string, tableIds []int64) (*festruct.TBeginTxnResult_, error) {
	r.mu.Lock()
	r.beginTxnCnt++
	fn := r.beginTxnFn
	r.mu.Unlock()
	if fn != nil {
		return fn(spec, label, tableIds)
	}
	return nil, errors.New("unexpected BeginTransaction call")
}

func (r *skipTestFeRpc) CommitTransaction(spec *base.Spec, txnId int64, commitInfos []*ttypes.TTabletCommitInfo, _ bool, _ ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	r.mu.Lock()
	r.commitTxnCnt++
	r.committedTxns = append(r.committedTxns, txnId)
	fn := r.commitTxnFn
	r.mu.Unlock()
	if fn != nil {
		return fn(spec, txnId, commitInfos)
	}
	return &festruct.TCommitTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (r *skipTestFeRpc) LockBinlog(_ *base.Spec, _ string, _ int64, _ int64) (*festruct.TLockBinlogResult_, error) {
	return &festruct.TLockBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func makeTestUpsertBinlog(commitSeq int64) *festruct.TBinlog {
	data := `{"commitSeq":` + jsonInt(commitSeq) + `,"tableRecords":{"11":{"partitionRecords":[{"partitionId":111,"range":"[0,10)","version":2}]}}}`
	t := festruct.TBinlogType_UPSERT
	return &festruct.TBinlog{
		CommitSeq: &commitSeq,
		Type:      &t,
		Data:      &data,
	}
}

func jsonInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func newSkipTestDBAndJob(t *testing.T, jobName string, initialSeq int64, stub *skipTestFeRpc) (storage.DB, *Job) {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "skip_test.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("127.0.0.1:9190"))

	j := &Job{
		Name:     jobName,
		SyncType: TableSync,
		Src:      base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, User: "root", Database: "db1", Table: "t1", TableId: 11},
		Dest:     base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, User: "root", Database: "db1", Table: "t1", TableId: 21},
		Extra: JobExtra{
			InterruptCh: make(chan any, 1),
		},
		db:      db,
		factory: &Factory{IRpcFactory: stub},
	}
	jobBytes, err := json.Marshal(j)
	require.NoError(t, err)
	require.NoError(t, db.AddJob(jobName, string(jobBytes), "127.0.0.1:9190"))

	p := NewJobProgress(jobName, TableSync, db)
	p.NextWithPersist(initialSeq, TableIncrementalSync, Done, "")
	reloaded, err := NewJobProgressFromJson(jobName, db)
	require.NoError(t, err)
	j.progress = reloaded
	return db, j
}

func TestPipelineSkipBySilenceSkipsUpsertAndAdvancesProgress(t *testing.T) {
	stub := &skipTestFeRpc{}
	stub.getBinlogFn = func(_ *base.Spec, prev, _ int64) (*festruct.TGetBinlogResult_, error) {
		if prev == 100 {
			return &festruct.TGetBinlogResult_{
				Status:  &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				Binlogs: []*festruct.TBinlog{makeTestUpsertBinlog(101)},
			}, nil
		}
		return &festruct.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
		}, nil
	}

	db, j := newSkipTestDBAndJob(t, "skip_silence_upsert", 100, stub)
	require.NoError(t, j.SkipBinlog(SkipBinlogParams{
		SkipBy:        SkipBySilence,
		SkipCommitSeq: 101,
	}))
	j.consumeInterruptSignals()

	err := j.pipelineSync()
	require.NoError(t, err)

	stub.mu.Lock()
	beginCnt := stub.beginTxnCnt
	stub.mu.Unlock()
	require.Zero(t, beginCnt, "skipped UPSERT must not call BeginTransaction")

	require.Equal(t, int64(101), j.progress.PrevCommitSeq)
	require.Equal(t, int64(101), j.progress.CommitSeq)
	require.False(t, j.Extra.SkipBinlog, "SkipBinlog should be cleared after silent skip")

	persistedProgress, err := NewJobProgressFromJson(j.Name, db)
	require.NoError(t, err)
	require.Equal(t, int64(101), persistedProgress.PrevCommitSeq)
	require.Equal(t, int64(101), persistedProgress.CommitSeq)

	jobJSON, err := db.GetJobInfo(j.Name)
	require.NoError(t, err)
	var persistedJob Job
	require.NoError(t, json.Unmarshal([]byte(jobJSON), &persistedJob))
	require.False(t, persistedJob.Extra.SkipBinlog)
}

func TestPipelineSkipBySilenceWaitsForInFlightTxnBeforeSkipping(t *testing.T) {
	stub := &skipTestFeRpc{}
	db, j := newSkipTestDBAndJob(t, "skip_silence_inflight", 99, stub)
	stub.getBinlogFn = func(_ *base.Spec, prev, _ int64) (*festruct.TGetBinlogResult_, error) {
		// Avoid dialing real MySQL for WaitTransactionDoneWithContext in unit test.
		j.progress.PrevTxnId = -1
		return &festruct.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_BINLOG_TOO_NEW_COMMIT_SEQ},
		}, nil
	}
	require.NoError(t, j.SkipBinlog(SkipBinlogParams{
		SkipBy:        SkipBySilence,
		SkipCommitSeq: 101,
	}))
	j.consumeInterruptSignals()

	// Simulate an in-flight txn for commitSeq 100 while commitSeq 101 (poison UPSERT) is queued next.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inFlightTxn := &TxnContext{
		CommitSeq:    100,
		TxnId:        5001,
		DestTableIds: []int64{21},
	}
	memData := &PipelineInMemoryData{
		RunningTxnList: []*TxnContext{inFlightTxn},
	}
	j.progress.NextSubVolatile(CommitPipeline, memData)
	j.pipelineCtx = &JobPipelineContext{
		NextCommitSeq: 101,
		Binlogs:       []*festruct.TBinlog{makeTestUpsertBinlog(101)},
		CommitCh:      make(chan TxnIngestResult, 4),
		Context:       ctx,
		Cancel:        cancel,
	}

	// Finish in-flight txn 100 asynchronously so CommitPipeline must wait for it rather than launching/skipping 101 early.
	go func() {
		time.Sleep(20 * time.Millisecond)
		j.pipelineCtx.CommitCh <- TxnIngestResult{Context: inFlightTxn}
	}()

	require.NoError(t, j.pipelineSync())

	stub.mu.Lock()
	beginCnt := stub.beginTxnCnt
	committedTxns := append([]int64(nil), stub.committedTxns...)
	stub.mu.Unlock()

	require.Zero(t, beginCnt, "poison UPSERT 101 must not call BeginTransaction")
	require.Equal(t, []int64{5001}, committedTxns, "in-flight txn 100 must commit before 101 is skipped")
	require.Equal(t, int64(101), j.progress.PrevCommitSeq)
	require.Equal(t, int64(101), j.progress.CommitSeq)
	require.False(t, j.Extra.SkipBinlog)

	persistedProgress, err := NewJobProgressFromJson(j.Name, db)
	require.NoError(t, err)
	require.Equal(t, int64(101), persistedProgress.PrevCommitSeq)
}

func TestPipelineSkipByFullSyncDrainsInFlightAndStopsLaunchingNewTxns(t *testing.T) {
	stub := &skipTestFeRpc{}
	db, j := newSkipTestDBAndJob(t, "skip_fullsync_drain", 99, stub)
	require.NoError(t, j.SkipBinlog(SkipBinlogParams{
		SkipBy: SkipByFullSync,
	}))
	j.consumeInterruptSignals()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inFlightTxn := &TxnContext{
		CommitSeq:    100,
		TxnId:        6001,
		DestTableIds: []int64{21},
	}
	memData := &PipelineInMemoryData{
		RunningTxnList: []*TxnContext{inFlightTxn},
	}
	j.progress.NextSubVolatile(CommitPipeline, memData)
	j.pipelineCtx = &JobPipelineContext{
		NextCommitSeq: 102,
		Binlogs:       []*festruct.TBinlog{makeTestUpsertBinlog(101), makeTestUpsertBinlog(102)},
		CommitCh:      make(chan TxnIngestResult, 4),
		Context:       ctx,
		Cancel:        cancel,
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		j.pipelineCtx.CommitCh <- TxnIngestResult{Context: inFlightTxn}
	}()

	require.NoError(t, j.pipelineSync())

	stub.mu.Lock()
	beginCnt := stub.beginTxnCnt
	committedTxns := append([]int64(nil), stub.committedTxns...)
	stub.mu.Unlock()

	require.Zero(t, beginCnt, "CommitPipeline must not launch new txns once SkipBinlog is set")
	require.Equal(t, []int64{6001}, committedTxns)
	require.Equal(t, TableFullSync, j.progress.SyncState, "should transition to TableFullSync after draining in-flight txn")
	require.False(t, j.Extra.SkipBinlog, "SkipBinlog should be cleared once full sync starts")

	jobJSON, err := db.GetJobInfo(j.Name)
	require.NoError(t, err)
	var persistedJob Job
	require.NoError(t, json.Unmarshal([]byte(jobJSON), &persistedJob))
	require.False(t, persistedJob.Extra.SkipBinlog)
}

func TestPipelineSkipBySilenceDoesNotSpinWhenTargetNotYetAvailable(t *testing.T) {
	stub := &skipTestFeRpc{}
	_, j := newSkipTestDBAndJob(t, "skip_silence_future", 100, stub)
	require.NoError(t, j.SkipBinlog(SkipBinlogParams{
		SkipBy:        SkipBySilence,
		SkipCommitSeq: 105,
	}))
	j.consumeInterruptSignals()

	require.NoError(t, j.pipelineSync())

	stub.mu.Lock()
	getBinlogCnt := stub.getBinlogCnt
	stub.mu.Unlock()
	require.Equal(t, 1, getBinlogCnt, "pipeline should yield instead of spinning when target commit seq is not available yet")
	require.True(t, j.Extra.SkipBinlog)
	require.Equal(t, int64(105), j.Extra.SkipCommitSeq)
}

type failingUpdateJobDB struct {
	storage.DB
	updateErr error
}

func (f *failingUpdateJobDB) UpdateJob(string, string) error {
	return f.updateErr
}

func TestSkipBinlogPersistsAcrossRestartAndRollsBackOnPersistError(t *testing.T) {
	stub := &skipTestFeRpc{}
	db, j := newSkipTestDBAndJob(t, "skip_persist_job", 100, stub)

	require.NoError(t, j.SkipBinlog(SkipBinlogParams{
		SkipBy:        SkipBySilence,
		SkipCommitSeq: 202,
	}))
	j.consumeInterruptSignals()

	// Simulate restart: reload job JSON from DB.
	jobJSON, err := db.GetJobInfo(j.Name)
	require.NoError(t, err)
	restarted, err := NewJobFromJson(jobJSON, db, NewFactory(stub, NewMetaFactory(), base.NewSpecerFactory(), DefaultThriftMetaFactory))
	require.NoError(t, err)
	require.True(t, restarted.Extra.SkipBinlog)
	require.Equal(t, SkipBySilence, restarted.Extra.SkipBy)
	require.Equal(t, int64(202), restarted.Extra.SkipCommitSeq)

	// Simulate DB update failure: memory state must roll back cleanly.
	j.db = &failingUpdateJobDB{DB: db, updateErr: errors.New("db write failed")}
	err = j.SkipBinlog(SkipBinlogParams{
		SkipBy: SkipByFullSync,
	})
	j.consumeInterruptSignals()
	require.Error(t, err)
	require.True(t, j.Extra.SkipBinlog)
	require.Equal(t, SkipBySilence, j.Extra.SkipBy)
	require.Equal(t, int64(202), j.Extra.SkipCommitSeq)
}

type syncDesyncTestMeta struct {
	Metaer
	tables map[int64]*TableMeta
}

func (m *syncDesyncTestMeta) GetTables() (map[int64]*TableMeta, error) {
	return m.tables, nil
}

type syncDesyncTestSpecer struct {
	base.Specer
	syncedTables   []string
	desyncedTables []string
}

func (s *syncDesyncTestSpecer) SyncTables(tables ...string) error {
	s.syncedTables = append([]string(nil), tables...)
	sort.Strings(s.syncedTables)
	return nil
}

func (s *syncDesyncTestSpecer) DesyncTables(tables ...string) error {
	s.desyncedTables = append([]string(nil), tables...)
	sort.Strings(s.desyncedTables)
	return nil
}

func TestSyncDBAndDesyncDBSkipViews(t *testing.T) {
	specer := &syncDesyncTestSpecer{}
	j := &Job{
		Name:     "db_sync_views",
		SyncType: DBSync,
		Extra:    JobExtra{InterruptCh: make(chan any, 1)},
		IDest:    specer,
		destMeta: &syncDesyncTestMeta{
			tables: map[int64]*TableMeta{
				1: {Id: 1, Name: "tbl_a", Type: record.TableTypeOlap},
				2: {Id: 2, Name: "view_b", Type: record.TableTypeView},
				3: {Id: 3, Name: "tbl_c", Type: record.TableTypeOlap},
			},
		},
	}

	require.NoError(t, j.Sync())
	j.consumeInterruptSignals()
	require.Equal(t, []string{"tbl_a", "tbl_c"}, specer.syncedTables)

	require.NoError(t, j.Desync())
	j.consumeInterruptSignals()
	require.Equal(t, []string{"tbl_a", "tbl_c"}, specer.desyncedTables)
}
