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
	"net"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

func newRecoveryTestDB(t *testing.T, mode SyncType, initSeq int64) storage.DB {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "recovery_meta.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("A"))
	require.NoError(t, db.AddJob("rec_job", "{}", "A"))
	p := NewJobProgress("rec_job", mode, db)
	if mode == DBSync {
		p.NextWithPersist(initSeq, DBTablesIncrementalSync, Done, "")
	} else {
		p.NextWithPersist(initSeq, TableIncrementalSync, Done, "")
	}
	return db
}

func reloadRecoveryProgress(t *testing.T, db storage.DB) *JobProgress {
	t.Helper()
	p, err := NewJobProgressFromJson("rec_job", db)
	require.NoError(t, err)
	return p
}

var errRecoveryCursorCaptured = errors.New("captured GetBinlog cursor")

type recoveryStubRPC struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	rpc.IBeRpc

	mu            sync.Mutex
	rolledBack    []int64
	gotBinlogPrev []int64
	begunLabels   []string

	rollbackFn       func(txnId int64) (*festruct.TRollbackTxnResult_, error)
	commitFn         func(txnId int64) (*festruct.TCommitTxnResult_, error)
	beginFn          func(label string) (*festruct.TBeginTxnResult_, error)
	beginTxnInsertFn func(label string, stidNum int64) (*festruct.TBeginTxnResult_, error)
	getBinlogFn      func(prev int64) (*festruct.TGetBinlogResult_, error)
	lockBinlogFn     func(commitSeq int64) (*festruct.TLockBinlogResult_, error)
}

func (r *recoveryStubRPC) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return r, nil }
func (r *recoveryStubRPC) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return r, nil }
func (r *recoveryStubRPC) Address() string                            { return "stub-fe:9020" }

func (r *recoveryStubRPC) RollbackTransaction(_ *base.Spec, txnId int64) (*festruct.TRollbackTxnResult_, error) {
	r.mu.Lock()
	r.rolledBack = append(r.rolledBack, txnId)
	fn := r.rollbackFn
	r.mu.Unlock()
	if fn != nil {
		return fn(txnId)
	}
	return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

func (r *recoveryStubRPC) CommitTransaction(_ *base.Spec, txnId int64, _ []*ttypes.TTabletCommitInfo, _ bool, _ ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	r.mu.Lock()
	fn := r.commitFn
	r.mu.Unlock()
	if fn != nil {
		return fn(txnId)
	}
	return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

func (r *recoveryStubRPC) BeginTransaction(_ *base.Spec, label string, _ []int64) (*festruct.TBeginTxnResult_, error) {
	r.mu.Lock()
	r.begunLabels = append(r.begunLabels, label)
	fn := r.beginFn
	r.mu.Unlock()
	if fn != nil {
		return fn(label)
	}
	txnId := int64(900)
	dbId := int64(1)
	return &festruct.TBeginTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		TxnId:  &txnId,
		DbId:   &dbId,
	}, nil
}

func (r *recoveryStubRPC) BeginTransactionForTxnInsert(_ *base.Spec, label string, _ []int64, stidNum int64) (*festruct.TBeginTxnResult_, error) {
	r.mu.Lock()
	r.begunLabels = append(r.begunLabels, label)
	fn := r.beginTxnInsertFn
	r.mu.Unlock()
	if fn != nil {
		return fn(label, stidNum)
	}
	txnId := int64(900)
	dbId := int64(1)
	subTxnIds := make([]int64, stidNum)
	for i := int64(0); i < stidNum; i++ {
		subTxnIds[i] = txnId + i
	}
	return &festruct.TBeginTxnResult_{
		Status:    &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		TxnId:     &txnId,
		DbId:      &dbId,
		SubTxnIds: subTxnIds,
	}, nil
}

func (r *recoveryStubRPC) GetBinlog(_ *base.Spec, prev, _ int64) (*festruct.TGetBinlogResult_, error) {
	r.mu.Lock()
	r.gotBinlogPrev = append(r.gotBinlogPrev, prev)
	fn := r.getBinlogFn
	r.mu.Unlock()
	if fn != nil {
		return fn(prev)
	}
	return nil, errRecoveryCursorCaptured
}

func (r *recoveryStubRPC) LockBinlog(_ *base.Spec, _ string, _ int64, commitSeq int64) (*festruct.TLockBinlogResult_, error) {
	r.mu.Lock()
	fn := r.lockBinlogFn
	r.mu.Unlock()
	if fn != nil {
		return fn(commitSeq)
	}
	return &festruct.TLockBinlogResult_{
		Status:          &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		LockedCommitSeq: &commitSeq,
	}, nil
}

func (r *recoveryStubRPC) IngestBinlog(_ context.Context, _ *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	return &bestruct.TIngestBinlogResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
}

type recoveryStubThriftMetaFactory struct{}

func (f *recoveryStubThriftMetaFactory) NewThriftMeta(spec *base.Spec, _ rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	m := NewMeta(spec)
	m.Backends[1] = &base.Backend{Id: 1, Host: "127.0.0.1", BePort: 9060, HttpPort: 8040, BrpcPort: 8060}
	for _, tid := range tableIds {
		tm := &TableMeta{
			DatabaseMeta:      &m.DatabaseMeta,
			Id:                tid,
			Name:              "t1",
			BaseIndexId:       201,
			PartitionIdMap:    make(map[int64]*PartitionMeta),
			PartitionRangeMap: make(map[string]*PartitionMeta),
		}
		pm := &PartitionMeta{
			TableMeta:      tm,
			Id:             101,
			Name:           "p1",
			Range:          "[1, 100)",
			VisibleVersion: 1,
			IndexIdMap:     make(map[int64]*IndexMeta),
			IndexNameMap:   make(map[string]*IndexMeta),
		}
		im := &IndexMeta{
			PartitionMeta: pm,
			Id:            201,
			Name:          "t1",
			IsBaseIndex:   true,
			TabletMetas:   btree.NewMap[int64, *TabletMeta](degree),
			ReplicaMetas:  btree.NewMap[int64, *ReplicaMeta](degree),
		}
		pm.IndexIdMap[201] = im
		pm.IndexNameMap["t1"] = im
		tm.PartitionIdMap[101] = pm
		tm.PartitionRangeMap["[1, 100)"] = pm
		m.Tables[tid] = tm
		m.TableName2IdMap["t1"] = tid
	}
	return &ThriftMeta{meta: m}, nil
}

func makeRecoveryUpsertBinlog(seq int64, label string) *festruct.TBinlog {
	kind := festruct.TBinlogType_UPSERT
	payload := fmt.Sprintf(
		`{"commitSeq":%d,"txnId":%d,"label":%q,"tableRecords":{"11":{"indexIds":[201],"partitionRecords":[{"partitionId":101,"range":"[1, 100)","version":%d}]}}}`,
		seq, 1000+seq, label, seq,
	)
	return &festruct.TBinlog{
		Type:      &kind,
		CommitSeq: &seq,
		Data:      &payload,
	}
}

func makeRecoveryUpsertBinlogWithToken(seq int64, label string) *festruct.TBinlog {
	kind := festruct.TBinlogType_UPSERT
	payload := fmt.Sprintf(
		`{"commitSeq":%d,"txnId":%d,"label":%q,"tableRecords":{"11":{"indexIds":[201],"partitionRecords":[{"partitionId":101,"range":"[1, 100)","version":%d,"ptk":"tok-prev","tk":"tok-cur"}]}}}`,
		seq, 1000+seq, label, seq,
	)
	return &festruct.TBinlog{
		Type:      &kind,
		CommitSeq: &seq,
		Data:      &payload,
	}
}

// realFeLabelAlreadyUsedResp builds a TBeginTxnResult matching Doris 3.0.x FE
// (LabelAlreadyUsedException.java + FrontendServiceImpl.java:1487-1490):
// TxnId is unset, JobStatus is FINISHED/RUNNING/PRECOMMITTED, and ErrorMsgs
// carries "relate to txn [<id>], status [<TXN_STATUS>].".
func realFeLabelAlreadyUsedResp(label string, txnId int64, txnStatus string) *festruct.TBeginTxnResult_ {
	var jobStatus string
	switch txnStatus {
	case "COMMITTED", "VISIBLE":
		jobStatus = "FINISHED"
	case "PRECOMMITTED":
		jobStatus = "PRECOMMITTED"
	default:
		jobStatus = "RUNNING"
	}
	return &festruct.TBeginTxnResult_{
		Status: &tstatus.TStatus{
			StatusCode: tstatus.TStatusCode_LABEL_ALREADY_EXISTS,
			ErrorMsgs: []string{
				fmt.Sprintf("Label [%s] has already been used, relate to txn [%d], status [%s].", label, txnId, txnStatus),
			},
		},
		JobStatus: &jobStatus,
	}
}

var showTransactionByLabelQuery = regexp.MustCompile("^SHOW TRANSACTION FROM `[^`]*` WHERE label = '([^']+)'$")

type fakeLabelMysql struct {
	listener net.Listener
	lookup   func(label string) (txnId int64, status string, found bool)

	mu      sync.Mutex
	queried map[string]int
	conns   []net.Conn
}

func newFakeLabelMysql(t *testing.T, lookup func(label string) (int64, string, bool)) *fakeLabelMysql {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	m := &fakeLabelMysql{
		listener: listener,
		lookup:   lookup,
		queried:  map[string]int{},
	}
	t.Cleanup(func() {
		_ = listener.Close()
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, conn := range m.conns {
			_ = conn.Close()
		}
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			m.mu.Lock()
			m.conns = append(m.conns, conn)
			m.mu.Unlock()
			go m.serve(conn)
		}
	}()
	return m
}

func (m *fakeLabelMysql) hostPort() (string, string) {
	host, port, err := net.SplitHostPort(m.listener.Addr().String())
	if err != nil {
		panic(err)
	}
	return host, port
}

func (m *fakeLabelMysql) queryCount(label string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.queried[label]
}

func (m *fakeLabelMysql) serve(conn net.Conn) {
	defer conn.Close()
	okPacket := []byte{0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00}
	eofPacket := []byte{0xfe, 0x00, 0x00, 0x02, 0x00}

	handshake := []byte{10}
	handshake = append(handshake, "5.7.99-fake\x00"...)
	handshake = append(handshake, 1, 0, 0, 0)
	handshake = append(handshake, "abcdefgh"...)
	handshake = append(handshake, 0)
	handshake = append(handshake, 0x00, 0x82)
	handshake = append(handshake, 33, 0x02, 0x00)
	handshake = append(handshake, 0x08, 0x00)
	handshake = append(handshake, 21)
	handshake = append(handshake, make([]byte, 10)...)
	handshake = append(handshake, "ijklmnopqrst\x00"...)
	handshake = append(handshake, "mysql_native_password\x00"...)
	if writeMysqlPacket(conn, 0, handshake) != nil {
		return
	}
	if _, err := readMysqlPacket(conn); err != nil {
		return
	}
	if writeMysqlPacket(conn, 2, okPacket) != nil {
		return
	}

	for {
		command, err := readMysqlPacket(conn)
		if err != nil || len(command) == 0 {
			return
		}
		switch command[0] {
		case 0x01:
			return
		case 0x03:
			matches := showTransactionByLabelQuery.FindStringSubmatch(string(command[1:]))
			if matches == nil {
				message := "fake label mysql: unexpected query " + string(command[1:])
				if writeMysqlPacket(conn, 1, append([]byte{0xff, 0x28, 0x04, '#', '4', '2', '0', '0', '0'}, message...)) != nil {
					return
				}
				continue
			}
			label := matches[1]
			m.mu.Lock()
			m.queried[label]++
			m.mu.Unlock()

			txnId, status, found := m.lookup(label)
			packets := [][]byte{
				{2},
				mysqlColumn("TransactionId"), mysqlColumn("TransactionStatus"),
				eofPacket,
			}
			if found {
				packets = append(packets, append(mysqlString(strconv.FormatInt(txnId, 10)), mysqlString(status)...))
			}
			packets = append(packets, eofPacket)
			for i, packet := range packets {
				if writeMysqlPacket(conn, byte(i+1), packet) != nil {
					return
				}
			}
		default:
			if writeMysqlPacket(conn, 1, okPacket) != nil {
				return
			}
		}
	}
}

func TestPipelineRollbackPrefixConfirmation(t *testing.T) {
	t.Run("both_rolled_back", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		head := &TxnContext{CommitSeq: 101, TxnId: 701}
		tail := &TxnContext{CommitSeq: 102, TxnId: 702}
		reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{head, tail},
			CommitableTxn:  head,
		})

		stub := &recoveryStubRPC{}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		err := j.pipelineSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{701, 702}, stub.rolledBack)
		require.Equal(t, []int64{100}, stub.gotBinlogPrev)
		p := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(100), p.PrevCommitSeq)
		require.Equal(t, int64(100), p.CommitSeq)
		require.Equal(t, Done, p.SubSyncState)
	})

	t.Run("executeRollbackPipeline_clears_InMemoryData_on_Done", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		head := &TxnContext{CommitSeq: 101, TxnId: 701}
		reloadRecoveryProgress(t, db).NextSubCheckpoint(RollbackPipeline, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{head},
		})
		stub := &recoveryStubRPC{}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		require.NoError(t, j.executeRollbackPipeline())
		require.Equal(t, Done, j.progress.SubSyncState)
		require.Nil(t, j.progress.InMemoryData, "executeRollbackPipeline must clear stale InMemoryData when reaching Done")
	})

	for _, tc := range []struct {
		name string
		msg  string
	}{
		{"head_already_committed", "transaction [701] is already COMMITTED"},
		{"head_already_visible", "transaction [701] is already VISIBLE"},
		{"head_already_visible_lowercase", "transaction [701] is already visible, could not abort"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newRecoveryTestDB(t, TableSync, 100)
			head := &TxnContext{CommitSeq: 101, TxnId: 701}
			tail := &TxnContext{CommitSeq: 102, TxnId: 702}
			reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
				RunningTxnList: []*TxnContext{head, tail},
				CommitableTxn:  head,
			})

			stub := &recoveryStubRPC{
				rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
					if txnId == 701 {
						return &festruct.TRollbackTxnResult_{
							Status: &tstatus.TStatus{
								StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
								ErrorMsgs:  []string{tc.msg},
							},
						}, nil
					}
					return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				db:       db,
				progress: reloadRecoveryProgress(t, db),
				factory:  &Factory{IRpcFactory: stub},
			}
			defer func() {
				if j.pipelineCtx != nil {
					j.resetPipeline()
				}
			}()

			err := j.pipelineSync()
			require.ErrorIs(t, err, errRecoveryCursorCaptured)
			require.Equal(t, []int64{701, 702}, stub.rolledBack)
			require.Equal(t, []int64{101}, stub.gotBinlogPrev, "must resume after confirmed head 101")
			p := reloadRecoveryProgress(t, db)
			require.Equal(t, int64(101), p.PrevCommitSeq)
			require.Equal(t, int64(101), p.CommitSeq)
			require.Equal(t, int64(701), p.PrevTxnId)
			require.Equal(t, Done, p.SubSyncState)
		})
	}

	t.Run("multi_head_prefix_committed", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		t1 := &TxnContext{CommitSeq: 101, TxnId: 701}
		t2 := &TxnContext{CommitSeq: 102, TxnId: 702}
		t3 := &TxnContext{CommitSeq: 103, TxnId: 703}
		reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{t1, t2, t3},
			CommitableTxn:  t1,
		})

		stub := &recoveryStubRPC{
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				switch txnId {
				case 701:
					return &festruct.TRollbackTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{"transaction [701] is already VISIBLE"},
						},
					}, nil
				case 702:
					return &festruct.TRollbackTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{"transaction [702] is already COMMITTED"},
						},
					}, nil
				default:
					return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
				}
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		err := j.pipelineSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{701, 702, 703}, stub.rolledBack)
		require.Equal(t, []int64{102}, stub.gotBinlogPrev)
		p := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(102), p.PrevCommitSeq)
		require.Equal(t, int64(102), p.CommitSeq)
		require.Equal(t, int64(702), p.PrevTxnId)
	})

	t.Run("out_of_order_committed_after_uncommitted_fails_explicitly", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		head := &TxnContext{CommitSeq: 101, TxnId: 701}
		tail := &TxnContext{CommitSeq: 102, TxnId: 702}
		reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{head, tail},
			CommitableTxn:  head,
		})

		stub := &recoveryStubRPC{
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				if txnId == 702 {
					return &festruct.TRollbackTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{"transaction [702] is already COMMITTED"},
						},
					}, nil
				}
				return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		err := j.pipelineSync()
		require.Error(t, err)
		require.Contains(t, err.Error(), "out-of-order")
		require.Empty(t, stub.gotBinlogPrev)

		p := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(100), p.PrevCommitSeq, "must not advance past uncommitted head 101")
		require.Equal(t, int64(100), p.CommitSeq, "must not apply out-of-order tail 102")
		require.Equal(t, RollbackPipeline, p.SubSyncState, "must remain in RollbackPipeline for protection")
	})

	t.Run("persists_confirmed_head_and_remaining_uncommitted_list_across_retry", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		head := &TxnContext{CommitSeq: 101, TxnId: 701}
		tail := &TxnContext{CommitSeq: 102, TxnId: 702}
		reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{head, tail},
			CommitableTxn:  head,
		})

		var failTailOnce atomic.Bool
		failTailOnce.Store(true)
		stub := &recoveryStubRPC{
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				if txnId == 701 {
					return &festruct.TRollbackTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{"transaction [701] is already COMMITTED"},
						},
					}, nil
				}
				if txnId == 702 && failTailOnce.CompareAndSwap(true, false) {
					return nil, errors.New("transient rollback error on 702")
				}
				return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}

		// Tick 1: 701 confirmed and persisted, 702 fails
		j1 := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		err := j1.pipelineSync()
		require.Error(t, err)
		require.Contains(t, err.Error(), "transient rollback error on 702")

		pMid := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(101), pMid.PrevCommitSeq)
		require.Equal(t, int64(101), pMid.CommitSeq)
		require.Equal(t, int64(701), pMid.PrevTxnId)
		require.Equal(t, RollbackPipeline, pMid.SubSyncState)

		var remaining PipelineInMemoryData
		require.NoError(t, json.Unmarshal([]byte(pMid.PersistData), &remaining))
		require.Len(t, remaining.RunningTxnList, 1)
		require.Equal(t, int64(702), remaining.RunningTxnList[0].TxnId)

		// Tick 2 after restart: only 702 is rolled back, 701 is not probed again
		j2 := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j2.pipelineCtx != nil {
				j2.resetPipeline()
			}
		}()
		err = j2.pipelineSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{701, 702, 702}, stub.rolledBack)
		require.Equal(t, []int64{101}, stub.gotBinlogPrev)
	})
}

func TestIsTxnCommittedAndAbortedCaseInsensitive(t *testing.T) {
	committedMsgs := []string{
		"transaction [701] is already COMMITTED",
		"transaction [701] is already committed",
		"transaction [701] is already VISIBLE",
		"transaction [701] is already visible, could not abort",
	}
	for _, msg := range committedMsgs {
		st := &tstatus.TStatus{StatusCode: tstatus.TStatusCode_INTERNAL_ERROR, ErrorMsgs: []string{msg}}
		require.True(t, isTxnCommitted(st), "expected committed for %q", msg)
	}

	nonCommittedMsgs := []string{
		"transaction [701] is already aborted",
		"transaction [701] is already ABORTED",
		"transaction [701] not found",
	}
	for _, msg := range nonCommittedMsgs {
		st := &tstatus.TStatus{StatusCode: tstatus.TStatusCode_INTERNAL_ERROR, ErrorMsgs: []string{msg}}
		require.False(t, isTxnCommitted(st), "did not expect committed for %q", msg)
	}

	require.True(t, isTxnAborted(&tstatus.TStatus{ErrorMsgs: []string{"transaction [701] is already aborted"}}))
	require.True(t, isTxnAborted(&tstatus.TStatus{ErrorMsgs: []string{"transaction [701] is already ABORTED"}}))
}

func TestCommitTxnRecognizesAlreadyCommittedAndVisible(t *testing.T) {
	for _, msg := range []string{
		"transaction [701] is already COMMITTED",
		"transaction [701] is already VISIBLE",
	} {
		t.Run("pipeline_"+msg, func(t *testing.T) {
			db := newRecoveryTestDB(t, TableSync, 100)
			stub := &recoveryStubRPC{
				commitFn: func(txnId int64) (*festruct.TCommitTxnResult_, error) {
					return &festruct.TCommitTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{msg},
						},
					}, nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				db:       db,
				progress: reloadRecoveryProgress(t, db),
				factory:  &Factory{IRpcFactory: stub},
			}
			ctx := &TxnContext{CommitSeq: 101, TxnId: 701, DestTableIds: []int64{21}}
			resync, err := j.commitTxn(ctx)
			require.NoError(t, err)
			require.Nil(t, resync)
			require.Equal(t, int64(101), j.progress.CommitSeq)
			require.Equal(t, int64(701), j.progress.PrevTxnId)
			require.Empty(t, stub.rolledBack)
		})

		t.Run("serial_"+msg, func(t *testing.T) {
			db := newRecoveryTestDB(t, TableSync, 100)
			p := reloadRecoveryProgress(t, db)
			p.StartHandle(101)
			p.NextSubCheckpoint(CommitTransaction, map[string]any{
				"commit_seq":     int64(101),
				"txn_id":         int64(701),
				"dest_table_ids": []int64{21},
				"label":          "lbl-101",
			})

			stub := &recoveryStubRPC{
				commitFn: func(txnId int64) (*festruct.TCommitTxnResult_, error) {
					return &festruct.TCommitTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{msg},
						},
					}, nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				db:       db,
				progress: reloadRecoveryProgress(t, db),
				factory:  &Factory{IRpcFactory: stub},
				ctx:      context.Background(),
			}
			require.NoError(t, j.handleUpsert(nil))
			saved := reloadRecoveryProgress(t, db)
			require.Equal(t, Done, saved.SubSyncState)
			require.Equal(t, int64(101), saved.PrevCommitSeq)
			require.Equal(t, int64(101), saved.CommitSeq)
			require.Equal(t, int64(701), saved.PrevTxnId)
			require.Empty(t, stub.rolledBack)
		})
	}
}

func TestDeterministicLabelAndLabelAlreadyExists(t *testing.T) {
	labelPattern := regexp.MustCompile(`^[-_A-Za-z0-9:]{1,128}$`)

	t.Run("deterministic_newLabel_db_and_table", func(t *testing.T) {
		jDB := &Job{
			SyncType: DBSync,
			Src:      base.Spec{DbId: 10},
			Dest:     base.Spec{DbId: 20},
			progress: &JobProgress{SyncId: 1700000001},
		}
		l1 := jDB.newLabel(101)
		l2 := jDB.newLabel(101)
		require.Equal(t, l1, l2, "DBSync label must be deterministic across retries")
		require.Regexp(t, labelPattern, l1)
		require.NotEqual(t, l1, jDB.newLabel(102))

		jDB.progress.SyncId = 1700000002
		require.NotEqual(t, l1, jDB.newLabel(101), "label must change across SyncId epochs")

		jTbl := &Job{
			SyncType: TableSync,
			Src:      base.Spec{DbId: 10, TableId: 11},
			Dest:     base.Spec{DbId: 20, TableId: 21},
			progress: &JobProgress{SyncId: 1700000001},
		}
		t1 := jTbl.newLabel(101)
		t2 := jTbl.newLabel(101)
		require.Equal(t, t1, t2, "TableSync label must be deterministic across retries")
		require.Regexp(t, labelPattern, t1)
		require.NotEqual(t, l1, t1)
	})

	t.Run("pipeline_label_already_exists_committed_advances_and_continues", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		var committedTxnIds []int64
		var batchServed atomic.Bool
		stub := &recoveryStubRPC{
			getBinlogFn: func(prev int64) (*festruct.TGetBinlogResult_, error) {
				if batchServed.CompareAndSwap(false, true) {
					dummySeq := int64(103)
					dummyKind := festruct.TBinlogType_DUMMY
					dummyData := `{}`
					return &festruct.TGetBinlogResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
						Binlogs: []*festruct.TBinlog{
							makeRecoveryUpsertBinlog(101, "src-lbl-101"),
							makeRecoveryUpsertBinlog(102, "src-lbl-102"),
							{Type: &dummyKind, CommitSeq: &dummySeq, Data: &dummyData},
						},
					}, nil
				}
				return nil, errRecoveryCursorCaptured
			},
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				if regexp.MustCompile(`:101$`).MatchString(label) {
					return realFeLabelAlreadyUsedResp(label, 701, "VISIBLE"), nil
				}
				txnId := int64(702)
				dbId := int64(2)
				return &festruct.TBeginTxnResult_{
					Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					TxnId:  &txnId,
					DbId:   &dbId,
				}, nil
			},
			commitFn: func(txnId int64) (*festruct.TCommitTxnResult_, error) {
				committedTxnIds = append(committedTxnIds, txnId)
				return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}

		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		j := &Job{
			Name:               "rec_job",
			SyncType:           TableSync,
			Src:                base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:               base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:                 db,
			progress:           reloadRecoveryProgress(t, db),
			concurrencyManager: rpc.NewConcurrencyManager(),
			ctx:                cancelCtx,
			factory: &Factory{
				IRpcFactory:       stub,
				ThriftMetaFactory: &recoveryStubThriftMetaFactory{},
			},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		err := j.pipelineSync()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []int64{702}, committedTxnIds, "101 already visible must be skipped while 102 commits normally without TxnLink deadlock")
		p := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(102), p.PrevCommitSeq)
		require.Equal(t, int64(103), p.CommitSeq)
		require.Equal(t, int64(702), p.PrevTxnId)
	})

	t.Run("pipeline_label_already_exists_prepare_rolls_back_orphan_on_deterministic_label", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		var firstAttempt atomic.Bool
		firstAttempt.Store(true)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				if firstAttempt.CompareAndSwap(true, false) {
					return realFeLabelAlreadyUsedResp(label, 701, "PREPARE"), nil
				}
				txnId := int64(702)
				dbId := int64(2)
				return &festruct.TBeginTxnResult_{
					Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					TxnId:  &txnId,
					DbId:   &dbId,
				}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

		// First attempt hits orphan PREPARE (e.g. after FE master failover lost request_id):
		// rolls back 701 and returns a retryable error instead of stalling until FE timeout.
		err := j.beginTxn(&TxnContext{CommitSeq: 101, DestTableIds: []int64{21}})
		require.Error(t, err)
		require.NotErrorIs(t, err, errTxnAlreadyCommitted)
		require.Contains(t, err.Error(), "orphan PREPARE")
		require.Equal(t, []int64{701}, stub.rolledBack)
		require.Equal(t, int64(100), reloadRecoveryProgress(t, db).PrevCommitSeq)

		// Second attempt succeeds cleanly with fresh txn 702.
		ctx2 := &TxnContext{CommitSeq: 101, DestTableIds: []int64{21}}
		require.NoError(t, j.beginTxn(ctx2))
		require.Equal(t, int64(702), ctx2.TxnId)
	})

	t.Run("pipeline_label_already_exists_orphan_prepare_committed_during_rollback_advances", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 701, "PREPARE"), nil
			},
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				return &festruct.TRollbackTxnResult_{
					Status: &tstatus.TStatus{
						StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
						ErrorMsgs:  []string{fmt.Sprintf("transaction [%d] is already COMMITTED", txnId)},
					},
				}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

		linkCh := make(chan any, 1)
		ctx := &TxnContext{
			CommitSeq:    101,
			DestTableIds: []int64{21},
			Link:         TxnLink{Prev: j.pipelineCtx.NextTxnLink, Next: linkCh},
		}
		err := j.beginTxn(ctx)
		require.ErrorIs(t, err, errTxnAlreadyCommitted)
		require.Equal(t, []int64{701}, stub.rolledBack)
		saved := reloadRecoveryProgress(t, db)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Equal(t, int64(701), saved.PrevTxnId)
	})

	t.Run("pipeline_label_already_exists_prepare_reuse_binlog_label_does_not_rollback", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 701, "PREPARE"), nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			Extra:    JobExtra{ReuseBinlogLabel: true},
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

		err := j.beginTxn(&TxnContext{CommitSeq: 101, Label: "external-lbl-101", DestTableIds: []int64{21}})
		require.Error(t, err)
		require.NotErrorIs(t, err, errTxnAlreadyCommitted)
		require.Contains(t, err.Error(), "PREPARE")
		require.Empty(t, stub.rolledBack, "must not rollback PREPARE txn when ReuseBinlogLabel is enabled")
		require.Equal(t, int64(100), reloadRecoveryProgress(t, db).PrevCommitSeq)
	})

	t.Run("pipeline_label_already_exists_precommitted_returns_error_without_rollback", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 701, "PRECOMMITTED"), nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

		err := j.beginTxn(&TxnContext{CommitSeq: 101, DestTableIds: []int64{21}})
		require.Error(t, err)
		require.Contains(t, err.Error(), "PRECOMMITTED")
		require.Empty(t, stub.rolledBack, "must not rollback PRECOMMITTED txn")
	})

	t.Run("pipeline_label_already_exists_with_running_txns_rejects_out_of_order", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 702, "COMMITTED"), nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		j.initializePipelineContext()
		defer j.resetPipeline()
		j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{{CommitSeq: 101, TxnId: 701}},
		})

		err := j.beginTxn(&TxnContext{CommitSeq: 102, DestTableIds: []int64{21}})
		require.Error(t, err)
		require.NotErrorIs(t, err, errTxnAlreadyCommitted)
		require.Contains(t, err.Error(), "earlier pipeline txns are still running")
		require.Equal(t, int64(100), reloadRecoveryProgress(t, db).PrevCommitSeq)
	})

	t.Run("serial_label_already_exists_committed_advances", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		p := reloadRecoveryProgress(t, db)
		p.StartHandle(101)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 701, "COMMITTED"), nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: p,
			factory:  &Factory{IRpcFactory: stub},
		}

		require.NoError(t, j.handleUpsert(makeRecoveryUpsertBinlog(101, "src-lbl-101")))
		saved := reloadRecoveryProgress(t, db)
		require.Equal(t, Done, saved.SubSyncState)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Equal(t, int64(101), saved.CommitSeq)
		require.Equal(t, int64(701), saved.PrevTxnId)
	})

	t.Run("serial_label_already_exists_orphan_prepare_rolls_back", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		p := reloadRecoveryProgress(t, db)
		p.StartHandle(101)
		stub := &recoveryStubRPC{
			beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
				return realFeLabelAlreadyUsedResp(label, 701, "PREPARE"), nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
			Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
			db:       db,
			progress: p,
			factory:  &Factory{IRpcFactory: stub},
		}

		err := j.handleUpsert(makeRecoveryUpsertBinlog(101, "src-lbl-101"))
		require.Error(t, err)
		require.Contains(t, err.Error(), "orphan PREPARE")
		require.Equal(t, []int64{701}, stub.rolledBack)
		require.Equal(t, int64(100), reloadRecoveryProgress(t, db).PrevCommitSeq)
	})

	t.Run("resolveExistingLabelTxn_queries_show_transaction_for_coarse_finished_and_empty_job_status", func(t *testing.T) {
		label := "ccrj:table:1:1_11:2_21:101"
		fakeSQL := newFakeLabelMysql(t, func(qLabel string) (int64, string, bool) {
			if qLabel == label {
				return 777, "VISIBLE", true
			}
			return -1, "", false
		})
		host, port := fakeSQL.hostPort()

		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Dest: base.Spec{
				Frontend: base.Frontend{Host: host, Port: port},
				User:     "root",
				Database: "dest_db",
			},
		}

		// Case 1: Cloud-style FINISHED without txnId or status [...] -> queries SHOW TRANSACTION.
		finished := "FINISHED"
		respCloudFinished := &festruct.TBeginTxnResult_{
			Status: &tstatus.TStatus{
				StatusCode: tstatus.TStatusCode_LABEL_ALREADY_EXISTS,
				ErrorMsgs:  []string{fmt.Sprintf("Label [%s] has already been used.", label)},
			},
			JobStatus: &finished,
		}
		txnId, status, committed, err := j.resolveExistingLabelTxn(label, respCloudFinished)
		require.NoError(t, err)
		require.True(t, committed)
		require.Equal(t, int64(777), txnId)
		require.Equal(t, "VISIBLE", status)
		require.Equal(t, 1, fakeSQL.queryCount(label))

		// Case 2: FINISHED with txnId in ErrorMsgs but no status [...] -> still queries SHOW TRANSACTION.
		respFinishedNoExactStatus := &festruct.TBeginTxnResult_{
			Status: &tstatus.TStatus{
				StatusCode: tstatus.TStatusCode_LABEL_ALREADY_EXISTS,
				ErrorMsgs:  []string{fmt.Sprintf("Label [%s] has already been used, relate to txn [777].", label)},
			},
			JobStatus: &finished,
		}
		txnId, status, committed, err = j.resolveExistingLabelTxn(label, respFinishedNoExactStatus)
		require.NoError(t, err)
		require.True(t, committed)
		require.Equal(t, int64(777), txnId)
		require.Equal(t, "VISIBLE", status)
		require.Equal(t, 2, fakeSQL.queryCount(label))

		// Case 3: Empty / unset JobStatus -> queries SHOW TRANSACTION to resolve txnId and status.
		respEmptyJobStatus := &festruct.TBeginTxnResult_{
			Status: &tstatus.TStatus{
				StatusCode: tstatus.TStatusCode_LABEL_ALREADY_EXISTS,
				ErrorMsgs:  []string{fmt.Sprintf("Label [%s] has already been used.", label)},
			},
		}
		txnId, status, committed, err = j.resolveExistingLabelTxn(label, respEmptyJobStatus)
		require.NoError(t, err)
		require.True(t, committed)
		require.Equal(t, int64(777), txnId)
		require.Equal(t, "VISIBLE", status)
		require.Equal(t, 3, fakeSQL.queryCount(label))

		// Case 4: Full local FE response (FINISHED + relate to txn [777], status [COMMITTED].) -> no extra SQL query needed.
		txnId, status, committed, err = j.resolveExistingLabelTxn(label, realFeLabelAlreadyUsedResp(label, 777, "COMMITTED"))
		require.NoError(t, err)
		require.True(t, committed)
		require.Equal(t, int64(777), txnId)
		require.Equal(t, "COMMITTED", status)
		require.Equal(t, 3, fakeSQL.queryCount(label))
	})

	t.Run("resolveExistingLabelTxn_empty_job_status_prepare_not_treated_as_committed", func(t *testing.T) {
		label := "ccrj:table:1:1_11:2_21:102"
		fakeSQL := newFakeLabelMysql(t, func(qLabel string) (int64, string, bool) {
			if qLabel == label {
				return 778, "PREPARE", true
			}
			return -1, "", false
		})
		host, port := fakeSQL.hostPort()

		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			Dest: base.Spec{
				Frontend: base.Frontend{Host: host, Port: port},
				User:     "root",
				Database: "dest_db",
			},
		}
		respEmpty := &festruct.TBeginTxnResult_{
			Status: &tstatus.TStatus{
				StatusCode: tstatus.TStatusCode_LABEL_ALREADY_EXISTS,
				ErrorMsgs:  []string{fmt.Sprintf("Label [%s] has already been used.", label)},
			},
		}
		txnId, status, committed, err := j.resolveExistingLabelTxn(label, respEmpty)
		require.NoError(t, err)
		require.False(t, committed)
		require.Equal(t, int64(778), txnId)
		require.Equal(t, "PREPARE", status)
		require.Equal(t, 1, fakeSQL.queryCount(label))
	})

	t.Run("txn_insert_duplicated_request_missing_sub_txn_ids_rolls_back", func(t *testing.T) {
		// Doris FE FrontendServiceImpl.beginTxn catches DuplicatedRequestException
		// and sets only txnId (leaving SubTxnIds empty). Both pipeline and serial
		// paths must detect the missing SubTxnIds, roll back the orphan PREPARE txn,
		// and fail for a clean retry instead of ingesting with an empty stidMap.
		t.Run("pipeline", func(t *testing.T) {
			db := newRecoveryTestDB(t, TableSync, 100)
			stub := &recoveryStubRPC{
				beginTxnInsertFn: func(label string, stidNum int64) (*festruct.TBeginTxnResult_, error) {
					txnId := int64(801)
					return &festruct.TBeginTxnResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
						TxnId:  &txnId,
						// SubTxnIds intentionally nil (FE DuplicatedRequestException behavior)
					}, nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
				Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
				db:       db,
				progress: reloadRecoveryProgress(t, db),
				factory:  &Factory{IRpcFactory: stub},
			}
			j.initializePipelineContext()
			defer j.resetPipeline()
			j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

			ctx := &TxnContext{
				CommitSeq:    101,
				IsTxnInsert:  true,
				SourceStids:  []int64{1001, 1002},
				DestTableIds: []int64{21},
			}
			err := j.beginTxn(ctx)
			require.Error(t, err)
			require.Contains(t, err.Error(), "sub txn ids")
			require.Equal(t, []int64{801}, stub.rolledBack)
			require.Empty(t, j.progress.InMemoryData.(*PipelineInMemoryData).RunningTxnList)
		})

		t.Run("serial", func(t *testing.T) {
			origTxnInsert := featureTxnInsert
			featureTxnInsert = true
			t.Cleanup(func() { featureTxnInsert = origTxnInsert })

			db := newRecoveryTestDB(t, TableSync, 100)
			p := reloadRecoveryProgress(t, db)
			p.StartHandle(101)
			stub := &recoveryStubRPC{
				beginTxnInsertFn: func(label string, stidNum int64) (*festruct.TBeginTxnResult_, error) {
					txnId := int64(802)
					return &festruct.TBeginTxnResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
						TxnId:  &txnId,
					}, nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
				Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
				db:       db,
				progress: p,
				factory:  &Factory{IRpcFactory: stub},
			}
			kind := festruct.TBinlogType_UPSERT
			seq := int64(101)
			payload := `{"commitSeq":101,"txnId":1101,"label":"src-lbl-101","stids":[1001,1002],"tableRecords":{"11":{"indexIds":[201],"partitionRecords":[{"partitionId":101,"range":"[1, 100)","version":101,"stid":1001}]}}}`
			err := j.handleUpsert(&festruct.TBinlog{Type: &kind, CommitSeq: &seq, Data: &payload})
			require.Error(t, err)
			require.Contains(t, err.Error(), "sub txn ids")
			require.Equal(t, []int64{802}, stub.rolledBack)
		})
	})

	t.Run("label_already_exists_with_resync_not_continuous_partitions_enabled", func(t *testing.T) {
		t.Run("pipeline_single_table_plans_whole_table_resync_and_clears_in_memory_data", func(t *testing.T) {
			withFlag(t, resyncNotContinuousPartitions, true)
			db := newRecoveryTestDB(t, TableSync, 100)
			stub := &recoveryStubRPC{
				beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
					return realFeLabelAlreadyUsedResp(label, 701, "VISIBLE"), nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
				Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
				db:       db,
				progress: reloadRecoveryProgress(t, db),
				factory:  &Factory{IRpcFactory: stub},
			}
			j.initializePipelineContext()
			defer j.resetPipeline()
			j.progress.NextSubVolatile(LaunchTransaction, &PipelineInMemoryData{})

			linkCh := make(chan any, 1)
			ctx := &TxnContext{
				CommitSeq:    101,
				DestTableIds: []int64{21},
				TableRecords: []*record.TableRecord{{
					Id: 11,
					PartitionRecords: []record.PartitionRecord{{
						Id:        101,
						Version:   101,
						PrevToken: "tok-prev",
						Token:     "tok-cur",
					}},
				}},
				Link: TxnLink{Prev: j.pipelineCtx.NextTxnLink, Next: linkCh},
			}

			err := j.beginTxn(ctx)
			require.ErrorIs(t, err, errTxnAlreadyCommitted)
			require.Equal(t, Done, j.progress.SubSyncState)
			require.Nil(t, j.progress.InMemoryData)

			saved := reloadRecoveryProgress(t, db)
			require.Equal(t, Done, saved.SubSyncState)
			require.Equal(t, int64(101), saved.PrevCommitSeq)
			require.Equal(t, int64(701), saved.PrevTxnId)
			require.NotNil(t, saved.CcrResync)
			require.Equal(t, int64(11), saved.CcrResync.TableId)
			require.True(t, saved.CcrResync.WholeTable)
			require.Empty(t, saved.CcrResync.FullSyncInfo)
		})

		t.Run("serial_single_table_plans_whole_table_resync", func(t *testing.T) {
			withFlag(t, resyncNotContinuousPartitions, true)
			db := newRecoveryTestDB(t, TableSync, 100)
			p := reloadRecoveryProgress(t, db)
			p.StartHandle(101)
			stub := &recoveryStubRPC{
				beginFn: func(label string) (*festruct.TBeginTxnResult_, error) {
					return realFeLabelAlreadyUsedResp(label, 701, "COMMITTED"), nil
				},
			}
			j := &Job{
				Name:     "rec_job",
				SyncType: TableSync,
				Src:      base.Spec{DbId: 1, TableId: 11, Table: "t1"},
				Dest:     base.Spec{DbId: 2, TableId: 21, Table: "t1"},
				db:       db,
				progress: p,
				factory:  &Factory{IRpcFactory: stub},
			}

			require.NoError(t, j.handleUpsert(makeRecoveryUpsertBinlogWithToken(101, "src-lbl-101")))
			saved := reloadRecoveryProgress(t, db)
			require.Equal(t, Done, saved.SubSyncState)
			require.Equal(t, int64(101), saved.PrevCommitSeq)
			require.Equal(t, int64(701), saved.PrevTxnId)
			require.NotNil(t, saved.CcrResync)
			require.Equal(t, int64(11), saved.CcrResync.TableId)
			require.True(t, saved.CcrResync.WholeTable)
		})

		t.Run("multi_table_with_tokens_plans_full_sync_and_no_token_or_txn_insert_plans_nil", func(t *testing.T) {
			withFlag(t, resyncNotContinuousPartitions, true)
			j := &Job{SyncType: DBSync}

			twoTables := []*record.TableRecord{
				{Id: 11, PartitionRecords: []record.PartitionRecord{{Id: 101, PrevToken: "p1", Token: "c1"}}},
				{Id: 12, PartitionRecords: []record.PartitionRecord{{Id: 102, PrevToken: "p2", Token: "c2"}}},
			}
			resync := j.planCcrUnknownResultResyncFromTableRecords(101, 701, "test", false, twoTables)
			require.NotNil(t, resync)
			require.NotEmpty(t, resync.FullSyncInfo)

			// txn_insert is not tracked by FE
			require.Nil(t, j.planCcrUnknownResultResyncFromTableRecords(101, 701, "test", true, twoTables))

			// partitions without tokens need no resync
			noTokens := []*record.TableRecord{
				{Id: 11, PartitionRecords: []record.PartitionRecord{{Id: 101}}},
			}
			require.Nil(t, j.planCcrUnknownResultResyncFromTableRecords(101, 701, "test", false, noTokens))

			// flag disabled -> nil
			withFlag(t, resyncNotContinuousPartitions, false)
			require.Nil(t, j.planCcrUnknownResultResyncFromTableRecords(101, 701, "test", false, twoTables))
		})
	})
}

func TestBidirectionalModeSwitchRecovery(t *testing.T) {
	origPipeline := featurePipelineCommit
	t.Cleanup(func() { featurePipelineCommit = origPipeline })

	t.Run("pipeline_to_serial_runs_rollback_pipeline_first", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		reloadRecoveryProgress(t, db).NextSubCheckpoint(CommitPipelineTransaction, &PipelineInMemoryData{
			RunningTxnList: []*TxnContext{
				{CommitSeq: 101, TxnId: 701},
				{CommitSeq: 102, TxnId: 702},
			},
			CommitableTxn: &TxnContext{CommitSeq: 101, TxnId: 701},
		})

		featurePipelineCommit = false
		stub := &recoveryStubRPC{
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				if txnId == 701 {
					return &festruct.TRollbackTxnResult_{
						Status: &tstatus.TStatus{
							StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
							ErrorMsgs:  []string{"transaction [701] is already COMMITTED"},
						},
					}, nil
				}
				return &festruct.TRollbackTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}

		// Tick 1: recovers pipeline state (confirms 701, rolls back 702, moves to Done)
		require.NoError(t, j.incrementalSync())
		require.Equal(t, []int64{701, 702}, stub.rolledBack)
		saved := reloadRecoveryProgress(t, db)
		require.Equal(t, Done, saved.SubSyncState)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Equal(t, int64(101), saved.CommitSeq)
		require.Equal(t, int64(701), saved.PrevTxnId)

		// Tick 2: serial mode resumes from 101
		err := j.incrementalSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{101}, stub.gotBinlogPrev)
	})

	t.Run("serial_to_pipeline_preserves_binlog_upsert_rollback", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		p := reloadRecoveryProgress(t, db)
		p.StartHandle(101)
		p.NextSubCheckpoint(RollbackTransaction, map[string]any{
			"commit_seq":     int64(101),
			"txn_id":         int64(701),
			"dest_table_ids": []int64{21},
			"label":          "lbl-101",
		})

		featurePipelineCommit = true
		stub := &recoveryStubRPC{
			rollbackFn: func(txnId int64) (*festruct.TRollbackTxnResult_, error) {
				require.Equal(t, int64(701), txnId)
				return &festruct.TRollbackTxnResult_{
					Status: &tstatus.TStatus{
						StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
						ErrorMsgs:  []string{"transaction [701] is already VISIBLE"},
					},
				}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		// Tick 1: finishes serial RollbackTransaction via handleUpsert(nil), does NOT erase BinlogUpsert
		require.NoError(t, j.incrementalSync())
		require.Equal(t, []int64{701}, stub.rolledBack)
		saved := reloadRecoveryProgress(t, db)
		require.Equal(t, Done, saved.SubSyncState)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Equal(t, int64(101), saved.CommitSeq)
		require.Equal(t, int64(701), saved.PrevTxnId)

		// Tick 2: enters pipeline mode cleanly from 101
		err := j.incrementalSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{101}, stub.gotBinlogPrev)
	})

	t.Run("serial_to_pipeline_preserves_binlog_upsert_commit", func(t *testing.T) {
		db := newRecoveryTestDB(t, TableSync, 100)
		p := reloadRecoveryProgress(t, db)
		p.StartHandle(101)
		p.NextSubCheckpoint(CommitTransaction, map[string]any{
			"commit_seq":     int64(101),
			"txn_id":         int64(701),
			"dest_table_ids": []int64{21},
			"label":          "lbl-101",
		})

		featurePipelineCommit = true
		var committedTxn int64
		stub := &recoveryStubRPC{
			commitFn: func(txnId int64) (*festruct.TCommitTxnResult_, error) {
				committedTxn = txnId
				return &festruct.TCommitTxnResult_{
					Status: &tstatus.TStatus{
						StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
						ErrorMsgs:  []string{"transaction [701] is already COMMITTED"},
					},
				}, nil
			},
		}
		j := &Job{
			Name:     "rec_job",
			SyncType: TableSync,
			db:       db,
			progress: reloadRecoveryProgress(t, db),
			factory:  &Factory{IRpcFactory: stub},
			ctx:      context.Background(),
		}
		defer func() {
			if j.pipelineCtx != nil {
				j.resetPipeline()
			}
		}()

		require.NoError(t, j.incrementalSync())
		require.Equal(t, int64(701), committedTxn)
		saved := reloadRecoveryProgress(t, db)
		require.Equal(t, Done, saved.SubSyncState)
		require.Equal(t, int64(101), saved.PrevCommitSeq)
		require.Equal(t, int64(701), saved.PrevTxnId)

		err := j.incrementalSync()
		require.ErrorIs(t, err, errRecoveryCursorCaptured)
		require.Equal(t, []int64{101}, stub.gotBinlogPrev)
	})
}

func TestNewJobProgressFromJsonLegacyMissingPrevTxnId(t *testing.T) {
	db := newRecoveryTestDB(t, TableSync, 100)

	// Legacy progress JSON missing prev_txn_id
	legacyJSON := `{"job_name":"rec_job","sync_state":501,"sub_sync_state":{"state":-1,"binlog_type":-1},"prev_commit_seq":100,"commit_seq":100}`
	require.NoError(t, db.UpdateProgress("rec_job", legacyJSON))

	loaded, err := NewJobProgressFromJson("rec_job", db)
	require.NoError(t, err)
	require.Equal(t, int64(-1), loaded.PrevTxnId, "missing prev_txn_id must default to -1")

	// Direct json.Unmarshal must also default missing prev_txn_id to -1
	var direct JobProgress
	require.NoError(t, json.Unmarshal([]byte(legacyJSON), &direct))
	require.Equal(t, int64(-1), direct.PrevTxnId)

	// Explicit prev_txn_id must be preserved
	explicitJSON := `{"job_name":"rec_job","sync_state":501,"sub_sync_state":{"state":-1,"binlog_type":-1},"prev_commit_seq":101,"commit_seq":101,"prev_txn_id":701}`
	require.NoError(t, db.UpdateProgress("rec_job", explicitJSON))
	loadedExplicit, err := NewJobProgressFromJson("rec_job", db)
	require.NoError(t, err)
	require.Equal(t, int64(701), loadedExplicit.PrevTxnId)
}
