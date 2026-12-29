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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	utils "github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type fakeMetaClusterFeRpc struct {
	rpc.IFeRpc

	mu             sync.Mutex
	backendsCalls  int64
	tableMetaCalls int64
	lastTableIds   []int64
	getBackendsFn  func(spec *base.Spec) (*festruct.TGetBackendMetaResult_, error)
	getTableMetaFn func(spec *base.Spec, tableIds []int64) (*festruct.TGetMetaResult_, error)
	onGetBackends  func()
	onGetTableMeta func(tableIds []int64)
}

func (f *fakeMetaClusterFeRpc) GetBackends(spec *base.Spec) (*festruct.TGetBackendMetaResult_, error) {
	if f.onGetBackends != nil {
		f.onGetBackends()
	}
	f.mu.Lock()
	f.backendsCalls++
	fn := f.getBackendsFn
	f.mu.Unlock()
	return fn(spec)
}

func (f *fakeMetaClusterFeRpc) GetTableMeta(spec *base.Spec, tableIds []int64) (*festruct.TGetMetaResult_, error) {
	if f.onGetTableMeta != nil {
		f.onGetTableMeta(tableIds)
	}
	f.mu.Lock()
	f.tableMetaCalls++
	f.lastTableIds = append([]int64(nil), tableIds...)
	fn := f.getTableMetaFn
	f.mu.Unlock()
	return fn(spec, tableIds)
}

func (f *fakeMetaClusterFeRpc) counts() (backendsCalls, tableMetaCalls int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.backendsCalls, f.tableMetaCalls
}

func (f *fakeMetaClusterFeRpc) lastRequestedTableIds() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.lastTableIds...)
}

type fakeMetaRpcFactory struct {
	srcFe    *fakeMetaClusterFeRpc
	dstFe    *fakeMetaClusterFeRpc
	beRpcErr error
}

func (f *fakeMetaRpcFactory) NewFeRpc(spec *base.Spec) (rpc.IFeRpc, error) {
	if spec.Host == "src-fe" {
		return f.srcFe, nil
	}
	return f.dstFe, nil
}

func (f *fakeMetaRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) {
	if f.beRpcErr != nil {
		return nil, f.beRpcErr
	}
	return nil, xerror.New(xerror.BE, "unexpected NewBeRpc")
}

type fakeMetaTestDB struct {
	storage.DB
	mu          sync.Mutex
	jobInfo     map[string]string
	progressMap map[string]string
}

func newFakeMetaTestDB() *fakeMetaTestDB {
	return &fakeMetaTestDB{
		jobInfo:     make(map[string]string),
		progressMap: make(map[string]string),
	}
}

func (db *fakeMetaTestDB) UpdateJob(jobName string, jobInfo string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.jobInfo[jobName] = jobInfo
	return nil
}

func (db *fakeMetaTestDB) UpdateProgress(jobName string, progress string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.progressMap[jobName] = progress
	return nil
}

func (db *fakeMetaTestDB) GetProgress(jobName string) (string, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.progressMap[jobName], nil
}

func buildBackendMetaResp(beId int64, host string) *festruct.TGetBackendMetaResult_ {
	brpc := ttypes.TPort(8060)
	return &festruct.TGetBackendMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Backends: []*ttypes.TBackend{
			{
				Id:       utils.ThriftValueWrapper(beId),
				Host:     host,
				BePort:   9060,
				HttpPort: 8040,
				BrpcPort: &brpc,
			},
		},
	}
}

type testTableTopologyCfg struct {
	tableId        int64
	tableName      string
	hotPartId      int64
	hotPartRange   string
	coldPartCount  int
	indexId        int64
	extraIndexId   int64 // optional rollup index
	extraIndexName string
	tabletIdBase   int64
	backendId      int64
	replicaVersion int64
}

func buildTableMetaResp(dbId int64, cfgs ...testTableTopologyCfg) *festruct.TGetMetaResult_ {
	tables := make([]*festruct.TGetMetaTableMeta, 0, len(cfgs))
	for _, cfg := range cfgs {
		partitions := make([]*festruct.TGetMetaPartitionMeta, 0, 1+cfg.coldPartCount)

		makeIndexes := func(partId int64, tabletBase int64) []*festruct.TGetMetaIndexMeta {
			idxs := []*festruct.TGetMetaIndexMeta{
				{
					Id:   utils.ThriftValueWrapper(cfg.indexId),
					Name: utils.ThriftValueWrapper(cfg.tableName),
					Tablets: []*festruct.TGetMetaTabletMeta{
						{
							Id: utils.ThriftValueWrapper(tabletBase),
							Replicas: []*festruct.TGetMetaReplicaMeta{
								{
									Id:        utils.ThriftValueWrapper(tabletBase*10 + 1),
									BackendId: utils.ThriftValueWrapper(cfg.backendId),
									Version:   utils.ThriftValueWrapper(cfg.replicaVersion),
								},
							},
						},
					},
				},
			}
			if cfg.extraIndexId > 0 {
				idxs = append(idxs, &festruct.TGetMetaIndexMeta{
					Id:   utils.ThriftValueWrapper(cfg.extraIndexId),
					Name: utils.ThriftValueWrapper(cfg.extraIndexName),
					Tablets: []*festruct.TGetMetaTabletMeta{
						{
							Id: utils.ThriftValueWrapper(tabletBase + 100000),
							Replicas: []*festruct.TGetMetaReplicaMeta{
								{
									Id:        utils.ThriftValueWrapper((tabletBase+100000)*10 + 1),
									BackendId: utils.ThriftValueWrapper(cfg.backendId),
									Version:   utils.ThriftValueWrapper(cfg.replicaVersion),
								},
							},
						},
					},
				})
			}
			return idxs
		}

		// Hot partition
		partitions = append(partitions, &festruct.TGetMetaPartitionMeta{
			Id:             utils.ThriftValueWrapper(cfg.hotPartId),
			Name:           utils.ThriftValueWrapper("p_hot"),
			Range:          utils.ThriftValueWrapper(cfg.hotPartRange),
			VisibleVersion: utils.ThriftValueWrapper(cfg.replicaVersion),
			Indexes:        makeIndexes(cfg.hotPartId, cfg.tabletIdBase),
		})

		// Cold partitions
		for i := 0; i < cfg.coldPartCount; i++ {
			coldId := cfg.hotPartId + 1000 + int64(i)
			coldRange := fmt.Sprintf("[types: [INT]; keys: [%d]; ..types: [INT]; keys: [%d]; )", 1000+i*10, 1010+i*10)
			partitions = append(partitions, &festruct.TGetMetaPartitionMeta{
				Id:             utils.ThriftValueWrapper(coldId),
				Name:           utils.ThriftValueWrapper(fmt.Sprintf("p_cold_%d", i)),
				Range:          utils.ThriftValueWrapper(coldRange),
				VisibleVersion: utils.ThriftValueWrapper(int64(1)),
				Indexes:        makeIndexes(coldId, cfg.tabletIdBase+1000+int64(i)),
			})
		}

		tables = append(tables, &festruct.TGetMetaTableMeta{
			Id:         utils.ThriftValueWrapper(cfg.tableId),
			Name:       utils.ThriftValueWrapper(cfg.tableName),
			Partitions: partitions,
		})
	}

	return &festruct.TGetMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		DbMeta: &festruct.TGetMetaDBMeta{
			Id:     utils.ThriftValueWrapper(dbId),
			Tables: tables,
		},
	}
}

func newTestMetaCacheJob(t *testing.T, syncType SyncType, rpcFactory rpc.IRpcFactory, thriftFactory ThriftMetaFactory) *Job {
	t.Helper()
	db := newFakeMetaTestDB()
	if thriftFactory == nil {
		thriftFactory = DefaultThriftMetaFactory
	}
	factory := NewFactory(rpcFactory, NewMetaFactory(), base.NewSpecerFactory(), thriftFactory)
	srcSpec := base.Spec{
		Frontend: base.Frontend{Host: "src-fe", Port: "9030", ThriftPort: "9020"},
		Database: "src_db",
		DbId:     10,
		Table:    "hot_tbl",
		TableId:  1001,
	}
	destSpec := base.Spec{
		Frontend: base.Frontend{Host: "dest-fe", Port: "9030", ThriftPort: "9020"},
		Database: "dest_db",
		DbId:     20,
		Table:    "hot_tbl",
		TableId:  2001,
	}
	j := &Job{
		Name:               "test-issue-79",
		SyncType:           syncType,
		Src:                srcSpec,
		Dest:               destSpec,
		srcMeta:            factory.NewMeta(&srcSpec),
		destMeta:           factory.NewMeta(&destSpec),
		factory:            factory,
		db:                 db,
		progress:           NewJobProgress("test-issue-79", syncType, db),
		concurrencyManager: rpc.NewConcurrencyManager(),
		Extra: JobExtra{
			InterruptCh: make(chan any, 1),
		},
	}
	j.progress.TableMapping = map[int64]int64{1001: 2001, 1002: 2002}
	j.progress.ShadowIndexes = map[int64]int64{}
	return j
}

func makeHotUpsertTxnCtx(commitSeq, txnId, tableId, partId, indexId, version int64, partRange string) *TxnContext {
	return &TxnContext{
		CommitSeq:    commitSeq,
		TxnId:        txnId,
		DestTableIds: []int64{tableId + 1000},
		TableRecords: []*record.TableRecord{
			{
				Id:       tableId,
				IndexIds: []int64{indexId},
				PartitionRecords: []record.PartitionRecord{
					{
						Id:      partId,
						Range:   partRange,
						Version: version,
					},
				},
			},
		},
	}
}

func TestNewThriftMetaParallelRpcAndBackendMapImmutability(t *testing.T) {
	bothStarted := make(chan struct{}, 2)
	release := make(chan struct{})
	var bothEntered atomic.Int32

	waitPeer := func() {
		if bothEntered.Add(1) == 2 {
			close(release)
		}
		bothStarted <- struct{}{}
		select {
		case <-release:
		case <-time.After(3 * time.Second):
			t.Error("GetBackends and GetTableMeta did not execute concurrently")
		}
	}

	feRpc := &fakeMetaClusterFeRpc{
		onGetBackends: waitPeer,
		onGetTableMeta: func(_ []int64) {
			waitPeer()
		},
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(1, "10.0.0.1"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(10, testTableTopologyCfg{
				tableId:        1001,
				tableName:      "hot_tbl",
				hotPartId:      3001,
				hotPartRange:   "[1, 10)",
				indexId:        5001,
				tabletIdBase:   7001,
				backendId:      1,
				replicaVersion: 5,
			}), nil
		},
	}
	rpcFactory := &fakeMetaRpcFactory{srcFe: feRpc, dstFe: feRpc}

	spec := &base.Spec{
		Frontend:    base.Frontend{Host: "src-fe", Port: "9030", ThriftPort: "9020"},
		DbId:        10,
		HostMapping: map[string]string{"10.0.0.1": "198.51.100.1"},
	}

	tm, err := NewThriftMeta(spec, rpcFactory, []int64{1001})
	require.NoError(t, err)

	// Mutating original spec.HostMapping after NewThriftMeta must not race or affect tm.
	spec.HostMapping["10.0.0.1"] = "203.0.113.99"

	// Repeated & concurrent GetBackendMap calls must not mutate tm.meta.Backends in place.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				bm, err := tm.GetBackendMap()
				require.NoError(t, err)
				require.Contains(t, bm, int64(1))
				require.Equal(t, "198.51.100.1", bm[1].Host)
				// Mutating returned copy must not corrupt cached ThriftMeta.
				bm[1].Host = "corrupted-host"
				bm[999] = &base.Backend{Id: 999, Host: "injected"}
			}
		}()
	}
	wg.Wait()

	// Without HostMapping, GetBackendMap must also return an isolated copy.
	specNoMap := &base.Spec{
		Frontend: base.Frontend{Host: "src-fe", Port: "9030", ThriftPort: "9020"},
		DbId:     10,
	}
	feRpcNoBarrier := &fakeMetaClusterFeRpc{
		getBackendsFn:  feRpc.getBackendsFn,
		getTableMetaFn: feRpc.getTableMetaFn,
	}
	tmNoMap, err := NewThriftMeta(specNoMap, &fakeMetaRpcFactory{srcFe: feRpcNoBarrier, dstFe: feRpcNoBarrier}, []int64{1001})
	require.NoError(t, err)
	bm1, err := tmNoMap.GetBackendMap()
	require.NoError(t, err)
	require.Equal(t, "10.0.0.1", bm1[1].Host)
	bm1[1].Host = "mutated"
	delete(bm1, 1)

	bm2, err := tmNoMap.GetBackendMap()
	require.NoError(t, err)
	require.Contains(t, bm2, int64(1))
	require.Equal(t, "10.0.0.1", bm2[1].Host)
}

type barrierThriftMetaFactory struct {
	delegate ThriftMetaFactory
	entered  atomic.Int32
	release  chan struct{}
	t        *testing.T
}

func (f *barrierThriftMetaFactory) NewThriftMeta(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	if f.entered.Add(1) == 2 {
		close(f.release)
	}
	select {
	case <-f.release:
	case <-time.After(3 * time.Second):
		f.t.Error("src and dest NewThriftMeta did not run in parallel")
	}
	return f.delegate.NewThriftMeta(spec, rpcFactory, tableIds)
}

func TestPrepareMetaParallelSrcDestFetchOnCacheMiss(t *testing.T) {
	prevTTL := GetThriftMetaCacheTTL()
	require.NoError(t, SetThriftMetaCacheTTL(5*time.Second))
	t.Cleanup(func() { _ = SetThriftMetaCacheTTL(prevTTL) })

	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"
	srcFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(1, "10.0.0.1"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(10, testTableTopologyCfg{
				tableId: 1001, tableName: "hot_tbl", hotPartId: 3001, hotPartRange: partRange,
				indexId: 5001, tabletIdBase: 7001, backendId: 1, replicaVersion: 10,
			}), nil
		},
	}
	dstFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(2, "10.0.0.2"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(20, testTableTopologyCfg{
				tableId: 2001, tableName: "hot_tbl", hotPartId: 4001, hotPartRange: partRange,
				indexId: 6001, tabletIdBase: 8001, backendId: 2, replicaVersion: 1,
			}), nil
		},
	}
	rpcFactory := &fakeMetaRpcFactory{srcFe: srcFe, dstFe: dstFe}
	barrierFactory := &barrierThriftMetaFactory{
		delegate: DefaultThriftMetaFactory,
		release:  make(chan struct{}),
		t:        t,
	}

	j := newTestMetaCacheJob(t, DBSync, rpcFactory, barrierFactory)
	// Duplicate tableRecord for the same table (e.g. multi-statement txn insert) must be deduplicated.
	ctx := &TxnContext{
		CommitSeq:    100,
		TxnId:        1,
		DestTableIds: []int64{2001, 2001},
		TableRecords: []*record.TableRecord{
			{
				Id:               1001,
				IndexIds:         []int64{5001},
				PartitionRecords: []record.PartitionRecord{{Id: 3001, Range: partRange, Version: 10}},
			},
			{
				Id:               1001,
				IndexIds:         []int64{5001},
				PartitionRecords: []record.PartitionRecord{{Id: 3001, Range: partRange, Version: 10}},
			},
		},
	}

	ingestJob, err := j.prepareIngestJobWithRetry(ctx)
	require.NoError(t, err)
	require.Len(t, ingestJob.tabletIngestJobs, 2)
	require.Equal(t, []int64{1001}, srcFe.lastRequestedTableIds())
	require.Equal(t, []int64{2001}, dstFe.lastRequestedTableIds())
}

func TestPrepareIngestJobHotPartitionCacheReuse(t *testing.T) {
	prevTTL := GetThriftMetaCacheTTL()
	require.NoError(t, SetThriftMetaCacheTTL(10*time.Second))
	t.Cleanup(func() { _ = SetThriftMetaCacheTTL(prevTTL) })

	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"
	srcFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(1, "10.0.0.1"), nil
		},
		getTableMetaFn: func(_ *base.Spec, tableIds []int64) (*festruct.TGetMetaResult_, error) {
			var cfgs []testTableTopologyCfg
			for _, id := range tableIds {
				switch id {
				case 1001:
					cfgs = append(cfgs, testTableTopologyCfg{
						tableId: 1001, tableName: "hot_tbl_1", hotPartId: 3001, hotPartRange: partRange,
						coldPartCount: 200, indexId: 5001, tabletIdBase: 7001, backendId: 1, replicaVersion: 100,
					})
				case 1002:
					cfgs = append(cfgs, testTableTopologyCfg{
						tableId: 1002, tableName: "hot_tbl_2", hotPartId: 3002, hotPartRange: partRange,
						coldPartCount: 200, indexId: 5002, tabletIdBase: 7002, backendId: 1, replicaVersion: 100,
					})
				}
			}
			return buildTableMetaResp(10, cfgs...), nil
		},
	}
	dstFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(2, "10.0.0.2"), nil
		},
		getTableMetaFn: func(_ *base.Spec, tableIds []int64) (*festruct.TGetMetaResult_, error) {
			var cfgs []testTableTopologyCfg
			for _, id := range tableIds {
				switch id {
				case 2001:
					cfgs = append(cfgs, testTableTopologyCfg{
						tableId: 2001, tableName: "hot_tbl_1", hotPartId: 4001, hotPartRange: partRange,
						coldPartCount: 200, indexId: 6001, tabletIdBase: 8001, backendId: 2, replicaVersion: 1,
					})
				case 2002:
					cfgs = append(cfgs, testTableTopologyCfg{
						tableId: 2002, tableName: "hot_tbl_2", hotPartId: 4002, hotPartRange: partRange,
						coldPartCount: 200, indexId: 6002, tabletIdBase: 8002, backendId: 2, replicaVersion: 1,
					})
				}
			}
			return buildTableMetaResp(20, cfgs...), nil
		},
	}

	j := newTestMetaCacheJob(t, DBSync, &fakeMetaRpcFactory{srcFe: srcFe, dstFe: dstFe}, nil)

	// 20 consecutive UPSERTs interleaved across two multi-partition tables (200 cold partitions each).
	for i := 0; i < 20; i++ {
		var ctx *TxnContext
		if i%2 == 0 {
			ctx = makeHotUpsertTxnCtx(int64(100+i), int64(1+i), 1001, 3001, 5001, int64(10+i), partRange)
		} else {
			ctx = makeHotUpsertTxnCtx(int64(100+i), int64(1+i), 1002, 3002, 5002, int64(10+i), partRange)
		}
		ingestJob, err := j.prepareIngestJobWithRetry(ctx)
		require.NoError(t, err)
		require.Len(t, ingestJob.tabletIngestJobs, 1)
		if i%2 == 0 {
			require.Equal(t, int64(7001), ingestJob.tabletIngestJobs[0].srcTablet.Id)
			require.Equal(t, int64(8001), ingestJob.tabletIngestJobs[0].destTablet.Id)
		} else {
			require.Equal(t, int64(7002), ingestJob.tabletIngestJobs[0].srcTablet.Id)
			require.Equal(t, int64(8002), ingestJob.tabletIngestJobs[0].destTablet.Id)
		}
	}

	// Only 1 fetch per table (2 total per cluster) instead of 20 per cluster!
	srcBeCalls, srcTblCalls := srcFe.counts()
	dstBeCalls, dstTblCalls := dstFe.counts()
	require.Equal(t, int64(2), srcBeCalls)
	require.Equal(t, int64(2), srcTblCalls)
	require.Equal(t, int64(2), dstBeCalls)
	require.Equal(t, int64(2), dstTblCalls)
}

func TestPrepareMetaSrcReplicaVersionDriftRefreshesOnlySrc(t *testing.T) {
	prevTTL := GetThriftMetaCacheTTL()
	require.NoError(t, SetThriftMetaCacheTTL(10*time.Second))
	t.Cleanup(func() { _ = SetThriftMetaCacheTTL(prevTTL) })

	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"
	var srcReplicaVersion atomic.Int64
	srcReplicaVersion.Store(10)

	srcFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(1, "10.0.0.1"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(10, testTableTopologyCfg{
				tableId: 1001, tableName: "hot_tbl", hotPartId: 3001, hotPartRange: partRange,
				coldPartCount: 50, indexId: 5001, tabletIdBase: 7001, backendId: 1,
				replicaVersion: srcReplicaVersion.Load(),
			}), nil
		},
	}
	dstFe := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(2, "10.0.0.2"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(20, testTableTopologyCfg{
				tableId: 2001, tableName: "hot_tbl", hotPartId: 4001, hotPartRange: partRange,
				coldPartCount: 50, indexId: 6001, tabletIdBase: 8001, backendId: 2, replicaVersion: 1,
			}), nil
		},
	}

	j := newTestMetaCacheJob(t, TableSync, &fakeMetaRpcFactory{srcFe: srcFe, dstFe: dstFe}, nil)

	// Txn 1 (version 10): cold miss -> fetches src (v=10) & dest.
	_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
	require.NoError(t, err)
	_, srcCalls := srcFe.counts()
	_, dstCalls := dstFe.counts()
	require.Equal(t, int64(1), srcCalls)
	require.Equal(t, int64(1), dstCalls)

	// Txn 2 (version 11): source FE advanced to v=12. Cached src (v=10) is too old -> refreshes ONLY src, dest stays cached!
	srcReplicaVersion.Store(12)
	_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
	require.NoError(t, err)
	_, srcCalls = srcFe.counts()
	_, dstCalls = dstFe.counts()
	require.Equal(t, int64(2), srcCalls)
	require.Equal(t, int64(1), dstCalls)

	// Txn 3 (version 12): cached src already has v=12 -> both src & dest hit cache!
	_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(103, 3, 1001, 3001, 5001, 12, partRange))
	require.NoError(t, err)
	_, srcCalls = srcFe.counts()
	_, dstCalls = dstFe.counts()
	require.Equal(t, int64(2), srcCalls)
	require.Equal(t, int64(1), dstCalls)
}

func TestThriftMetaCacheInvalidationTriggers(t *testing.T) {
	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"

	setup := func(t *testing.T) (*Job, *fakeMetaClusterFeRpc, *fakeMetaClusterFeRpc, *atomic.Int64, *atomic.Bool, *fakeMetaRpcFactory) {
		t.Helper()
		prevTTL := GetThriftMetaCacheTTL()
		require.NoError(t, SetThriftMetaCacheTTL(10*time.Second))
		t.Cleanup(func() { _ = SetThriftMetaCacheTTL(prevTTL) })

		var destTabletId atomic.Int64
		destTabletId.Store(8001)
		var destIncludeRollup atomic.Bool
		destIncludeRollup.Store(true)

		srcFe := &fakeMetaClusterFeRpc{
			getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
				return buildBackendMetaResp(1, "10.0.0.1"), nil
			},
			getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
				return buildTableMetaResp(10, testTableTopologyCfg{
					tableId: 1001, tableName: "hot_tbl", hotPartId: 3001, hotPartRange: partRange,
					coldPartCount: 20, indexId: 5001, extraIndexId: 5002, extraIndexName: "rollup_1",
					tabletIdBase: 7001, backendId: 1, replicaVersion: 100,
				}), nil
			},
		}
		dstFe := &fakeMetaClusterFeRpc{
			getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
				return buildBackendMetaResp(2, "10.0.0.2"), nil
			},
			getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
				cfg := testTableTopologyCfg{
					tableId: 2001, tableName: "hot_tbl", hotPartId: 4001, hotPartRange: partRange,
					coldPartCount: 20, indexId: 6001, tabletIdBase: destTabletId.Load(),
					backendId: 2, replicaVersion: 1,
				}
				if destIncludeRollup.Load() {
					cfg.extraIndexId = 6002
					cfg.extraIndexName = "rollup_1"
				}
				return buildTableMetaResp(20, cfg), nil
			},
		}
		rpcFactory := &fakeMetaRpcFactory{srcFe: srcFe, dstFe: dstFe}
		j := newTestMetaCacheJob(t, TableSync, rpcFactory, nil)
		return j, srcFe, dstFe, &destTabletId, &destIncludeRollup, rpcFactory
	}

	t.Run("non-upsert DDL invalidates cache and picks up replaced tablet", func(t *testing.T) {
		j, srcFe, dstFe, destTabletId, _, _ := setup(t)

		job1, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)
		require.Equal(t, int64(8001), job1.tabletIngestJobs[0].destTablet.Id)

		// Simulate a non-UPSERT binlog (e.g. ALTER_DATABASE_PROPERTY / DDL) and partition replacement on dest.
		destTabletId.Store(8999)
		binlogType := festruct.TBinlogType_ALTER_DATABASE_PROPERTY
		ddlBinlog := &festruct.TBinlog{
			CommitSeq: utils.ThriftValueWrapper(int64(102)),
			Type:      &binlogType,
		}
		require.NoError(t, j.handleNonBarrierBinlog(ddlBinlog))

		job2, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(103, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)
		require.Equal(t, int64(8999), job2.tabletIngestJobs[0].destTablet.Id)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(2), srcCalls)
		require.Equal(t, int64(2), dstCalls)
	})

	t.Run("meta error triggers immediate invalidation and retry refresh", func(t *testing.T) {
		j, srcFe, dstFe, _, destIncludeRollup, _ := setup(t)

		// First populate cache WITHOUT rollup_1 on dest (for base-index-only upsert).
		destIncludeRollup.Store(false)
		_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)

		// Now dest FE actually has rollup_1, and an upsert arrives referencing both base + rollup_1.
		// Even if cached destMeta didn't have rollup_1, prepareIngestJobWithRetry must refresh and succeed.
		destIncludeRollup.Store(true)
		ctx := &TxnContext{
			CommitSeq:    102,
			TxnId:        2,
			DestTableIds: []int64{2001},
			TableRecords: []*record.TableRecord{
				{
					Id:               1001,
					IndexIds:         []int64{5001, 5002},
					PartitionRecords: []record.PartitionRecord{{Id: 3001, Range: partRange, Version: 11}},
				},
			},
		}
		job2, err := j.prepareIngestJobWithRetry(ctx)
		require.NoError(t, err)
		require.Len(t, job2.tabletIngestJobs, 2)
		_, dstCalls := dstFe.counts()
		require.GreaterOrEqual(t, dstCalls, int64(2))

		// Also explicitly test xerror.Meta retry when Prepare fails after prepareMeta:
		// Inject a stale destMeta directly into cache that fails preparePartition with xerror.Meta,
		// and verify prepareIngestJobWithRetry invalidates and retries cleanly.
		j.invalidateThriftMetaCache()
		var failFirstDst atomic.Bool
		failFirstDst.Store(true)
		origDstFn := dstFe.getTableMetaFn
		dstFe.getTableMetaFn = func(spec *base.Spec, ids []int64) (*festruct.TGetMetaResult_, error) {
			if failFirstDst.Swap(false) {
				// Return dest table missing rollup_1 so preparePartition hits xerror.Meta.
				destIncludeRollup.Store(false)
				defer destIncludeRollup.Store(true)
				return origDstFn(spec, ids)
			}
			return origDstFn(spec, ids)
		}
		_, srcBefore := srcFe.counts()
		_, dstBefore := dstFe.counts()
		job3, err := j.prepareIngestJobWithRetry(ctx)
		require.NoError(t, err)
		require.Len(t, job3.tabletIngestJobs, 2)
		_, srcAfter := srcFe.counts()
		_, dstAfter := dstFe.counts()
		require.Equal(t, srcBefore+2, srcAfter, "xerror.Meta retry must invalidate cache and re-fetch src")
		require.Equal(t, dstBefore+2, dstAfter, "xerror.Meta retry must invalidate cache and re-fetch dest")
	})

	t.Run("pipeline reset invalidates cache", func(t *testing.T) {
		j, srcFe, dstFe, _, _, _ := setup(t)
		j.initializePipelineContext()

		_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)

		j.resetPipeline()

		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(2), srcCalls)
		require.Equal(t, int64(2), dstCalls)
	})

	t.Run("TTL expiration and TTL=0 disable", func(t *testing.T) {
		j, srcFe, dstFe, _, _, _ := setup(t)
		require.NoError(t, SetThriftMetaCacheTTL(2*time.Second))
		require.Error(t, SetThriftMetaCacheTTL(-time.Second))

		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		j.thriftMetaCache.nowFn = func() time.Time { return now }

		_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)

		// Before TTL -> cache hit
		now = now.Add(1500 * time.Millisecond)
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(1), srcCalls)
		require.Equal(t, int64(1), dstCalls)

		// After TTL -> cache miss
		now = now.Add(1 * time.Second)
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(103, 3, 1001, 3001, 5001, 12, partRange))
		require.NoError(t, err)
		_, srcCalls = srcFe.counts()
		_, dstCalls = dstFe.counts()
		require.Equal(t, int64(2), srcCalls)
		require.Equal(t, int64(2), dstCalls)

		// TTL == 0 disables caching
		require.NoError(t, SetThriftMetaCacheTTL(0))
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(104, 4, 1001, 3001, 5001, 13, partRange))
		require.NoError(t, err)
		_, srcCalls = srcFe.counts()
		_, dstCalls = dstFe.counts()
		require.Equal(t, int64(3), srcCalls)
		require.Equal(t, int64(3), dstCalls)
	})

	t.Run("UpdateHostMapping invalidates cache and refreshes mapped host", func(t *testing.T) {
		j, srcFe, dstFe, _, _, _ := setup(t)
		j.Src.HostMapping = map[string]string{"10.0.0.1": "198.51.100.1"}
		j.Dest.HostMapping = map[string]string{"10.0.0.2": "198.51.100.2"}

		job1, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)
		require.Equal(t, "198.51.100.1", job1.GetSrcBackend(1).Host)
		require.Equal(t, "198.51.100.2", job1.GetDestBackend(2).Host)

		err = j.UpdateHostMapping(
			map[string]string{"10.0.0.1": "203.0.113.11"},
			map[string]string{"10.0.0.2": "203.0.113.22"},
		)
		require.NoError(t, err)

		job2, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)
		require.Equal(t, "203.0.113.11", job2.GetSrcBackend(1).Host)
		require.Equal(t, "203.0.113.22", job2.GetDestBackend(2).Host)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(2), srcCalls)
		require.Equal(t, int64(2), dstCalls)
	})

	t.Run("InvalidateBackendsCache invalidates cached and in-flight fetches", func(t *testing.T) {
		j, srcFe, dstFe, _, _, _ := setup(t)

		_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)

		j.InvalidateBackendsCache()

		// Simulate InvalidateBackendsCache arriving while next GetTableMeta is in-flight:
		// the stale in-flight result must NOT be stored into cache.
		var invalidatedOnce atomic.Bool
		srcFe.onGetTableMeta = func(_ []int64) {
			if invalidatedOnce.CompareAndSwap(false, true) {
				j.InvalidateBackendsCache()
			}
		}
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)

		// Because generation changed during txn 2's fetch, txn 3 must miss and re-fetch!
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(103, 3, 1001, 3001, 5001, 12, partRange))
		require.NoError(t, err)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(3), srcCalls)
		require.Equal(t, int64(3), dstCalls)
	})

	t.Run("snapshot switch and ingest BE error invalidate cache", func(t *testing.T) {
		j, srcFe, dstFe, destTabletId, _, rpcFactory := setup(t)

		_, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(101, 1, 1001, 3001, 5001, 10, partRange))
		require.NoError(t, err)

		require.NoError(t, j.NewSnapshot(101, "test-snapshot"))
		_, err = j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(102, 2, 1001, 3001, 5001, 11, partRange))
		require.NoError(t, err)
		_, srcCalls := srcFe.counts()
		_, dstCalls := dstFe.counts()
		require.Equal(t, int64(2), srcCalls)
		require.Equal(t, int64(2), dstCalls)

		// Simulate replica migration / BE failure during Ingest: Ingest fails -> cache invalidated -> next Prepare picks up new tablet!
		rpcFactory.beRpcErr = xerror.New(xerror.BE, "tablet migrated / backend unreachable")
		job3, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(103, 3, 1001, 3001, 5001, 12, partRange))
		require.NoError(t, err)
		// Still a cache hit before Ingest fails.
		_, dstCalls = dstFe.counts()
		require.Equal(t, int64(2), dstCalls)

		job3.Ingest(context.Background())
		require.Error(t, job3.Error())

		destTabletId.Store(8888)
		job4, err := j.prepareIngestJobWithRetry(makeHotUpsertTxnCtx(104, 4, 1001, 3001, 5001, 13, partRange))
		require.NoError(t, err)
		require.Equal(t, int64(8888), job4.tabletIngestJobs[0].destTablet.Id)
		_, srcCalls = srcFe.counts()
		_, dstCalls = dstFe.counts()
		require.Equal(t, int64(3), srcCalls)
		require.Equal(t, int64(3), dstCalls)
	})
}

func TestThriftMetaCacheConcurrentReadAndInvalidationRace(t *testing.T) {
	prevTTL := GetThriftMetaCacheTTL()
	require.NoError(t, SetThriftMetaCacheTTL(5*time.Second))
	t.Cleanup(func() { _ = SetThriftMetaCacheTTL(prevTTL) })

	partRange := "[types: [INT]; keys: [1]; ..types: [INT]; keys: [10]; )"
	feRpc := &fakeMetaClusterFeRpc{
		getBackendsFn: func(*base.Spec) (*festruct.TGetBackendMetaResult_, error) {
			return buildBackendMetaResp(1, "10.0.0.1"), nil
		},
		getTableMetaFn: func(*base.Spec, []int64) (*festruct.TGetMetaResult_, error) {
			return buildTableMetaResp(10, testTableTopologyCfg{
				tableId: 1001, tableName: "hot_tbl", hotPartId: 3001, hotPartRange: partRange,
				coldPartCount: 20, indexId: 5001, tabletIdBase: 7001, backendId: 1, replicaVersion: 100,
			}), nil
		},
	}
	spec := &base.Spec{
		Frontend:    base.Frontend{Host: "src-fe", Port: "9030", ThriftPort: "9020"},
		DbId:        10,
		HostMapping: map[string]string{"10.0.0.1": "198.51.100.1"},
	}
	tm, err := NewThriftMeta(spec, &fakeMetaRpcFactory{srcFe: feRpc, dstFe: feRpc}, []int64{1001})
	require.NoError(t, err)

	var cache thriftMetaCache
	key := thriftMetaCacheKey(10, []int64{1001})
	cache.put(true, key, tm, cache.currentGeneration())

	var wg sync.WaitGroup
	// Concurrent readers exercising ThriftMeta + cache get/put
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				meta, gen, ok := cache.get(true, key)
				if !ok {
					cache.put(true, key, tm, gen)
					meta = tm
				}
				bm, err := meta.GetBackendMap()
				require.NoError(t, err)
				require.Equal(t, "198.51.100.1", bm[1].Host)

				tablets, err := meta.GetTablets(1001, 3001, 5001)
				require.NoError(t, err)
				iter := tablets.Iter()
				for ok := iter.First(); ok; ok = iter.Next() {
					iter.Value().ReplicaMetas.Scan(func(_ int64, rep *ReplicaMeta) bool {
						_ = rep.Version
						return true
					})
				}
			}
		}()
	}

	// Concurrent invalidators
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				cache.invalidate()
			}
		}()
	}
	wg.Wait()
}
