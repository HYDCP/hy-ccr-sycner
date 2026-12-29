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
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
)

type fakePartitionRoutingFeRpc struct {
	rpc.IFeRpc
	backends []*ttypes.TBackend
	dbMeta   *festruct.TGetMetaDBMeta
}

func (f *fakePartitionRoutingFeRpc) GetBackends(_ *base.Spec) (*festruct.TGetBackendMetaResult_, error) {
	return &festruct.TGetBackendMetaResult_{
		Status:   &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Backends: f.backends,
	}, nil
}

func (f *fakePartitionRoutingFeRpc) GetTableMeta(_ *base.Spec, _ []int64) (*festruct.TGetMetaResult_, error) {
	return &festruct.TGetMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		DbMeta: f.dbMeta,
	}, nil
}

type fakePartitionRoutingBeRpc struct {
	mu       sync.Mutex
	requests []*bestruct.TIngestBinlogRequest
}

func (b *fakePartitionRoutingBeRpc) IngestBinlog(_ context.Context, req *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	b.mu.Lock()
	b.requests = append(b.requests, req)
	b.mu.Unlock()
	return &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}, nil
}

func (b *fakePartitionRoutingBeRpc) Requests() []*bestruct.TIngestBinlogRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	res := make([]*bestruct.TIngestBinlogRequest, len(b.requests))
	copy(res, b.requests)
	return res
}

type fakePartitionRoutingRpcFactory struct {
	srcFe  rpc.IFeRpc
	destFe rpc.IFeRpc
	beRpc  *fakePartitionRoutingBeRpc
}

func (f *fakePartitionRoutingRpcFactory) NewFeRpc(spec *base.Spec) (rpc.IFeRpc, error) {
	if spec.Host == "src-fe" {
		return f.srcFe, nil
	}
	return f.destFe, nil
}

func (f *fakePartitionRoutingRpcFactory) NewBeRpc(_ *base.Backend) (rpc.IBeRpc, error) {
	return f.beRpc, nil
}

func makeTestThriftBackend(id int64, host string) *ttypes.TBackend {
	brpcPort := ttypes.TPort(8060)
	return &ttypes.TBackend{
		Id:       utils.ThriftValueWrapper(id),
		Host:     host,
		BePort:   9060,
		HttpPort: 8040,
		BrpcPort: &brpcPort,
	}
}

func makeTestThriftPartition(id int64, name, partRange string, isTemp *bool, indexId int64, indexName string, tabletIds []int64, backendId, version int64) *festruct.TGetMetaPartitionMeta {
	tablets := make([]*festruct.TGetMetaTabletMeta, 0, len(tabletIds))
	for _, tabletId := range tabletIds {
		replicaId := tabletId*10 + 1
		tablets = append(tablets, &festruct.TGetMetaTabletMeta{
			Id: utils.ThriftValueWrapper(tabletId),
			Replicas: []*festruct.TGetMetaReplicaMeta{
				{
					Id:        utils.ThriftValueWrapper(replicaId),
					BackendId: utils.ThriftValueWrapper(backendId),
					Version:   utils.ThriftValueWrapper(version),
				},
			},
		})
	}
	return &festruct.TGetMetaPartitionMeta{
		Id:             utils.ThriftValueWrapper(id),
		Name:           utils.ThriftValueWrapper(name),
		Range:          utils.ThriftValueWrapper(partRange),
		VisibleVersion: utils.ThriftValueWrapper(version),
		IsTemp:         isTemp,
		Indexes: []*festruct.TGetMetaIndexMeta{
			{
				Id:      utils.ThriftValueWrapper(indexId),
				Name:    utils.ThriftValueWrapper(indexName),
				Tablets: tablets,
			},
		},
	}
}

func buildTestThriftMeta(t *testing.T, host string, dbId, tableId int64, tableName string, backendId int64, partitions []*festruct.TGetMetaPartitionMeta) (*ThriftMeta, *fakePartitionRoutingFeRpc) {
	t.Helper()
	feRpc := &fakePartitionRoutingFeRpc{
		backends: []*ttypes.TBackend{makeTestThriftBackend(backendId, host+"-be")},
		dbMeta: &festruct.TGetMetaDBMeta{
			Id:   utils.ThriftValueWrapper(dbId),
			Name: utils.ThriftValueWrapper("test_db"),
			Tables: []*festruct.TGetMetaTableMeta{
				{
					Id:         utils.ThriftValueWrapper(tableId),
					Name:       utils.ThriftValueWrapper(tableName),
					Partitions: partitions,
				},
			},
		},
	}
	spec := &base.Spec{
		Frontend: base.Frontend{Host: host},
		Database: "test_db",
		Table:    tableName,
		TableId:  tableId,
	}
	rpcFactory := &fakePartitionRoutingRpcFactory{srcFe: feRpc, destFe: feRpc}
	tm, err := NewThriftMeta(spec, rpcFactory, []int64{tableId})
	require.NoError(t, err)
	return tm, feRpc
}

func TestThriftMetaPartitionRangeTempDoesNotOverwriteFormal(t *testing.T) {
	const (
		dbId      = int64(100)
		tableId   = int64(200)
		indexId   = int64(300)
		backendId = int64(400)
		tableName = "tbl"
		sameRange = "[types: [INT]; keys: [0]; ..types: [INT]; keys: [100]; )"
		tempRange = "[types: [INT]; keys: [100]; ..types: [INT]; keys: [200]; )"
	)

	isFormal := false
	isTemp := true

	orders := []struct {
		name       string
		partitions []*festruct.TGetMetaPartitionMeta
	}{
		{
			name: "formal_before_temp",
			partitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(20, "p", sameRange, &isFormal, indexId, tableName, []int64{2001, 2002}, backendId, 10),
				makeTestThriftPartition(30, "tp", sameRange, &isTemp, indexId, tableName, []int64{3001, 3002}, backendId, 10),
				makeTestThriftPartition(31, "tp_only", tempRange, &isTemp, indexId, tableName, []int64{3101, 3102}, backendId, 10),
			},
		},
		{
			name: "temp_before_formal",
			partitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(31, "tp_only", tempRange, &isTemp, indexId, tableName, []int64{3101, 3102}, backendId, 10),
				makeTestThriftPartition(30, "tp", sameRange, &isTemp, indexId, tableName, []int64{3001, 3002}, backendId, 10),
				makeTestThriftPartition(20, "p", sameRange, &isFormal, indexId, tableName, []int64{2001, 2002}, backendId, 10),
			},
		},
	}

	for _, tc := range orders {
		t.Run(tc.name, func(t *testing.T) {
			tm, _ := buildTestThriftMeta(t, "dest-fe", dbId, tableId, tableName, backendId, tc.partitions)

			rangeMap, err := tm.GetPartitionRangeMap(tableId)
			require.NoError(t, err)
			require.Contains(t, rangeMap, sameRange)
			require.Equal(t, int64(20), rangeMap[sameRange].Id)
			require.False(t, rangeMap[sameRange].IsTemp)
			require.NotContains(t, rangeMap, tempRange, "temp-only range must not enter PartitionRangeMap")

			partId, err := tm.GetPartitionIdByRange(tableId, sameRange)
			require.NoError(t, err)
			require.Equal(t, int64(20), partId)

			_, err = tm.GetPartitionIdByRange(tableId, tempRange)
			require.Error(t, err)
			require.True(t, xerror.IsCategory(err, xerror.Meta))

			// Partition lookup by ID still retains temporary partition metadata and tablets.
			tableMeta, err := tm.GetTable(tableId)
			require.NoError(t, err)
			require.Contains(t, tableMeta.PartitionIdMap, int64(30))
			require.True(t, tableMeta.PartitionIdMap[30].IsTemp)
			tempTablets, err := tm.GetTablets(tableId, 30, indexId)
			require.NoError(t, err)
			require.Equal(t, 2, tempTablets.Len())

			// Concurrent reads must be race-free.
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := 0; j < 20; j++ {
						id, lookupErr := tm.GetPartitionIdByRange(tableId, sameRange)
						require.NoError(t, lookupErr)
						require.Equal(t, int64(20), id)
						rm, mapErr := tm.GetPartitionRangeMap(tableId)
						require.NoError(t, mapErr)
						require.Equal(t, int64(20), rm[sameRange].Id)
					}
				}()
			}
			wg.Wait()
		})
	}
}

func TestThriftMetaPartitionRangeUnmarkedAmbiguousRejectedRegardlessOfOrder(t *testing.T) {
	const (
		dbId       = int64(100)
		tableId    = int64(200)
		indexId    = int64(300)
		backendId  = int64(400)
		tableName  = "tbl"
		sameRange  = "[types: [INT]; keys: [0]; ..types: [INT]; keys: [100]; )"
		otherRange = "[types: [INT]; keys: [200]; ..types: [INT]; keys: [300]; )"
	)

	orders := []struct {
		name       string
		partitions []*festruct.TGetMetaPartitionMeta
	}{
		{
			name: "formal_before_unmarked_temp",
			partitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(20, "p", sameRange, nil, indexId, tableName, []int64{2001, 2002}, backendId, 10),
				makeTestThriftPartition(30, "tp", sameRange, nil, indexId, tableName, []int64{3001, 3002}, backendId, 10),
				makeTestThriftPartition(22, "p2", otherRange, nil, indexId, tableName, []int64{2201, 2202}, backendId, 10),
			},
		},
		{
			name: "unmarked_temp_before_formal",
			partitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(30, "tp", sameRange, nil, indexId, tableName, []int64{3001, 3002}, backendId, 10),
				makeTestThriftPartition(20, "p", sameRange, nil, indexId, tableName, []int64{2001, 2002}, backendId, 10),
				makeTestThriftPartition(22, "p2", otherRange, nil, indexId, tableName, []int64{2201, 2202}, backendId, 10),
			},
		},
		{
			name: "three_unmarked_same_range",
			partitions: []*festruct.TGetMetaPartitionMeta{
				makeTestThriftPartition(20, "p", sameRange, nil, indexId, tableName, []int64{2001, 2002}, backendId, 10),
				makeTestThriftPartition(30, "tp1", sameRange, nil, indexId, tableName, []int64{3001, 3002}, backendId, 10),
				makeTestThriftPartition(40, "tp2", sameRange, nil, indexId, tableName, []int64{4001, 4002}, backendId, 10),
				makeTestThriftPartition(22, "p2", otherRange, nil, indexId, tableName, []int64{2201, 2202}, backendId, 10),
			},
		},
	}

	for _, tc := range orders {
		t.Run(tc.name, func(t *testing.T) {
			tm, _ := buildTestThriftMeta(t, "dest-fe", dbId, tableId, tableName, backendId, tc.partitions)

			rangeMap, err := tm.GetPartitionRangeMap(tableId)
			require.NoError(t, err)
			require.NotContains(t, rangeMap, sameRange, "ambiguous range must be removed from PartitionRangeMap")
			require.Contains(t, rangeMap, otherRange)
			require.Equal(t, int64(22), rangeMap[otherRange].Id)

			_, err = tm.GetPartitionIdByRange(tableId, sameRange)
			require.Error(t, err)
			require.True(t, errors.Is(err, errAmbiguousPartitionRange), "expected errAmbiguousPartitionRange, got: %v", err)
			require.False(t, xerror.IsCategory(err, xerror.Meta), "ambiguity must not trigger full-sync meta error")
			require.Contains(t, err.Error(), "20(p)")
			require.Contains(t, err.Error(), "30(")

			// Non-ambiguous range on the same table remains usable.
			id, err := tm.GetPartitionIdByRange(tableId, otherRange)
			require.NoError(t, err)
			require.Equal(t, int64(22), id)
		})
	}
}

func newRoutingTestIngestJob(t *testing.T, srcFe, destFe *fakePartitionRoutingFeRpc, beRpc *fakePartitionRoutingBeRpc,
	srcTableId, destTableId int64, tableName string, tableRecords []*record.TableRecord) *IngestBinlogJob {
	t.Helper()

	rpcFactory := &fakePartitionRoutingRpcFactory{
		srcFe:  srcFe,
		destFe: destFe,
		beRpc:  beRpc,
	}
	factory := NewFactory(rpcFactory, nil, nil, DefaultThriftMetaFactory)
	ccrJob := &Job{
		Name:     "test-partition-routing",
		SyncType: TableSync,
		Src: base.Spec{
			Frontend: base.Frontend{Host: "src-fe"},
			Database: "test_db",
			Table:    tableName,
			TableId:  srcTableId,
		},
		Dest: base.Spec{
			Frontend: base.Frontend{Host: "dest-fe"},
			Database: "test_db",
			Table:    tableName,
			TableId:  destTableId,
		},
		Extra:              JobExtra{DroppedIndexes: map[int64]any{}},
		factory:            factory,
		concurrencyManager: rpc.NewConcurrencyManager(),
		progress: &JobProgress{
			ShadowIndexes: map[int64]int64{},
		},
	}

	ingestCtx := NewIngestContext(101, 5001, tableRecords, map[int64]int64{srcTableId: destTableId}, nil)
	ingestJob, err := NewIngestBinlogJob(ingestCtx, ccrJob)
	require.NoError(t, err)
	return ingestJob
}

func TestIngestBinlogJobPartitionRoutingWithSameRangeTempPartition(t *testing.T) {
	const (
		srcDbId     = int64(10)
		destDbId    = int64(20)
		srcTableId  = int64(100)
		destTableId = int64(200)
		srcIndexId  = int64(1000)
		destIndexId = int64(2000)
		srcBeId     = int64(10000)
		destBeId    = int64(20000)
		tableName   = "orders"
		sameRange   = "[types: [INT]; keys: [0]; ..types: [INT]; keys: [100]; )"
		otherRange  = "[types: [INT]; keys: [100]; ..types: [INT]; keys: [200]; )"
	)

	isFormal := false
	isTemp := true

	srcFormalOnly := []*festruct.TGetMetaPartitionMeta{
		makeTestThriftPartition(10, "p", sameRange, &isFormal, srcIndexId, tableName, []int64{1001, 1002}, srcBeId, 10),
	}
	formalRecord := []*record.TableRecord{
		{
			Id:       srcTableId,
			IndexIds: []int64{srcIndexId},
			PartitionRecords: []record.PartitionRecord{
				{
					Id:        10,
					Range:     sameRange,
					Version:   10,
					IsTemp:    false,
					PrevToken: "tok-0",
					Token:     "tok-1",
				},
			},
			DeltaRows: map[int64]int64{1001: 10, 1002: 20},
		},
	}

	t.Run("dest_has_marked_temp_same_range_both_orders", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
		}{
			{
				name: "formal_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				},
			},
			{
				name: "temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
				_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				beRpc := &fakePartitionRoutingBeRpc{}

				job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
				job.Prepare()
				require.NoError(t, job.Error())

				require.Len(t, job.tabletIngestJobs, 2)
				gotTablets := make([]int64, 0, len(job.tabletIngestJobs))
				for _, h := range job.tabletIngestJobs {
					require.Equal(t, int64(20), h.destPartitionId, "ingest must target formal partition 20, not temp partition 30")
					gotTablets = append(gotTablets, h.destTablet.Id)
				}
				require.ElementsMatch(t, []int64{2001, 2002}, gotTablets)

				sources := job.CcrPartitionSources()
				require.Len(t, sources, 1)
				require.Equal(t, int64(20), sources[0].GetTargetPartitionId())
			})
		}
	})

	t.Run("dest_has_unmarked_temp_same_range_both_orders_rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
		}{
			{
				name: "formal_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				},
			},
			{
				name: "temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
				_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				beRpc := &fakePartitionRoutingBeRpc{}

				job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
				job.Run()
				require.Error(t, job.Error())
				require.True(t, errors.Is(job.Error(), errAmbiguousPartitionRange), "expected errAmbiguousPartitionRange, got: %v", job.Error())
				require.Empty(t, job.tabletIngestJobs, "ambiguous partition routing must plan zero tablet ingest handlers")
				require.Empty(t, beRpc.Requests(), "ambiguous partition routing must send zero BE ingest requests")
				require.Empty(t, job.CommitInfos())
				require.Empty(t, job.CcrPartitionSources())
			})
		}
	})

	t.Run("no_temp_and_different_range_temp_succeed", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
		}{
			{
				name: "no_temp_partition",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				},
			},
			{
				name: "marked_temp_different_range",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(31, "tp_other", otherRange, &isTemp, destIndexId, tableName, []int64{3101, 3102}, destBeId, 9),
				},
			},
			{
				name: "unmarked_temp_different_range",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(31, "tp_other", otherRange, nil, destIndexId, tableName, []int64{3101, 3102}, destBeId, 9),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
				_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				beRpc := &fakePartitionRoutingBeRpc{}

				job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
				job.Prepare()
				require.NoError(t, job.Error())
				require.Len(t, job.tabletIngestJobs, 2)
				for _, h := range job.tabletIngestJobs {
					require.Equal(t, int64(20), h.destPartitionId)
				}
			})
		}
	})

	t.Run("src_temp_write_is_skipped", func(t *testing.T) {
		tempWriteRecord := []*record.TableRecord{
			{
				Id:       srcTableId,
				IndexIds: []int64{srcIndexId},
				PartitionRecords: []record.PartitionRecord{
					{
						Id:        15,
						Range:     sameRange,
						Version:   10,
						IsTemp:    true,
						PrevToken: "tok-0",
						Token:     "tok-1",
					},
				},
			},
		}
		destUnmarkedSameRange := []*festruct.TGetMetaPartitionMeta{
			makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
			makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
		}
		_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
		_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, destUnmarkedSameRange)
		beRpc := &fakePartitionRoutingBeRpc{}

		job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, tempWriteRecord)
		job.Run()
		require.NoError(t, job.Error())
		require.Empty(t, beRpc.Requests())
		require.Empty(t, job.CcrPartitionSources())
	})

	t.Run("bucket_mismatch_never_falls_back_to_same_bucket_temp_partition", func(t *testing.T) {
		// Source has 2 buckets; dest formal partition has 3 buckets while dest temp partition has 2 buckets.
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
			wantAmbiguous  bool
		}{
			{
				name: "marked_formal_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002, 2003}, destBeId, 9),
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				},
			},
			{
				name: "marked_temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002, 2003}, destBeId, 9),
				},
			},
			{
				name: "unmarked_temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002, 2003}, destBeId, 9),
				},
				wantAmbiguous: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcFormalOnly)
				_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				beRpc := &fakePartitionRoutingBeRpc{}

				job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
				job.Run()
				require.Error(t, job.Error())
				if tc.wantAmbiguous {
					require.True(t, errors.Is(job.Error(), errAmbiguousPartitionRange))
				} else {
					require.True(t, xerror.IsCategory(job.Error(), xerror.Meta))
					require.Contains(t, job.Error().Error(), "src tablets length: 2 not equal to dest tablets length: 3")
				}
				require.Empty(t, beRpc.Requests())
				require.Empty(t, job.CommitInfos())
			})
		}
	})

	t.Run("src_unmarked_same_range_temp_uses_exact_src_partition_id", func(t *testing.T) {
		srcWithUnmarkedTemp := []*festruct.TGetMetaPartitionMeta{
			makeTestThriftPartition(10, "p", sameRange, nil, srcIndexId, tableName, []int64{1001, 1002}, srcBeId, 10),
			makeTestThriftPartition(15, "tp", sameRange, nil, srcIndexId, tableName, []int64{1501, 1502}, srcBeId, 10),
		}
		destFormalOnly := []*festruct.TGetMetaPartitionMeta{
			makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
		}
		_, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, srcWithUnmarkedTemp)
		_, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, destFormalOnly)
		beRpc := &fakePartitionRoutingBeRpc{}

		job := newRoutingTestIngestJob(t, srcFe, destFe, beRpc, srcTableId, destTableId, tableName, formalRecord)
		job.Prepare()
		require.NoError(t, job.Error())

		require.Len(t, job.tabletIngestJobs, 2)
		gotRemote := make([]int64, 0, len(job.tabletIngestJobs))
		gotLocal := make([]int64, 0, len(job.tabletIngestJobs))
		for _, h := range job.tabletIngestJobs {
			require.Equal(t, int64(20), h.destPartitionId)
			gotRemote = append(gotRemote, h.srcTablet.Id)
			gotLocal = append(gotLocal, h.destTablet.Id)
		}
		require.ElementsMatch(t, []int64{1001, 1002}, gotRemote)
		require.ElementsMatch(t, []int64{2001, 2002}, gotLocal)
	})
}

func TestIngestBinlogJobPreparePartitionDirectGuards(t *testing.T) {
	const (
		srcDbId     = int64(10)
		destDbId    = int64(20)
		srcTableId  = int64(100)
		destTableId = int64(200)
		srcIndexId  = int64(1000)
		destIndexId = int64(2000)
		srcBeId     = int64(10000)
		destBeId    = int64(20000)
		tableName   = "orders"
		sameRange   = "[types: [INT]; keys: [0]; ..types: [INT]; keys: [100]; )"
	)

	isFormal := false
	isTemp := true

	srcMeta, srcFe := buildTestThriftMeta(t, "src-fe", srcDbId, srcTableId, tableName, srcBeId, []*festruct.TGetMetaPartitionMeta{
		makeTestThriftPartition(10, "p", sameRange, &isFormal, srcIndexId, tableName, []int64{1001, 1002}, srcBeId, 10),
	})

	formalPartRec := record.PartitionRecord{
		Id:        10,
		Range:     sameRange,
		Version:   10,
		IsTemp:    false,
		PrevToken: "tok-0",
		Token:     "tok-1",
	}

	t.Run("marked_temp_routes_to_formal_both_orders", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
		}{
			{
				name: "formal_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				},
			},
			{
				name: "temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, &isTemp, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, &isFormal, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				destMeta, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				job := newRoutingTestIngestJob(t, srcFe, destFe, &fakePartitionRoutingBeRpc{}, srcTableId, destTableId, tableName, nil)
				job.srcMeta = srcMeta
				job.destMeta = destMeta

				job.preparePartition(srcTableId, destTableId, formalPartRec, []int64{srcIndexId}, map[int64]int64{})
				require.NoError(t, job.Error())
				require.Len(t, job.tabletIngestJobs, 2)
				gotDestTablets := make([]int64, 0, len(job.tabletIngestJobs))
				for _, h := range job.tabletIngestJobs {
					require.Equal(t, int64(20), h.destPartitionId)
					gotDestTablets = append(gotDestTablets, h.destTablet.Id)
				}
				require.ElementsMatch(t, []int64{2001, 2002}, gotDestTablets)
				require.Len(t, job.CcrPartitionSources(), 1)
				require.Equal(t, int64(20), job.CcrPartitionSources()[0].GetTargetPartitionId())
			})
		}
	})

	t.Run("unmarked_temp_rejected_both_orders", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			destPartitions []*festruct.TGetMetaPartitionMeta
		}{
			{
				name: "formal_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
					makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
				},
			},
			{
				name: "temp_first",
				destPartitions: []*festruct.TGetMetaPartitionMeta{
					makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
					makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				destMeta, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, tc.destPartitions)
				job := newRoutingTestIngestJob(t, srcFe, destFe, &fakePartitionRoutingBeRpc{}, srcTableId, destTableId, tableName, nil)
				job.srcMeta = srcMeta
				job.destMeta = destMeta

				job.preparePartition(srcTableId, destTableId, formalPartRec, []int64{srcIndexId}, map[int64]int64{})
				require.Error(t, job.Error())
				require.True(t, errors.Is(job.Error(), errAmbiguousPartitionRange))
				require.Empty(t, job.tabletIngestJobs)
				require.Empty(t, job.CcrPartitionSources())
			})
		}
	})

	t.Run("src_temp_record_skipped_in_preparePartition", func(t *testing.T) {
		destMeta, destFe := buildTestThriftMeta(t, "dest-fe", destDbId, destTableId, tableName, destBeId, []*festruct.TGetMetaPartitionMeta{
			makeTestThriftPartition(20, "p", sameRange, nil, destIndexId, tableName, []int64{2001, 2002}, destBeId, 9),
			makeTestThriftPartition(30, "tp", sameRange, nil, destIndexId, tableName, []int64{3001, 3002}, destBeId, 9),
		})
		job := newRoutingTestIngestJob(t, srcFe, destFe, &fakePartitionRoutingBeRpc{}, srcTableId, destTableId, tableName, nil)
		job.srcMeta = srcMeta
		job.destMeta = destMeta

		tempPartRec := formalPartRec
		tempPartRec.IsTemp = true
		job.preparePartition(srcTableId, destTableId, tempPartRec, []int64{srcIndexId}, map[int64]int64{})
		require.NoError(t, job.Error())
		require.Empty(t, job.tabletIngestJobs)
		require.Empty(t, job.CcrPartitionSources())
	})
}

func TestMetaPartitionLookupTempAndAmbiguous(t *testing.T) {
	const (
		dbId      = int64(100)
		tableId   = int64(200)
		sameRange = "[0, 100)"
	)

	t.Run("meta_GetPartitionIdByRange_ignores_temp_partition", func(t *testing.T) {
		meta := NewMeta(&base.Spec{Database: "test_db"})
		meta.DatabaseMeta.Id = dbId
		table := &TableMeta{
			DatabaseMeta:      &meta.DatabaseMeta,
			Id:                tableId,
			Name:              "tbl",
			PartitionIdMap:    make(map[int64]*PartitionMeta),
			PartitionRangeMap: make(map[string]*PartitionMeta),
		}
		formal := &PartitionMeta{TableMeta: table, Id: 20, Name: "p", Range: sameRange, IsTemp: false}
		temp := &PartitionMeta{TableMeta: table, Id: 30, Name: "tp", Range: sameRange, IsTemp: true}
		table.PartitionIdMap[20] = formal
		table.PartitionIdMap[30] = temp
		table.registerPartitionRange(formal)
		table.registerPartitionRange(temp)
		meta.Tables[tableId] = table

		// Repeat across many iterations to ensure map iteration order never picks temp partition.
		for i := 0; i < 100; i++ {
			gotId, err := meta.GetPartitionIdByRange(tableId, sameRange)
			require.NoError(t, err)
			require.Equal(t, int64(20), gotId)
		}

		// GetPartitionIdByName resolves formal partition and still supports looking up temp partition by name.
		formalId, err := meta.GetPartitionIdByName(tableId, "p")
		require.NoError(t, err)
		require.Equal(t, int64(20), formalId)

		tempId, err := meta.GetPartitionIdByName(tableId, "tp")
		require.NoError(t, err)
		require.Equal(t, int64(30), tempId)
	})

	t.Run("lookupPartitionIdByRange_rejects_unmarked_ambiguity", func(t *testing.T) {
		partitions := map[int64]*PartitionMeta{
			20: {Id: 20, Name: "p", Range: sameRange, IsTemp: false},
			30: {Id: 30, Name: "tp", Range: sameRange, IsTemp: false},
		}
		for i := 0; i < 100; i++ {
			_, found, err := lookupPartitionIdByRange(partitions, dbId, tableId, sameRange)
			require.False(t, found)
			require.Error(t, err)
			require.True(t, errors.Is(err, errAmbiguousPartitionRange))
		}
	})

	t.Run("lookupPartitionIdByName_prefers_formal_over_same_name_temp", func(t *testing.T) {
		partitions := map[int64]*PartitionMeta{
			20: {Id: 20, Name: "dup_name", Range: sameRange, IsTemp: false},
			30: {Id: 30, Name: "dup_name", Range: sameRange, IsTemp: true},
		}
		for i := 0; i < 100; i++ {
			id, found, err := lookupPartitionIdByName(partitions, dbId, tableId, "dup_name")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, int64(20), id)
		}
	})
}
