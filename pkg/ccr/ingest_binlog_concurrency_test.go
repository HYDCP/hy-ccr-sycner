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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

type ingestMockBeRpc struct {
	be *base.Backend
	fn func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error)
}

func (m *ingestMockBeRpc) IngestBinlog(ctx context.Context, req *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	return m.fn(ctx, m.be, req)
}

type ingestMockRpcFactory struct {
	beFn func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error)
}

func (f *ingestMockRpcFactory) NewFeRpc(_ *base.Spec) (rpc.IFeRpc, error) {
	return nil, fmt.Errorf("unexpected NewFeRpc call in ingest concurrency test")
}

func (f *ingestMockRpcFactory) NewBeRpc(be *base.Backend) (rpc.IBeRpc, error) {
	return &ingestMockBeRpc{be: be, fn: f.beFn}, nil
}

func okIngestResp() *bestruct.TIngestBinlogResult_ {
	return &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{
			StatusCode: tstatus.TStatusCode_OK,
		},
	}
}

func saveAndSetTestIngestLimit(t *testing.T, limit int64) {
	t.Helper()
	prev := atomic.SwapInt64(&rpc.FlagMaxIngestConcurrencyPerBackend, limit)
	t.Cleanup(func() {
		atomic.StoreInt64(&rpc.FlagMaxIngestConcurrencyPerBackend, prev)
	})
}

func buildTestIngestBinlogJob(
	jobName string,
	ccrJob *Job,
	txnId int64,
	stid int64,
	numTablets int,
	numBackends int,
	replicasPerTablet int,
) (*IngestBinlogJob, []int64) {
	if ccrJob == nil {
		ccrJob = &Job{
			Name:               jobName,
			concurrencyManager: rpc.NewConcurrencyManager(),
		}
	}

	srcBackendMap := make(map[int64]*base.Backend, numBackends)
	destBackendMap := make(map[int64]*base.Backend, numBackends)
	destBackendIds := make([]int64, 0, numBackends)

	for b := 0; b < numBackends; b++ {
		srcId := int64(100 + b)
		destId := int64(200 + b)
		srcBackendMap[srcId] = &base.Backend{
			Id:       srcId,
			Host:     fmt.Sprintf("10.0.0.%d", b+1),
			BePort:   9060,
			HttpPort: 8040,
		}
		destBackendMap[destId] = &base.Backend{
			Id:       destId,
			Host:     fmt.Sprintf("10.0.1.%d", b+1),
			BePort:   9060,
			HttpPort: 8040,
		}
		destBackendIds = append(destBackendIds, destId)
	}

	ingestJob := &IngestBinlogJob{
		ccrJob:               ccrJob,
		factory:              ccrJob.factory,
		txnId:                txnId,
		srcBackendMap:        srcBackendMap,
		destBackendMap:       destBackendMap,
		commitInfosCollector: newCommitInfosCollector(),
		subTxnInfosCollector: newSubTxnInfosCollector(),
	}

	handlers := make([]*tabletIngestBinlogHandler, 0, numTablets)
	const binlogVersion int64 = 10
	for tIdx := 0; tIdx < numTablets; tIdx++ {
		srcTabletId := txnId*10000 + int64(tIdx)
		destTabletId := txnId*10000 + 5000 + int64(tIdx)

		srcReplicas := &btree.Map[int64, *ReplicaMeta]{}
		destReplicas := &btree.Map[int64, *ReplicaMeta]{}
		for r := 0; r < replicasPerTablet; r++ {
			srcBeId := int64(100 + (tIdx+r)%numBackends)
			destBeId := int64(200 + (tIdx+r)%numBackends)
			srcReplicaId := srcTabletId*10 + int64(r)
			destReplicaId := destTabletId*10 + int64(r)

			srcReplicas.Set(srcReplicaId, &ReplicaMeta{
				Id:        srcReplicaId,
				TabletId:  srcTabletId,
				BackendId: srcBeId,
				Version:   binlogVersion,
			})
			destReplicas.Set(destReplicaId, &ReplicaMeta{
				Id:        destReplicaId,
				TabletId:  destTabletId,
				BackendId: destBeId,
				Version:   binlogVersion - 1,
			})
		}

		handlers = append(handlers, &tabletIngestBinlogHandler{
			ingestJob:       ingestJob,
			binlogVersion:   binlogVersion,
			stid:            stid,
			srcTablet:       &TabletMeta{Id: srcTabletId, ReplicaMetas: srcReplicas},
			destTablet:      &TabletMeta{Id: destTabletId, ReplicaMetas: destReplicas},
			destPartitionId: 9001,
			destTableId:     8001,
		})
	}
	ingestJob.tabletIngestJobs = handlers
	return ingestJob, destBackendIds
}

func updateAtomicMax(target *atomic.Int64, candidate int64) {
	for {
		cur := target.Load()
		if candidate <= cur || target.CompareAndSwap(cur, candidate) {
			return
		}
	}
}

func TestIngestBinlogJobNonPositiveLimitDoesNotDeadlock(t *testing.T) {
	for _, invalidLimit := range []int64{0, -3} {
		t.Run(fmt.Sprintf("limit_%d", invalidLimit), func(t *testing.T) {
			saveAndSetTestIngestLimit(t, invalidLimit)

			var mu sync.Mutex
			inFlight := make(map[int64]int64)
			peak := make(map[int64]int64)

			ccrJob := &Job{
				Name:               "test-nonpositive-limit",
				concurrencyManager: rpc.NewConcurrencyManager(),
				factory: &Factory{
					IRpcFactory: &ingestMockRpcFactory{
						beFn: func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error) {
							mu.Lock()
							inFlight[be.Id]++
							if inFlight[be.Id] > peak[be.Id] {
								peak[be.Id] = inFlight[be.Id]
							}
							mu.Unlock()

							time.Sleep(time.Millisecond)

							mu.Lock()
							inFlight[be.Id]--
							mu.Unlock()
							return okIngestResp(), nil
						},
					},
				},
			}

			const numTablets = 6
			const numBackends = 2
			const replicasPerTablet = 2
			ingestJob, destBeIds := buildTestIngestBinlogJob(ccrJob.Name, ccrJob, 101, 0, numTablets, numBackends, replicasPerTablet)

			done := make(chan struct{})
			go func() {
				ingestJob.Ingest(context.Background())
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("Ingest deadlocked when FlagMaxIngestConcurrencyPerBackend=%d", invalidLimit)
			}

			require.NoError(t, ingestJob.Error())
			require.Len(t, ingestJob.GetTabletCommitInfos(), numTablets*replicasPerTablet)
			for _, beId := range destBeIds {
				require.Equal(t, int64(1), peak[beId], "fallback limit must serialize per backend at 1")
				require.Equal(t, int64(0), ccrJob.concurrencyManager.GetWindow(beId).Inflights())
			}
		})
	}
}

func TestIngestBinlogJobBoundedConcurrencyAndGoroutinePeak(t *testing.T) {
	const limit int64 = 2
	const numTablets = 80
	const numBackends = 3
	const replicasPerTablet = 3
	const totalReplicas = numTablets * replicasPerTablet // 240 replicas (old code fanned out 80+240=320 goroutines)

	saveAndSetTestIngestLimit(t, limit)

	var mu sync.Mutex
	inFlight := make(map[int64]int64)
	peakPerBackend := make(map[int64]int64)
	var peakGoroutineDelta atomic.Int64
	var completed atomic.Int64

	runtime.GC()
	baseGoroutines := int64(runtime.NumGoroutine())

	ccrJob := &Job{
		Name:               "test-bounded-concurrency",
		concurrencyManager: rpc.NewConcurrencyManager(),
		factory: &Factory{
			IRpcFactory: &ingestMockRpcFactory{
				beFn: func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error) {
					mu.Lock()
					inFlight[be.Id]++
					if inFlight[be.Id] > peakPerBackend[be.Id] {
						peakPerBackend[be.Id] = inFlight[be.Id]
					}
					mu.Unlock()

					delta := int64(runtime.NumGoroutine()) - baseGoroutines
					updateAtomicMax(&peakGoroutineDelta, delta)

					time.Sleep(2 * time.Millisecond)

					mu.Lock()
					inFlight[be.Id]--
					mu.Unlock()
					completed.Add(1)
					return okIngestResp(), nil
				},
			},
		},
	}

	ingestJob, destBeIds := buildTestIngestBinlogJob(ccrJob.Name, ccrJob, 202, 555, numTablets, numBackends, replicasPerTablet)
	ingestJob.Ingest(context.Background())

	require.NoError(t, ingestJob.Error())
	require.Equal(t, int64(totalReplicas), completed.Load())
	require.Len(t, ingestJob.GetTabletCommitInfos(), totalReplicas)

	subTxnInfos := ingestJob.GetSubTxnInfos()
	require.Len(t, subTxnInfos, 1)
	require.Equal(t, int64(555), subTxnInfos[0].GetSubTxnId())
	require.Len(t, subTxnInfos[0].GetTabletCommitInfos(), totalReplicas)

	// Verify unique (tabletId, backendId) pairs are all present.
	seen := make(map[string]struct{}, totalReplicas)
	for _, ci := range ingestJob.GetTabletCommitInfos() {
		key := fmt.Sprintf("%d:%d", ci.GetTabletId(), ci.GetBackendId())
		seen[key] = struct{}{}
	}
	require.Len(t, seen, totalReplicas)

	for _, beId := range destBeIds {
		require.LessOrEqual(t, peakPerBackend[beId], limit, "backend %d exceeded per-BE concurrency limit", beId)
		require.GreaterOrEqual(t, peakPerBackend[beId], int64(2), "backend %d should utilize concurrency > 1", beId)
		require.Equal(t, int64(0), ccrJob.concurrencyManager.GetWindow(beId).Inflights())
	}

	// With bounded per-BE acquire-before-spawn, expected delta is ~ numBackends*(1+limit) = 9.
	// Unbounded fan-out would create numTablets*(1+replicasPerTablet) = 320 goroutines.
	require.Less(t, peakGoroutineDelta.Load(), int64(60),
		"goroutine delta %d must stay bounded instead of fanning out %d tablet/replica goroutines",
		peakGoroutineDelta.Load(), numTablets*(1+replicasPerTablet))
}

func TestIngestBinlogJobCancelUnblocksWaitersWithoutAffectingOtherJobs(t *testing.T) {
	const limit int64 = 2
	const numTablets = 20
	const numBackends = 2
	const replicasPerTablet = 2

	saveAndSetTestIngestLimit(t, limit)

	releaseSlowBE := make(chan struct{})
	var jobAStarted atomic.Int64
	var jobBStarted atomic.Int64

	makeFactory := func(counter *atomic.Int64) *Factory {
		return &Factory{
			IRpcFactory: &ingestMockRpcFactory{
				beFn: func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error) {
					counter.Add(1)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseSlowBE:
						return okIngestResp(), nil
					}
				},
			},
		}
	}

	ccrJobA := &Job{
		Name:               "job-a-canceled",
		concurrencyManager: rpc.NewConcurrencyManager(),
		factory:            makeFactory(&jobAStarted),
	}
	ccrJobB := &Job{
		Name:               "job-b-continues",
		concurrencyManager: rpc.NewConcurrencyManager(),
		factory:            makeFactory(&jobBStarted),
	}

	ingestA, beIdsA := buildTestIngestBinlogJob(ccrJobA.Name, ccrJobA, 301, 0, numTablets, numBackends, replicasPerTablet)
	ingestB, beIdsB := buildTestIngestBinlogJob(ccrJobB.Name, ccrJobB, 302, 0, numTablets, numBackends, replicasPerTablet)

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	doneA := make(chan struct{})
	go func() {
		ingestA.Ingest(ctxA)
		close(doneA)
	}()

	doneB := make(chan struct{})
	go func() {
		ingestB.Ingest(context.Background())
		close(doneB)
	}()

	// Wait until both jobs saturate all BE windows on the slow BE.
	wantSaturated := int64(numBackends) * limit
	require.Eventually(t, func() bool {
		return jobAStarted.Load() == wantSaturated && jobBStarted.Load() == wantSaturated
	}, 3*time.Second, 5*time.Millisecond)

	// Cancel job A while job B keeps waiting on the slow BE.
	cancelA()

	select {
	case <-doneA:
	case <-time.After(3 * time.Second):
		t.Fatal("canceled ingest job A did not exit promptly")
	}

	require.ErrorIs(t, ingestA.Error(), context.Canceled)
	for _, beId := range beIdsA {
		require.Equal(t, int64(0), ccrJobA.concurrencyManager.GetWindow(beId).Inflights(),
			"canceled job A must release all acquired permits")
	}
	// Ensure job A did not dispatch remaining queued replicas after cancel.
	require.Equal(t, wantSaturated, jobAStarted.Load())

	// Unblock slow BE; job B must complete all replicas cleanly.
	close(releaseSlowBE)
	select {
	case <-doneB:
	case <-time.After(5 * time.Second):
		t.Fatal("uncanceled ingest job B did not finish after slow BE resumed")
	}

	require.NoError(t, ingestB.Error())
	require.Len(t, ingestB.GetTabletCommitInfos(), numTablets*replicasPerTablet)
	for _, beId := range beIdsB {
		require.Equal(t, int64(0), ccrJobB.concurrencyManager.GetWindow(beId).Inflights())
	}
}

func TestIngestBinlogJobSharedWindowConcurrentTxnsAndCancel(t *testing.T) {
	const limit int64 = 2
	const numTablets = 15
	const numBackends = 2
	const replicasPerTablet = 2

	saveAndSetTestIngestLimit(t, limit)

	var mu sync.Mutex
	inFlight := make(map[int64]int64)
	peakPerBackend := make(map[int64]int64)

	txn1Hold := make(chan struct{})
	var txn1Active atomic.Int64

	ccrJob := &Job{
		Name:               "job-shared-window",
		concurrencyManager: rpc.NewConcurrencyManager(),
		factory: &Factory{
			IRpcFactory: &ingestMockRpcFactory{
				beFn: func(ctx context.Context, be *base.Backend, req *bestruct.TIngestBinlogRequest) (*bestruct.TIngestBinlogResult_, error) {
					mu.Lock()
					inFlight[be.Id]++
					if inFlight[be.Id] > peakPerBackend[be.Id] {
						peakPerBackend[be.Id] = inFlight[be.Id]
					}
					mu.Unlock()
					defer func() {
						mu.Lock()
						inFlight[be.Id]--
						mu.Unlock()
					}()

					if req.GetTxnId() == 401 {
						txn1Active.Add(1)
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						case <-txn1Hold:
							return okIngestResp(), nil
						}
					}

					time.Sleep(time.Millisecond)
					return okIngestResp(), nil
				},
			},
		},
	}

	// Two concurrent txns in the same job share ccrJob.concurrencyManager.
	ingestTxn1, destBeIds := buildTestIngestBinlogJob(ccrJob.Name, ccrJob, 401, 0, numTablets, numBackends, replicasPerTablet)
	ingestTxn2, _ := buildTestIngestBinlogJob(ccrJob.Name, ccrJob, 402, 0, numTablets, numBackends, replicasPerTablet)

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	done1 := make(chan struct{})
	go func() {
		ingestTxn1.Ingest(ctx1)
		close(done1)
	}()

	// Let txn1 saturate all BE permits first.
	require.Eventually(t, func() bool {
		return txn1Active.Load() == int64(numBackends)*limit
	}, 3*time.Second, 5*time.Millisecond)

	// Launch txn2 against the same shared windows; it must wait until txn1 releases slots.
	done2 := make(chan struct{})
	go func() {
		ingestTxn2.Ingest(context.Background())
		close(done2)
	}()

	// Cancel txn1; its permits must be released once so txn2 can acquire and complete.
	cancel1()

	select {
	case <-done1:
	case <-time.After(3 * time.Second):
		t.Fatal("txn1 did not exit after cancel")
	}
	require.ErrorIs(t, ingestTxn1.Error(), context.Canceled)

	select {
	case <-done2:
	case <-time.After(5 * time.Second):
		t.Fatal("txn2 did not complete after txn1 released shared permits")
	}

	require.NoError(t, ingestTxn2.Error())
	require.Len(t, ingestTxn2.GetTabletCommitInfos(), numTablets*replicasPerTablet)

	for _, beId := range destBeIds {
		require.LessOrEqual(t, peakPerBackend[beId], limit,
			"shared window must enforce per-BE limit across concurrent txns")
		require.Equal(t, int64(0), ccrJob.concurrencyManager.GetWindow(beId).Inflights())
	}
}
