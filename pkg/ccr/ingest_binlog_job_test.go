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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	bestruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/backendservice"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

const (
	testSubTxnCount       = 8
	testTabletsPerSubTxn  = 3
	testSubTxnInfosRounds = 200
	testFirstSubTxnId     = int64(10001)
)

// testSubTxnId returns the dest sub txn id of the i-th statement; the dest FE
// allocates them in ascending order, the first one is the txn id itself.
func testSubTxnId(i int) int64 {
	return testFirstSubTxnId + int64(i)*7
}

func testSubTxnTableId(i int) int64 {
	return 20000 + int64(testSubTxnCount-i)
}

func testSubTxnTabletId(i, k int) int64 {
	return testSubTxnId(i)*100 + int64(k)
}

func testSubTxnCommitInfo(i, k int) *ttypes.TTabletCommitInfo {
	return &ttypes.TTabletCommitInfo{
		TabletId:  testSubTxnTabletId(i, k),
		BackendId: int64(k),
	}
}

// requireSubTxnInfosInStatementOrder checks that SubTxnInfos returns all sub
// txns in ascending sub txn id order, each with its own table id and all the
// tablet commit infos appended for it, on every call.
func requireSubTxnInfosInStatementOrder(t *testing.T, c *subTxnInfosCollector) {
	t.Helper()

	for round := 0; round < testSubTxnInfosRounds; round++ {
		subTxnInfos := c.SubTxnInfos()
		require.Len(t, subTxnInfos, testSubTxnCount)

		gotIds := make([]int64, 0, len(subTxnInfos))
		for _, info := range subTxnInfos {
			gotIds = append(gotIds, info.GetSubTxnId())
		}
		wantIds := make([]int64, 0, testSubTxnCount)
		for i := 0; i < testSubTxnCount; i++ {
			wantIds = append(wantIds, testSubTxnId(i))
		}
		require.Equal(t, wantIds, gotIds, "round %d: sub txns are not in ascending sub txn id order", round)

		for i, info := range subTxnInfos {
			requireSubTxnInfoContent(t, i, info)
		}
	}
}

func requireSubTxnInfoContent(t *testing.T, i int, info *festruct.TSubTxnInfo) {
	t.Helper()

	require.True(t, info.IsSetSubTxnId())
	require.True(t, info.IsSetTableId())
	require.Equal(t, testSubTxnId(i), info.GetSubTxnId())
	require.Equal(t, testSubTxnTableId(i), info.GetTableId())

	gotTablets := make([]int64, 0, len(info.GetTabletCommitInfos()))
	for _, commitInfo := range info.GetTabletCommitInfos() {
		gotTablets = append(gotTablets, commitInfo.GetTabletId())
	}
	wantTablets := make([]int64, 0, testTabletsPerSubTxn)
	for k := 0; k < testTabletsPerSubTxn; k++ {
		wantTablets = append(wantTablets, testSubTxnTabletId(i, k))
	}
	// Tablets of one sub txn may be appended in any order by the concurrent
	// tablet handlers; only the set matters.
	require.ElementsMatch(t, wantTablets, gotTablets, "sub txn %d", info.GetSubTxnId())
}

// The commit infos are appended in descending sub txn id order, one tablet at
// a time, interleaving the sub txns.
func TestSubTxnInfosOrderedBySubTxnIdDescendingAppend(t *testing.T) {
	c := newSubTxnInfosCollector()
	for k := 0; k < testTabletsPerSubTxn; k++ {
		for i := testSubTxnCount - 1; i >= 0; i-- {
			c.appendSubTxnCommitInfos(testSubTxnId(i), testSubTxnTableId(i), testSubTxnCommitInfo(i, k))
		}
	}

	requireSubTxnInfosInStatementOrder(t, c)
}

// The commit infos are appended from concurrent goroutines, as the tablet
// ingest handlers do in the real job when tablets finish.
func TestSubTxnInfosOrderedBySubTxnIdConcurrentAppend(t *testing.T) {
	c := newSubTxnInfosCollector()

	var wg sync.WaitGroup
	for i := testSubTxnCount - 1; i >= 0; i-- {
		for k := 0; k < testTabletsPerSubTxn; k++ {
			wg.Add(1)
			go func(i, k int) {
				defer wg.Done()
				c.appendSubTxnCommitInfos(testSubTxnId(i), testSubTxnTableId(i), testSubTxnCommitInfo(i, k))
			}(i, k)
		}
	}
	wg.Wait()

	requireSubTxnInfosInStatementOrder(t, c)
}

func TestClassifyIngestBinlogRespError(t *testing.T) {
	req := &bestruct.TIngestBinlogRequest{}

	// OK -> nil
	okResp := &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
	}
	require.NoError(t, classifyIngestBinlogRespError(req, okResp))

	// TABLET_MISSING -> xerror.Meta (triggers retry + snapshot recovery rather than endless BE retry loop)
	missingResp := &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{
			StatusCode: tstatus.TStatusCode_TABLET_MISSING,
			ErrorMsgs:  []string{"tablet 1001 not found"},
		},
	}
	err := classifyIngestBinlogRespError(req, missingResp)
	require.Error(t, err)
	require.True(t, xerror.IsCategory(err, xerror.Meta), "TABLET_MISSING must be xerror.Meta, got %v", err)

	// Other non-OK BE status -> xerror.BE
	beResp := &bestruct.TIngestBinlogResult_{
		Status: &tstatus.TStatus{
			StatusCode: tstatus.TStatusCode_INTERNAL_ERROR,
			ErrorMsgs:  []string{"disk io error"},
		},
	}
	err = classifyIngestBinlogRespError(req, beResp)
	require.Error(t, err)
	require.True(t, xerror.IsCategory(err, xerror.BE), "INTERNAL_ERROR must be xerror.BE, got %v", err)

	// Missing status -> xerror.BE
	err = classifyIngestBinlogRespError(req, &bestruct.TIngestBinlogResult_{})
	require.Error(t, err)
	require.True(t, xerror.IsCategory(err, xerror.BE))
}

func TestIngestBinlogJobSetErrorPreservesRootCauseAndMetaPriority(t *testing.T) {
	t.Run("meta_not_overwritten_by_cancel_or_be", func(t *testing.T) {
		job := &IngestBinlogJob{}
		metaErr := xerror.XWrapf(errBackendNotFound, "backend id: 100")
		beErr := xerror.Errorf(xerror.BE, "secondary be err")

		job.setError(metaErr)
		job.setError(context.Canceled)
		job.setError(beErr)

		require.Equal(t, metaErr, job.Error())
		require.True(t, xerror.IsCategory(job.Error(), xerror.Meta))
	})

	t.Run("first_be_error_not_overwritten_by_cancel_or_second_be", func(t *testing.T) {
		job := &IngestBinlogJob{}
		firstErr := xerror.Errorf(xerror.BE, "first be err")
		secondErr := xerror.Errorf(xerror.BE, "second be err")

		job.setError(firstErr)
		job.setError(context.Canceled)
		job.setError(secondErr)

		require.Equal(t, firstErr, job.Error())
	})

	t.Run("meta_error_overrides_prior_non_meta", func(t *testing.T) {
		job := &IngestBinlogJob{}
		beErr := xerror.Errorf(xerror.BE, "be err")
		metaErr := xerror.Errorf(xerror.Meta, "tablet missing")

		job.setError(beErr)
		job.setError(metaErr)

		require.Equal(t, metaErr, job.Error())
		require.True(t, xerror.IsCategory(job.Error(), xerror.Meta))
	})

	t.Run("concrete_error_overrides_prior_cancel", func(t *testing.T) {
		job := &IngestBinlogJob{}
		wrappedCancel := xerror.Wrapf(context.Canceled, xerror.Normal, "canceled")
		beErr := xerror.Errorf(xerror.BE, "real root cause")

		job.setError(wrappedCancel)
		job.setError(beErr)

		require.Equal(t, beErr, job.Error())
	})

	t.Run("concurrent_set_error_no_race", func(t *testing.T) {
		job := &IngestBinlogJob{}
		metaErr := xerror.Errorf(xerror.Meta, "tablet missing")
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx == 5 {
					job.setError(metaErr)
				} else if idx%2 == 0 {
					job.setError(context.Canceled)
				} else {
					job.setError(xerror.Errorf(xerror.BE, "be err %d", idx))
				}
				_ = job.Error()
			}(i)
		}
		wg.Wait()
		require.True(t, xerror.IsCategory(job.Error(), xerror.Meta))
	})
}

type stubBeRpcFactory struct {
	rpc.IRpcFactory
	newBeRpcFn func(*base.Backend) (rpc.IBeRpc, error)
}

func (f *stubBeRpcFactory) NewBeRpc(be *base.Backend) (rpc.IBeRpc, error) {
	return f.newBeRpcFn(be)
}

type stubBeRpc struct {
	ingestFn func(context.Context, *bestruct.TIngestBinlogRequest, ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error)
}

func (s *stubBeRpc) IngestBinlog(ctx context.Context, req *bestruct.TIngestBinlogRequest, opts ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
	return s.ingestFn(ctx, req, opts...)
}

func withNoopJobGls(t *testing.T) {
	t.Helper()
	old := bindJobGls
	bindJobGls = func(string) func() { return func() {} }
	t.Cleanup(func() { bindJobGls = old })
}

func TestIngestBinlogJobTabletMissingCancelsWaitingReplicasAndKeepsMetaError(t *testing.T) {
	withNoopJobGls(t)
	oldLimit := rpc.FlagMaxIngestConcurrencyPerBackend
	rpc.FlagMaxIngestConcurrencyPerBackend = 1
	defer func() { rpc.FlagMaxIngestConcurrencyPerBackend = oldLimit }()

	var slowObservedCancel atomic.Bool
	slowStarted := make(chan struct{})

	beFactory := &stubBeRpcFactory{
		newBeRpcFn: func(be *base.Backend) (rpc.IBeRpc, error) {
			if be.Id == 101 {
				return &stubBeRpc{
					ingestFn: func(ctx context.Context, _ *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
						// Wait until slow replica starts so we verify sibling cancellation.
						select {
						case <-slowStarted:
						case <-time.After(time.Second):
						}
						return &bestruct.TIngestBinlogResult_{
							Status: &tstatus.TStatus{
								StatusCode: tstatus.TStatusCode_TABLET_MISSING,
								ErrorMsgs:  []string{"tablet missing on be 101"},
							},
						}, nil
					},
				}, nil
			}
			// Backend 102 blocks until ctx is canceled (would otherwise hang).
			return &stubBeRpc{
				ingestFn: func(ctx context.Context, _ *bestruct.TIngestBinlogRequest, _ ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
					close(slowStarted)
					<-ctx.Done()
					slowObservedCancel.Store(true)
					return nil, xerror.Wrapf(ctx.Err(), xerror.Normal, "canceled")
				},
			}, nil
		},
	}

	cm := rpc.NewConcurrencyManager()
	// Pre-occupy backend 103's single concurrency slot to verify waiting Acquire also unblocks.
	be103Window := cm.GetWindow(103)
	require.NoError(t, be103Window.Acquire(context.Background()))
	defer be103Window.Release()

	ccrJob := &Job{
		Name:               "test_tablet_missing_cancel",
		factory:            &Factory{IRpcFactory: beFactory},
		concurrencyManager: cm,
	}

	srcReplicas := btree.NewMap[int64, *ReplicaMeta](8)
	srcReplicas.Set(1, &ReplicaMeta{Id: 1, TabletId: 10, BackendId: 1, Version: 10})
	srcTablet := &TabletMeta{Id: 10, ReplicaMetas: srcReplicas}

	destReplicas := btree.NewMap[int64, *ReplicaMeta](8)
	destReplicas.Set(11, &ReplicaMeta{Id: 11, TabletId: 20, BackendId: 101})
	destReplicas.Set(12, &ReplicaMeta{Id: 12, TabletId: 20, BackendId: 102})
	destReplicas.Set(13, &ReplicaMeta{Id: 13, TabletId: 20, BackendId: 103})
	destTablet := &TabletMeta{Id: 20, ReplicaMetas: destReplicas}

	ingestJob := &IngestBinlogJob{
		ccrJob:               ccrJob,
		factory:              ccrJob.factory,
		txnId:                999,
		srcBackendMap:        map[int64]*base.Backend{1: {Id: 1, Host: "10.0.0.1", HttpPort: 8040}},
		destBackendMap:       map[int64]*base.Backend{101: {Id: 101, Host: "10.0.1.1", BePort: 9060}, 102: {Id: 102, Host: "10.0.1.2", BePort: 9060}, 103: {Id: 103, Host: "10.0.1.3", BePort: 9060}},
		commitInfosCollector: newCommitInfosCollector(),
		subTxnInfosCollector: newSubTxnInfosCollector(),
	}
	handler := &tabletIngestBinlogHandler{
		ingestJob:            ingestJob,
		binlogVersion:        5,
		srcTablet:            srcTablet,
		destTablet:           destTablet,
		destPartitionId:      30,
		destTableId:          40,
		commitInfosCollector: newCommitInfosCollector(),
		subTxnInfosCollector: newSubTxnInfosCollector(),
	}
	ingestJob.tabletIngestJobs = []*tabletIngestBinlogHandler{handler}

	done := make(chan struct{})
	go func() {
		ingestJob.Ingest(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("IngestBinlogJob did not exit after TABLET_MISSING canceled waiting replicas")
	}

	require.True(t, slowObservedCancel.Load(), "slow replica RPC should be canceled immediately")
	require.True(t, handler.cancel.Load(), "handler cancel flag should be set")
	require.Error(t, ingestJob.Error())
	require.True(t, xerror.IsCategory(ingestJob.Error(), xerror.Meta),
		"root cause must remain xerror.Meta (TABLET_MISSING), got %v", ingestJob.Error())
}

func TestIngestBinlogJobRespectsExternalContextCancelDuringAcquire(t *testing.T) {
	withNoopJobGls(t)
	oldLimit := rpc.FlagMaxIngestConcurrencyPerBackend
	rpc.FlagMaxIngestConcurrencyPerBackend = 1
	defer func() { rpc.FlagMaxIngestConcurrencyPerBackend = oldLimit }()

	cm := rpc.NewConcurrencyManager()
	w := cm.GetWindow(201)
	require.NoError(t, w.Acquire(context.Background()))
	defer w.Release()

	beFactory := &stubBeRpcFactory{
		newBeRpcFn: func(*base.Backend) (rpc.IBeRpc, error) {
			return &stubBeRpc{
				ingestFn: func(context.Context, *bestruct.TIngestBinlogRequest, ...rpc.BeRpcOption) (*bestruct.TIngestBinlogResult_, error) {
					t.Error("IngestBinlog should not be called when Acquire is canceled")
					return &bestruct.TIngestBinlogResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			}, nil
		},
	}

	ccrJob := &Job{
		Name:               "test_ext_cancel",
		factory:            &Factory{IRpcFactory: beFactory},
		concurrencyManager: cm,
	}

	srcReplicas := btree.NewMap[int64, *ReplicaMeta](8)
	srcReplicas.Set(1, &ReplicaMeta{Id: 1, TabletId: 10, BackendId: 1, Version: 10})
	destReplicas := btree.NewMap[int64, *ReplicaMeta](8)
	destReplicas.Set(11, &ReplicaMeta{Id: 11, TabletId: 20, BackendId: 201})

	ingestJob := &IngestBinlogJob{
		ccrJob:               ccrJob,
		factory:              ccrJob.factory,
		txnId:                1000,
		srcBackendMap:        map[int64]*base.Backend{1: {Id: 1, Host: "10.0.0.1", HttpPort: 8040}},
		destBackendMap:       map[int64]*base.Backend{201: {Id: 201, Host: "10.0.2.1", BePort: 9060}},
		commitInfosCollector: newCommitInfosCollector(),
		subTxnInfosCollector: newSubTxnInfosCollector(),
	}
	ingestJob.tabletIngestJobs = []*tabletIngestBinlogHandler{
		{
			ingestJob:            ingestJob,
			binlogVersion:        5,
			srcTablet:            &TabletMeta{Id: 10, ReplicaMetas: srcReplicas},
			destTablet:           &TabletMeta{Id: 20, ReplicaMetas: destReplicas},
			destPartitionId:      30,
			destTableId:          40,
			commitInfosCollector: newCommitInfosCollector(),
			subTxnInfosCollector: newSubTxnInfosCollector(),
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		ingestJob.Ingest(ctx)
		close(done)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Ingest did not exit after external ctx cancellation")
	}
	require.ErrorIs(t, ingestJob.Error(), context.Canceled)
}
