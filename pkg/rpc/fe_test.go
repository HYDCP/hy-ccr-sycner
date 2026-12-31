// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License

package rpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cloudwego/kitex/client/callopt"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	feservice "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	festruct_types "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

// fakeFeClient only implements the methods used by the tests, calling any
// other method of the embedded nil IFeRpc panics.
type fakeFeClient struct {
	IFeRpc
	addr      string
	calls     int
	getBinlog func() (*festruct.TGetBinlogResult_, error)
}

func (c *fakeFeClient) Address() string {
	return c.addr
}

func (c *fakeFeClient) GetBinlog(*base.Spec, int64, int64) (*festruct.TGetBinlogResult_, error) {
	c.calls++
	return c.getBinlog()
}

func notMasterResult(master *festruct_types.TNetworkAddress) *festruct.TGetBinlogResult_ {
	return &festruct.TGetBinlogResult_{
		Status:        &tstatus.TStatus{StatusCode: tstatus.TStatusCode_NOT_MASTER},
		MasterAddress: master,
	}
}

func newTestFeRpc(master IFeRpc, others ...IFeRpc) *FeRpc {
	clients := map[string]IFeRpc{master.Address(): master}
	for _, client := range others {
		clients[client.Address()] = client
	}
	return &FeRpc{
		spec:          &base.Spec{},
		masterClient:  master,
		clients:       clients,
		cachedFeAddrs: map[string]bool{},
	}
}

// A FE which is not ready (master election in progress, meta out of date)
// answers NOT_MASTER without the master address. It is a transient state, the
// error must not be a panic error, otherwise the job never syncs again.
func TestNotMasterWithoutMasterAddressIsRecoverable(t *testing.T) {
	follower := &fakeFeClient{addr: "follower:9020"}
	follower.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
		return notMasterResult(nil), nil
	}
	feRpc := newTestFeRpc(follower)

	_, err := feRpc.GetBinlog(&base.Spec{}, 1, 1)
	if err == nil {
		t.Fatalf("expect an error, the fe is not master")
	}
	if !errors.Is(err, ErrFeNotMasterCompatible) {
		t.Fatalf("expect ErrFeNotMasterCompatible, got: %+v", err)
	}

	var xerr *xerror.XError
	if !errors.As(err, &xerr) {
		t.Fatalf("expect an xerror, got: %+v", err)
	}
	if xerr.IsPanic() {
		t.Fatalf("NOT_MASTER without master address must be recoverable, got panic error: %+v", err)
	}
	if !xerr.IsRecoverable() {
		t.Fatalf("expect a recoverable error, got: %+v", err)
	}
}

// Once the FE is ready and reports the master address, the next call is
// redirected to the new master and succeeds.
func TestRedirectToMasterAfterFeBecomesReady(t *testing.T) {
	master := &fakeFeClient{addr: "master:9020"}
	master.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
		return &festruct.TGetBinlogResult_{
			Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		}, nil
	}

	ready := false
	follower := &fakeFeClient{addr: "follower:9020"}
	follower.getBinlog = func() (*festruct.TGetBinlogResult_, error) {
		if !ready {
			return notMasterResult(nil), nil
		}
		return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "master", Port: 9020}), nil
	}

	// the follower is the only known fe, like a job created with one fe address
	feRpc := newTestFeRpc(follower)

	if _, err := feRpc.GetBinlog(&base.Spec{}, 1, 1); err == nil {
		t.Fatalf("expect an error, the follower is not ready")
	}
	if master.calls != 0 {
		t.Fatalf("master should not be called, calls: %d", master.calls)
	}

	// the follower is ready now, register the master client to avoid a real connection
	ready = true
	feRpc.addClient(master)

	resp, err := feRpc.GetBinlog(&base.Spec{}, 1, 1)
	if err != nil {
		t.Fatalf("expect redirect to master and succeed, got: %+v", err)
	}
	if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
		t.Fatalf("expect OK, got: %s", resp.GetStatus().GetStatusCode())
	}
	if master.calls != 1 {
		t.Fatalf("expect master called once, calls: %d", master.calls)
	}
	if feRpc.getMasterClient().Address() != master.Address() {
		t.Fatalf("expect master client switched to %s, got: %s", master.Address(), feRpc.getMasterClient().Address())
	}
}

type fakeWriteFeClient struct {
	IFeRpc
	addr             string
	calls            int32
	beginFn          func() (*festruct.TBeginTxnResult_, error)
	beginTxnInsertFn func() (*festruct.TBeginTxnResult_, error)
	commitFn         func() (*festruct.TCommitTxnResult_, error)
	commitTxnInsFn   func() (*festruct.TCommitTxnResult_, error)
}

func (c *fakeWriteFeClient) Address() string { return c.addr }

func (c *fakeWriteFeClient) BeginTransaction(*base.Spec, string, []int64) (*festruct.TBeginTxnResult_, error) {
	atomic.AddInt32(&c.calls, 1)
	return c.beginFn()
}

func (c *fakeWriteFeClient) BeginTransactionForTxnInsert(*base.Spec, string, []int64, int64) (*festruct.TBeginTxnResult_, error) {
	atomic.AddInt32(&c.calls, 1)
	return c.beginTxnInsertFn()
}

func (c *fakeWriteFeClient) CommitTransaction(*base.Spec, int64, []*festruct_types.TTabletCommitInfo, bool, ...*festruct.TCcrPartitionSource) (*festruct.TCommitTxnResult_, error) {
	atomic.AddInt32(&c.calls, 1)
	return c.commitFn()
}

func (c *fakeWriteFeClient) CommitTransactionForTxnInsert(*base.Spec, int64, bool, []*festruct.TSubTxnInfo) (*festruct.TCommitTxnResult_, error) {
	atomic.AddInt32(&c.calls, 1)
	return c.commitTxnInsFn()
}

func TestNonIdempotentWriteRpcDoesNotRetryOnPostSendNetworkReset(t *testing.T) {
	postSendErrs := []struct {
		name string
		err  error
	}{
		{"kitex_remote_conn_reset", kerrors.ErrRemoteOrNetwork.WithCause(errors.New("connection reset by peer"))},
		{"plain_conn_reset", errors.New("connection reset by peer")},
		{"closed_by_peer", errors.New("connection has been closed by peer")},
		{"closed_network_conn", errors.New("use of closed network connection")},
		{"read_op_error", &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}},
	}

	for _, tc := range postSendErrs {
		t.Run("commit_"+tc.name, func(t *testing.T) {
			fe1 := &fakeWriteFeClient{
				addr: "10.0.0.1:9020",
				commitFn: func() (*festruct.TCommitTxnResult_, error) {
					return nil, tc.err
				},
			}
			fe2 := &fakeWriteFeClient{
				addr: "10.0.0.2:9020",
				commitFn: func() (*festruct.TCommitTxnResult_, error) {
					return &festruct.TCommitTxnResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			}
			feRpc := newTestFeRpc(fe1, fe2)

			_, err := feRpc.CommitTransaction(&base.Spec{}, 701, nil, true)
			if err == nil {
				t.Fatalf("expected error on post-send network reset, got nil")
			}
			if atomic.LoadInt32(&fe1.calls) != 1 {
				t.Fatalf("expected fe1 called once, got %d", atomic.LoadInt32(&fe1.calls))
			}
			if atomic.LoadInt32(&fe2.calls) != 0 {
				t.Fatalf("must not retry CommitTransaction on fe2 after post-send error, got %d calls", atomic.LoadInt32(&fe2.calls))
			}
		})

		t.Run("begin_"+tc.name, func(t *testing.T) {
			fe1 := &fakeWriteFeClient{
				addr: "10.0.0.1:9020",
				beginFn: func() (*festruct.TBeginTxnResult_, error) {
					return nil, tc.err
				},
			}
			fe2 := &fakeWriteFeClient{
				addr: "10.0.0.2:9020",
				beginFn: func() (*festruct.TBeginTxnResult_, error) {
					return &festruct.TBeginTxnResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			}
			feRpc := newTestFeRpc(fe1, fe2)

			_, err := feRpc.BeginTransaction(&base.Spec{}, "lbl-101", []int64{11})
			if err == nil {
				t.Fatalf("expected error on post-send network reset, got nil")
			}
			if atomic.LoadInt32(&fe1.calls) != 1 || atomic.LoadInt32(&fe2.calls) != 0 {
				t.Fatalf("must not retry BeginTransaction after post-send error, fe1=%d fe2=%d",
					atomic.LoadInt32(&fe1.calls), atomic.LoadInt32(&fe2.calls))
			}
		})
	}

	t.Run("commit_txn_insert_no_retry_on_conn_reset", func(t *testing.T) {
		fe1 := &fakeWriteFeClient{
			addr: "10.0.0.1:9020",
			commitTxnInsFn: func() (*festruct.TCommitTxnResult_, error) {
				return nil, kerrors.ErrRemoteOrNetwork.WithCause(errors.New("connection reset by peer"))
			},
		}
		fe2 := &fakeWriteFeClient{
			addr: "10.0.0.2:9020",
			commitTxnInsFn: func() (*festruct.TCommitTxnResult_, error) {
				return &festruct.TCommitTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}
		feRpc := newTestFeRpc(fe1, fe2)

		_, err := feRpc.CommitTransactionForTxnInsert(&base.Spec{}, 701, true, nil)
		if err == nil {
			t.Fatalf("expected error, got nil")
		}
		if atomic.LoadInt32(&fe1.calls) != 1 || atomic.LoadInt32(&fe2.calls) != 0 {
			t.Fatalf("expected fe1=1 fe2=0, got fe1=%d fe2=%d", atomic.LoadInt32(&fe1.calls), atomic.LoadInt32(&fe2.calls))
		}
	})

	t.Run("begin_txn_insert_no_retry_on_conn_reset", func(t *testing.T) {
		fe1 := &fakeWriteFeClient{
			addr: "10.0.0.1:9020",
			beginTxnInsertFn: func() (*festruct.TBeginTxnResult_, error) {
				return nil, kerrors.ErrRemoteOrNetwork.WithCause(errors.New("connection reset by peer"))
			},
		}
		fe2 := &fakeWriteFeClient{
			addr: "10.0.0.2:9020",
			beginTxnInsertFn: func() (*festruct.TBeginTxnResult_, error) {
				return &festruct.TBeginTxnResult_{Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK}}, nil
			},
		}
		feRpc := newTestFeRpc(fe1, fe2)

		_, err := feRpc.BeginTransactionForTxnInsert(&base.Spec{}, "lbl-101", []int64{11}, 2)
		if err == nil {
			t.Fatalf("expected error, got nil")
		}
		if atomic.LoadInt32(&fe1.calls) != 1 || atomic.LoadInt32(&fe2.calls) != 0 {
			t.Fatalf("expected fe1=1 fe2=0, got fe1=%d fe2=%d", atomic.LoadInt32(&fe1.calls), atomic.LoadInt32(&fe2.calls))
		}
	})
}

func TestNonIdempotentWriteRpcRedirectsOnNotMasterAndPreSendErrors(t *testing.T) {
	t.Run("commit_redirects_on_NOT_MASTER", func(t *testing.T) {
		master := &fakeWriteFeClient{
			addr: "10.0.0.2:9020",
			commitFn: func() (*festruct.TCommitTxnResult_, error) {
				return &festruct.TCommitTxnResult_{
					Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				}, nil
			},
		}
		follower := &fakeWriteFeClient{
			addr: "10.0.0.1:9020",
			commitFn: func() (*festruct.TCommitTxnResult_, error) {
				return &festruct.TCommitTxnResult_{
					Status:        &tstatus.TStatus{StatusCode: tstatus.TStatusCode_NOT_MASTER},
					MasterAddress: &festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 9020},
				}, nil
			},
		}
		feRpc := newTestFeRpc(follower, master)

		resp, err := feRpc.CommitTransaction(&base.Spec{}, 701, nil, true)
		if err != nil {
			t.Fatalf("expected NOT_MASTER redirect to succeed, got err: %+v", err)
		}
		if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
			t.Fatalf("expected OK, got %v", resp.GetStatus().GetStatusCode())
		}
		if atomic.LoadInt32(&follower.calls) != 1 || atomic.LoadInt32(&master.calls) != 1 {
			t.Fatalf("expected follower=1 master=1, got follower=%d master=%d",
				atomic.LoadInt32(&follower.calls), atomic.LoadInt32(&master.calls))
		}
	})

	preSendErrs := []struct {
		name string
		err  error
	}{
		{"no_connection", kerrors.ErrNoConnection},
		{"get_connection", kerrors.ErrGetConnection},
		{"dial_refused", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}},
	}
	for _, tc := range preSendErrs {
		t.Run("begin_failover_on_"+tc.name, func(t *testing.T) {
			deadFe := &fakeWriteFeClient{
				addr: "10.0.0.1:9020",
				beginFn: func() (*festruct.TBeginTxnResult_, error) {
					return nil, tc.err
				},
			}
			liveFe := &fakeWriteFeClient{
				addr: "10.0.0.2:9020",
				beginFn: func() (*festruct.TBeginTxnResult_, error) {
					txnId := int64(801)
					return &festruct.TBeginTxnResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
						TxnId:  &txnId,
					}, nil
				},
			}
			feRpc := newTestFeRpc(deadFe, liveFe)

			resp, err := feRpc.BeginTransaction(&base.Spec{}, "lbl-101", []int64{11})
			if err != nil {
				t.Fatalf("expected pre-send failover to succeed, got err: %+v", err)
			}
			if resp.GetTxnId() != 801 {
				t.Fatalf("expected txnId 801, got %d", resp.GetTxnId())
			}
			if atomic.LoadInt32(&deadFe.calls) != 1 || atomic.LoadInt32(&liveFe.calls) != 1 {
				t.Fatalf("expected deadFe=1 liveFe=1, got deadFe=%d liveFe=%d",
					atomic.LoadInt32(&deadFe.calls), atomic.LoadInt32(&liveFe.calls))
			}
		})
	}
}

type captureBeginTxnClient struct {
	feservice.Client
	reqs []*festruct.TBeginTxnRequest
}

func (c *captureBeginTxnClient) BeginTxn(_ context.Context, req *festruct.TBeginTxnRequest, _ ...callopt.Option) (*festruct.TBeginTxnResult_, error) {
	c.reqs = append(c.reqs, req)
	txnId := int64(901)
	return &festruct.TBeginTxnResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		TxnId:  &txnId,
	}, nil
}

func TestBeginTransactionSetsDeterministicRequestId(t *testing.T) {
	specA := &base.Spec{Cluster: "c1", Database: "db1", User: "root"}
	specB := &base.Spec{Cluster: "c1", Database: "db2", User: "root"}

	id1 := beginTxnRequestId(specA, "ccrj:table:1:1_11:2_21:101")
	id2 := beginTxnRequestId(specA, "ccrj:table:1:1_11:2_21:101")
	if id1.Hi != id2.Hi || id1.Lo != id2.Lo {
		t.Fatalf("expected deterministic request_id, got %+v vs %+v", id1, id2)
	}
	if id1.Hi == 0 && id1.Lo == 0 {
		t.Fatalf("expected non-zero request_id")
	}

	idDiffLabel := beginTxnRequestId(specA, "ccrj:table:1:1_11:2_21:102")
	if id1.Hi == idDiffLabel.Hi && id1.Lo == idDiffLabel.Lo {
		t.Fatalf("expected different request_id for different label")
	}
	idDiffDb := beginTxnRequestId(specB, "ccrj:table:1:1_11:2_21:101")
	if id1.Hi == idDiffDb.Hi && id1.Lo == idDiffDb.Lo {
		t.Fatalf("expected different request_id for different db")
	}

	capClient := &captureBeginTxnClient{}
	single := &singleFeClient{addr: "127.0.0.1:9020", client: capClient}

	_, err := single.BeginTransaction(specA, "ccrj:table:1:1_11:2_21:101", []int64{21})
	if err != nil {
		t.Fatalf("BeginTransaction unexpected error: %+v", err)
	}
	_, err = single.BeginTransaction(specA, "ccrj:table:1:1_11:2_21:101", []int64{21})
	if err != nil {
		t.Fatalf("BeginTransaction retry unexpected error: %+v", err)
	}
	_, err = single.BeginTransactionForTxnInsert(specA, "ccrj:table:1:1_11:2_21:101", []int64{21}, 2)
	if err != nil {
		t.Fatalf("BeginTransactionForTxnInsert unexpected error: %+v", err)
	}

	if len(capClient.reqs) != 3 {
		t.Fatalf("expected 3 captured requests, got %d", len(capClient.reqs))
	}
	for i, req := range capClient.reqs {
		if req.RequestId == nil {
			t.Fatalf("req[%d] missing RequestId", i)
		}
		if req.RequestId.Hi != id1.Hi || req.RequestId.Lo != id1.Lo {
			t.Fatalf("req[%d] RequestId mismatch: got %+v, want %+v", i, req.RequestId, id1)
		}
	}
}

type concurrentFeClient struct {
	IFeRpc
	addr         string
	getBinlogLag func() (*festruct.TGetBinlogLagResult_, error)
}

func (c *concurrentFeClient) Address() string { return c.addr }

func (c *concurrentFeClient) GetBinlogLag(*base.Spec, int64) (*festruct.TGetBinlogLagResult_, error) {
	return c.getBinlogLag()
}

// Concurrent callers sharing one FeRpc (e.g. JobCollector worker pool) must not
// race when a call redirects to a new master via updateMasterClient.
func TestFeRpcConcurrentCallsDuringMasterRedirect(t *testing.T) {
	var redirectCalls int32
	master := &concurrentFeClient{
		addr: "master:9020",
		getBinlogLag: func() (*festruct.TGetBinlogLagResult_, error) {
			lag := int64(1)
			return &festruct.TGetBinlogLagResult_{
				Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				Lag:    &lag,
			}, nil
		},
	}
	follower := &concurrentFeClient{
		addr: "follower:9020",
		getBinlogLag: func() (*festruct.TGetBinlogLagResult_, error) {
			atomic.AddInt32(&redirectCalls, 1)
			return &festruct.TGetBinlogLagResult_{
				Status:        &tstatus.TStatus{StatusCode: tstatus.TStatusCode_NOT_MASTER},
				MasterAddress: &festruct_types.TNetworkAddress{Hostname: "master", Port: 9020},
			}, nil
		},
	}

	feRpc := newTestFeRpc(follower, master)

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers*10)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				resp, err := feRpc.GetBinlogLag(&base.Spec{}, 1)
				if err != nil {
					errs <- err
					return
				}
				if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
					errs <- errors.New(resp.GetStatus().GetStatusCode().String())
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent GetBinlogLag failed: %+v", err)
	}
	if feRpc.getMasterClient().Address() != master.Address() {
		t.Fatalf("expect master client switched to %s, got: %s", master.Address(), feRpc.getMasterClient().Address())
	}
	if atomic.LoadInt32(&redirectCalls) == 0 {
		t.Fatalf("expected at least one redirect call from follower")
	}
}
