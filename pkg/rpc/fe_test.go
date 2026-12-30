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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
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

func withFastFeRetryDelay(t *testing.T) {
	t.Helper()
	oldBase := feRetryBaseDelay
	oldMax := feRetryMaxDelay
	feRetryBaseDelay = time.Millisecond
	feRetryMaxDelay = 5 * time.Millisecond
	t.Cleanup(func() {
		feRetryBaseDelay = oldBase
		feRetryMaxDelay = oldMax
	})
}

func TestNotMasterWithEmptyHostOrPortIsRecoverable(t *testing.T) {
	cases := []struct {
		name string
		addr *festruct_types.TNetworkAddress
	}{
		{name: "empty_host", addr: &festruct_types.TNetworkAddress{Hostname: "", Port: 9020}},
		{name: "whitespace_host", addr: &festruct_types.TNetworkAddress{Hostname: "   ", Port: 9020}},
		{name: "zero_port", addr: &festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 0}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			follower := &fakeFeClient{
				addr: "follower:9020",
				getBinlog: func() (*festruct.TGetBinlogResult_, error) {
					return notMasterResult(tc.addr), nil
				},
			}
			feRpc := newTestFeRpc(follower)

			_, err := feRpc.GetBinlog(&base.Spec{}, 1, 1)
			if err == nil {
				t.Fatalf("expect error on NOT_MASTER with invalid MasterAddress")
			}
			if !errors.Is(err, ErrFeNotMasterCompatible) {
				t.Fatalf("expect ErrFeNotMasterCompatible, got: %+v", err)
			}
			var xerr *xerror.XError
			if !errors.As(err, &xerr) || xerr.IsPanic() || !xerr.IsRecoverable() {
				t.Fatalf("expect recoverable non-panic xerror, got: %+v", err)
			}
		})
	}
}

func TestMasterRedirectSelfLoopBoundedWithBackoff(t *testing.T) {
	withFastFeRetryDelay(t)

	var calls atomic.Int32
	self := &fakeFeClient{
		addr: "10.0.0.1:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			calls.Add(1)
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.1", Port: 9020}), nil
		},
	}
	feRpc := newTestFeRpc(self)

	_, err := feRpc.GetBinlog(&base.Spec{}, 1, 1)
	if err == nil {
		t.Fatalf("expected error after bounded redirects")
	}
	if !xerror.IsCategory(err, xerror.FE) {
		t.Fatalf("expected FE category error, got: %+v", err)
	}
	if got := int(calls.Load()); got != maxFeMasterRedirects+1 {
		t.Fatalf("expected %d attempts (%d redirects), got %d", maxFeMasterRedirects+1, maxFeMasterRedirects, got)
	}
}

func TestMasterRedirectPingPongBounded(t *testing.T) {
	withFastFeRetryDelay(t)

	var callsA, callsB atomic.Int32
	feA := &fakeFeClient{
		addr: "10.0.0.1:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			callsA.Add(1)
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 9020}), nil
		},
	}
	feB := &fakeFeClient{
		addr: "10.0.0.2:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			callsB.Add(1)
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.1", Port: 9020}), nil
		},
	}
	feRpc := newTestFeRpc(feA, feB)

	_, err := feRpc.GetBinlog(&base.Spec{}, 1, 1)
	if err == nil {
		t.Fatalf("expected error on ping-pong redirects")
	}
	if !xerror.IsCategory(err, xerror.FE) {
		t.Fatalf("expected FE category error, got: %+v", err)
	}
	total := int(callsA.Load() + callsB.Load())
	if total != maxFeMasterRedirects+1 {
		t.Fatalf("expected total %d calls, got %d (A=%d, B=%d)",
			maxFeMasterRedirects+1, total, callsA.Load(), callsB.Load())
	}
}

type atomicFakeFeClient struct {
	IFeRpc
	addr      string
	getBinlog func() (*festruct.TGetBinlogResult_, error)
}

func (c *atomicFakeFeClient) Address() string { return c.addr }
func (c *atomicFakeFeClient) GetBinlog(*base.Spec, int64, int64) (*festruct.TGetBinlogResult_, error) {
	return c.getBinlog()
}

func TestFeRpcConcurrentMasterRedirectNoRace(t *testing.T) {
	withFastFeRetryDelay(t)

	var masterIdx atomic.Int32
	fe1 := &atomicFakeFeClient{
		addr: "10.0.0.1:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			if masterIdx.Load()%2 == 0 {
				return &festruct.TGetBinlogResult_{
					Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				}, nil
			}
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 9020}), nil
		},
	}
	fe2 := &atomicFakeFeClient{
		addr: "10.0.0.2:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			if masterIdx.Load()%2 == 1 {
				return &festruct.TGetBinlogResult_{
					Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
				}, nil
			}
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.1", Port: 9020}), nil
		},
	}
	feRpc := newTestFeRpc(fe1, fe2)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				masterIdx.Add(1)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, _ = feRpc.GetBinlog(&base.Spec{}, 1, 1)
				_ = feRpc.Address()
			}
		}()
	}

	time.Sleep(30 * time.Millisecond)
	close(stop)
	wg.Wait()
}

func TestFeRpcEmptyNonNilHostMappingRedirectsNormally(t *testing.T) {
	spec := &base.Spec{
		Frontend:    base.Frontend{Host: "10.0.0.1", Port: "9030", ThriftPort: "9020"},
		Cluster:     "c1",
		User:        "root",
		Database:    "db1",
		HostMapping: map[string]string{}, // empty non-nil map
	}
	fe2 := &fakeFeClient{
		addr: "10.0.0.2:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			return &festruct.TGetBinlogResult_{
				Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
			}, nil
		},
	}
	fe1 := &fakeFeClient{
		addr: "10.0.0.1:9020",
		getBinlog: func() (*festruct.TGetBinlogResult_, error) {
			return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 9020}), nil
		},
	}
	feRpc := &FeRpc{
		spec:          spec,
		masterClient:  fe1,
		clients:       map[string]IFeRpc{fe1.addr: fe1, fe2.addr: fe2},
		cachedFeAddrs: map[string]bool{},
	}

	resp, err := feRpc.GetBinlog(spec, 1, 1)
	if err != nil {
		t.Fatalf("empty non-nil HostMapping should not fail redirect, got: %+v", err)
	}
	if resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
		t.Fatalf("expected OK, got %v", resp.GetStatus().GetStatusCode())
	}
}

func TestRpcFactoryIsolatesDifferentHostMappings(t *testing.T) {
	baseSpec := func(db string, mapping map[string]string) *base.Spec {
		return &base.Spec{
			Frontend:    base.Frontend{Host: "10.0.0.1", Port: "9030", ThriftPort: "9020"},
			Cluster:     "c1",
			User:        "root",
			Database:    db,
			HostMapping: mapping,
		}
	}

	specNil := baseSpec("db1", nil)
	specEmpty := baseSpec("db2", map[string]string{})
	specMapA := baseSpec("db3", map[string]string{"10.0.0.2": "1.2.3.4"})
	specMapB := baseSpec("db4", map[string]string{"10.0.0.2": "5.6.7.8"})
	specMapASame := baseSpec("db5", map[string]string{"10.0.0.2": "1.2.3.4"})

	var created atomic.Int32
	rf := &RpcFactory{
		feRpcs: make(map[string]IFeRpc),
		beRpcs: make(map[base.Backend]IBeRpc),
		newFeRpcFn: func(spec *base.Spec) (IFeRpc, error) {
			created.Add(1)
			pubMaster := &atomicFakeFeClient{
				addr: "1.2.3.4:9020",
				getBinlog: func() (*festruct.TGetBinlogResult_, error) {
					return &festruct.TGetBinlogResult_{
						Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
					}, nil
				},
			}
			follower := &atomicFakeFeClient{
				addr: "10.0.0.1:9020",
				getBinlog: func() (*festruct.TGetBinlogResult_, error) {
					return notMasterResult(&festruct_types.TNetworkAddress{Hostname: "10.0.0.2", Port: 9020}), nil
				},
			}
			hm := make(map[string]string, len(spec.HostMapping))
			for k, v := range spec.HostMapping {
				hm[k] = v
			}
			return &FeRpc{
				spec:         spec,
				hostMapping:  hm,
				masterClient: follower,
				clients: map[string]IFeRpc{
					follower.addr:  follower,
					pubMaster.addr: pubMaster,
				},
				cachedFeAddrs: map[string]bool{},
			}, nil
		},
	}

	rpcNil, err := rf.NewFeRpc(specNil)
	if err != nil {
		t.Fatalf("NewFeRpc(specNil) failed: %v", err)
	}
	rpcEmpty, err := rf.NewFeRpc(specEmpty)
	if err != nil {
		t.Fatalf("NewFeRpc(specEmpty) failed: %v", err)
	}
	if rpcNil != rpcEmpty {
		t.Fatalf("nil and empty HostMapping should share the same cache entry")
	}

	rpcA, err := rf.NewFeRpc(specMapA)
	if err != nil {
		t.Fatalf("NewFeRpc(specMapA) failed: %v", err)
	}
	if rpcA == rpcEmpty {
		t.Fatalf("different HostMapping must not reuse cached FeRpc")
	}

	rpcB, err := rf.NewFeRpc(specMapB)
	if err != nil {
		t.Fatalf("NewFeRpc(specMapB) failed: %v", err)
	}
	if rpcB == rpcA || rpcB == rpcEmpty {
		t.Fatalf("distinct HostMapping must get its own FeRpc instance")
	}

	rpcASame, err := rf.NewFeRpc(specMapASame)
	if err != nil {
		t.Fatalf("NewFeRpc(specMapASame) failed: %v", err)
	}
	if rpcASame != rpcA {
		t.Fatalf("identical HostMapping should reuse cached FeRpc")
	}
	if got := created.Load(); got != 3 {
		t.Fatalf("expected 3 FeRpc creations (none, mapA, mapB), got %d", got)
	}

	// Verify rpcA redirects via its own HostMapping to 1.2.3.4:9020 and succeeds.
	resp, err := rpcA.GetBinlog(specMapA, 100, 1)
	if err != nil || resp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
		t.Fatalf("expected rpcA redirect via HostMapping to succeed, resp=%v err=%v", resp, err)
	}
}
