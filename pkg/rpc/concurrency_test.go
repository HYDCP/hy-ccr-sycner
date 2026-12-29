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
package rpc

import (
	"context"
	"flag"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

func saveAndSetMaxIngestConcurrency(t *testing.T, limit int64) {
	t.Helper()
	prev := atomic.SwapInt64(&FlagMaxIngestConcurrencyPerBackend, limit)
	nonPositiveLimitWarned.Store(false)
	t.Cleanup(func() {
		atomic.StoreInt64(&FlagMaxIngestConcurrencyPerBackend, prev)
		nonPositiveLimitWarned.Store(false)
	})
}

func TestValidateMaxIngestConcurrencyPerBackend(t *testing.T) {
	f := flag.Lookup("max_ingest_concurrency_per_backend")
	require.NotNil(t, f, "max_ingest_concurrency_per_backend flag must be registered")
	require.Equal(t, "48", f.DefValue)
	require.Contains(t, strings.ToLower(f.Usage), "per backend")
	require.Contains(t, strings.ToLower(f.Usage), "per job")

	require.Error(t, ValidateMaxIngestConcurrencyPerBackend(0))
	require.Error(t, ValidateMaxIngestConcurrencyPerBackend(-1))
	require.Error(t, ValidateMaxIngestConcurrencyPerBackend(-100))
	require.NoError(t, ValidateMaxIngestConcurrencyPerBackend(1))
	require.NoError(t, ValidateMaxIngestConcurrencyPerBackend(DefaultMaxIngestConcurrencyPerBackend))
}

func TestConcurrencyWindowNonPositiveLimitFallbackNoDeadlock(t *testing.T) {
	for _, invalidLimit := range []int64{0, -1, -64} {
		t.Run(fmt.Sprintf("limit_%d", invalidLimit), func(t *testing.T) {
			saveAndSetMaxIngestConcurrency(t, invalidLimit)

			hook := logtest.NewGlobal()
			defer hook.Reset()

			cm := NewConcurrencyManager()
			cw := cm.GetWindow(1001)

			require.Equal(t, int64(1), EffectiveMaxIngestConcurrencyPerBackend())

			var warned bool
			for _, entry := range hook.AllEntries() {
				if strings.Contains(entry.Message, "fallback to 1") {
					warned = true
					break
				}
			}
			require.True(t, warned, "expected warning log when limit <= 0")

			const workers = 8
			var active atomic.Int64
			var peak atomic.Int64
			var completed atomic.Int64

			done := make(chan struct{})
			go func() {
				var wg sync.WaitGroup
				for i := 0; i < workers; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						require.NoError(t, cw.AcquireContext(context.Background()))
						defer cw.Release()

						cur := active.Add(1)
						for {
							p := peak.Load()
							if cur <= p || peak.CompareAndSwap(p, cur) {
								break
							}
						}
						time.Sleep(2 * time.Millisecond)
						active.Add(-1)
						completed.Add(1)
					}()
				}
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlocked with FlagMaxIngestConcurrencyPerBackend=%d", invalidLimit)
			}

			require.Equal(t, int64(workers), completed.Load())
			require.Equal(t, int64(1), peak.Load(), "fallback limit must serialize at 1")
			require.Equal(t, int64(0), cw.Inflights())
		})
	}
}

func TestConcurrencyWindowAcquireContextCancelAndQuotaIntegrity(t *testing.T) {
	saveAndSetMaxIngestConcurrency(t, 2)

	cm := NewConcurrencyManager()
	cw := cm.GetWindow(2001)

	// An already-canceled context must fail immediately without taking a slot.
	preCanceled, preCancel := context.WithCancel(context.Background())
	preCancel()
	require.ErrorIs(t, cw.AcquireContext(preCanceled), context.Canceled)
	require.Equal(t, int64(0), cw.Inflights())

	// Saturate the window (2/2).
	require.NoError(t, cw.AcquireContext(context.Background()))
	require.NoError(t, cw.AcquireContext(context.Background()))
	require.Equal(t, int64(2), cw.Inflights())

	// A third waiter should unblock promptly when its context is canceled.
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- cw.AcquireContext(waitCtx)
	}()

	// Give the waiter a moment to enter select, then cancel.
	time.Sleep(10 * time.Millisecond)
	cancelWait()

	select {
	case err := <-waitErrCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("AcquireContext did not unblock after context cancellation")
	}
	require.Equal(t, int64(2), cw.Inflights(), "canceled waiter must not alter inflights")

	// Releasing one slot allows a new waiter to acquire immediately.
	cw.Release()
	require.Equal(t, int64(1), cw.Inflights())

	require.NoError(t, cw.AcquireContext(context.Background()))
	require.Equal(t, int64(2), cw.Inflights())

	// Release all slots and verify extra Release does not underflow.
	cw.Release()
	cw.Release()
	cw.Release()
	require.Equal(t, int64(0), cw.Inflights())
}

func TestConcurrencyWindowEnforcesPositiveLimitUnderRace(t *testing.T) {
	const limit int64 = 3
	const total = 60

	saveAndSetMaxIngestConcurrency(t, limit)

	cm := NewConcurrencyManager()
	cw := cm.GetWindow(3001)

	var active atomic.Int64
	var peak atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, cw.AcquireContext(context.Background()))
			defer cw.Release()

			cur := active.Add(1)
			for {
				p := peak.Load()
				if cur <= p || peak.CompareAndSwap(p, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			active.Add(-1)
		}()
	}
	wg.Wait()

	require.LessOrEqual(t, peak.Load(), limit)
	require.GreaterOrEqual(t, peak.Load(), int64(2), "expected concurrent execution under limit > 1")
	require.Equal(t, int64(0), cw.Inflights())
}
