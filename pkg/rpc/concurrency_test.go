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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrencyWindowAcquireHonorsContextCancel(t *testing.T) {
	oldLimit := FlagMaxIngestConcurrencyPerBackend
	FlagMaxIngestConcurrencyPerBackend = 1
	defer func() { FlagMaxIngestConcurrencyPerBackend = oldLimit }()

	cm := NewConcurrencyManager()
	w := cm.GetWindow(100)

	// Fill the single slot.
	if err := w.Acquire(context.Background()); err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	// Already canceled context must return immediately.
	canceledCtx, cancelAlready := context.WithCancel(context.Background())
	cancelAlready()
	if err := w.Acquire(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled for already-canceled ctx, got %v", err)
	}

	// Blocking acquire must wake up immediately when context is canceled.
	waitCtx, cancelWait := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Acquire(waitCtx)
	}()

	time.Sleep(20 * time.Millisecond)
	cancelWait()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after cancel, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not unblock after context cancellation")
	}

	// Slot must not be leaked; releasing the first holder lets a new waiter acquire immediately.
	w.Release()
	if err := w.Acquire(context.Background()); err != nil {
		t.Fatalf("acquire after release failed: %v", err)
	}
	w.Release()
}

func TestConcurrencyWindowConcurrentAcquireCancelRelease(t *testing.T) {
	oldLimit := FlagMaxIngestConcurrencyPerBackend
	FlagMaxIngestConcurrencyPerBackend = 3
	defer func() { FlagMaxIngestConcurrencyPerBackend = oldLimit }()

	cm := NewConcurrencyManager()
	w := cm.GetWindow(200)

	var active atomic.Int64
	var maxActive atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for round := 0; round < 20; round++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
				if idx%4 == 0 && round%2 == 0 {
					cancel()
				}
				err := w.Acquire(ctx)
				cancel()
				if err != nil {
					if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("unexpected acquire error: %v", err)
					}
					continue
				}
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(time.Millisecond)
				active.Add(-1)
				w.Release()
			}
		}(i)
	}

	wg.Wait()
	if got := maxActive.Load(); got > 3 {
		t.Fatalf("concurrency limit exceeded: max active %d > 3", got)
	}
	// Ensure all slots were returned cleanly.
	for i := 0; i < 3; i++ {
		if err := w.Acquire(context.Background()); err != nil {
			t.Fatalf("post-test acquire %d failed: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		w.Release()
	}
}
