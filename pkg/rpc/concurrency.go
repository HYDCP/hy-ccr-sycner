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
	"sync"
	"sync/atomic"

	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

const DefaultMaxIngestConcurrencyPerBackend int64 = 48

var (
	FlagMaxIngestConcurrencyPerBackend int64
	nonPositiveLimitWarned             atomic.Bool
)

func init() {
	flag.Int64Var(&FlagMaxIngestConcurrencyPerBackend, "max_ingest_concurrency_per_backend", DefaultMaxIngestConcurrencyPerBackend,
		"The max concurrency of binlog ingesting per backend per job (must be > 0)")
}

// ValidateMaxIngestConcurrencyPerBackend rejects non-positive concurrency limits.
func ValidateMaxIngestConcurrencyPerBackend(limit int64) error {
	if limit <= 0 {
		return xerror.Errorf(xerror.Normal, "max_ingest_concurrency_per_backend must be positive (> 0), got %d", limit)
	}
	return nil
}

// EffectiveMaxIngestConcurrencyPerBackend returns the runtime concurrency limit
// per backend per job. If FlagMaxIngestConcurrencyPerBackend is non-positive
// (e.g. startup validation was bypassed in tests or library callers), it falls
// back to 1 and logs a warning so ingesting never deadlocks at zero throughput.
func EffectiveMaxIngestConcurrencyPerBackend() int64 {
	limit := atomic.LoadInt64(&FlagMaxIngestConcurrencyPerBackend)
	if limit <= 0 {
		if nonPositiveLimitWarned.CompareAndSwap(false, true) {
			log.Warnf("invalid max_ingest_concurrency_per_backend=%d, fallback to 1 to avoid deadlock", limit)
		}
		return 1
	}
	nonPositiveLimitWarned.Store(false)
	return limit
}

type ConcurrencyWindow struct {
	mu        sync.Mutex
	id        int64
	inflights int64
	notify    chan struct{}
}

func newConcurrencyWindow(id int64) *ConcurrencyWindow {
	return &ConcurrencyWindow{
		id:        id,
		inflights: 0,
	}
}

// AcquireContext acquires one concurrency slot or returns ctx.Err() if ctx is
// canceled before a slot becomes available.
func (cw *ConcurrencyWindow) AcquireContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		cw.mu.Lock()
		limit := EffectiveMaxIngestConcurrencyPerBackend()
		if cw.inflights < limit {
			if err := ctx.Err(); err != nil {
				cw.mu.Unlock()
				return err
			}
			cw.inflights++
			cw.mu.Unlock()
			return nil
		}
		if cw.notify == nil {
			cw.notify = make(chan struct{})
		}
		ch := cw.notify
		cw.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (cw *ConcurrencyWindow) Acquire() {
	_ = cw.AcquireContext(context.Background())
}

func (cw *ConcurrencyWindow) Release() {
	cw.mu.Lock()
	defer cw.mu.Unlock()

	if cw.inflights <= 0 {
		return
	}

	cw.inflights--
	if cw.notify != nil {
		close(cw.notify)
		cw.notify = nil
	}
}

// Inflights returns the number of currently acquired slots in this window.
func (cw *ConcurrencyWindow) Inflights() int64 {
	cw.mu.Lock()
	defer cw.mu.Unlock()

	return cw.inflights
}

type ConcurrencyManager struct {
	windows sync.Map
}

func NewConcurrencyManager() *ConcurrencyManager {
	return &ConcurrencyManager{}
}

func (cm *ConcurrencyManager) GetWindow(id int64) *ConcurrencyWindow {
	value, ok := cm.windows.Load(id)
	if !ok {
		window := newConcurrencyWindow(id)
		value, _ = cm.windows.LoadOrStore(id, window)
	}
	return value.(*ConcurrencyWindow)
}
