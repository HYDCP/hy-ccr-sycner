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
)

var (
	FlagMaxIngestConcurrencyPerBackend int64
)

func init() {
	flag.Int64Var(&FlagMaxIngestConcurrencyPerBackend, "max_ingest_concurrency_per_backend", 48,
		"The max concurrency of the binlog ingesting per backend")
}

type ConcurrencyWindow struct {
	mu        sync.Mutex
	id        int64
	inflights int64
	notify    chan struct{}
}

func newCongestionWindow(id int64) *ConcurrencyWindow {
	return &ConcurrencyWindow{
		id:        id,
		inflights: 0,
	}
}

func (cw *ConcurrencyWindow) Acquire(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		cw.mu.Lock()
		if err := ctx.Err(); err != nil {
			cw.mu.Unlock()
			return err
		}
		if cw.inflights+1 <= FlagMaxIngestConcurrencyPerBackend {
			cw.inflights += 1
			cw.mu.Unlock()
			return nil
		}
		ch := cw.notify
		if ch == nil {
			ch = make(chan struct{})
			cw.notify = ch
		}
		cw.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (cw *ConcurrencyWindow) Release() {
	cw.mu.Lock()
	defer cw.mu.Unlock()

	if cw.inflights == 0 {
		return
	}

	cw.inflights -= 1
	if cw.notify != nil {
		close(cw.notify)
		cw.notify = nil
	}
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
		window := newCongestionWindow(id)
		value, ok = cm.windows.LoadOrStore(id, window)
	}
	return value.(*ConcurrencyWindow)
}
