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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

func newTestBackend(id int64, host string, bePort uint16) *base.Backend {
	return &base.Backend{
		Id:       id,
		Host:     host,
		BePort:   bePort,
		HttpPort: bePort + 1,
		BrpcPort: bePort + 2,
	}
}

func TestReplaceBackendsCacheSwapsEntries(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	first := []*base.Backend{newTestBackend(1, "10.0.0.1", 9060), newTestBackend(2, "10.0.0.2", 9060)}
	if err := meta.replaceBackendsCache(first, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if got := len(meta.Backends); got != 2 {
		t.Fatalf("expected 2 cached backends, got %d", got)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to be valid right after a refresh")
	}

	// A scale-in must drop the removed backend from both indexes.
	second := []*base.Backend{newTestBackend(2, "10.0.0.2", 9060)}
	if err := meta.replaceBackendsCache(second, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if _, ok := meta.Backends[1]; ok {
		t.Fatal("expected the removed backend to be dropped from the cache")
	}
	if _, ok := meta.lookupBackendId("10.0.0.1:9060"); ok {
		t.Fatal("expected the removed backend to be dropped from the host:port index")
	}
	if id, ok := meta.lookupBackendId("10.0.0.2:9060"); !ok || id != 2 {
		t.Fatalf("expected backend id 2 for 10.0.0.2:9060, got id=%d ok=%v", id, ok)
	}
}

func TestReplaceBackendsCacheKeepsPreviousOnEmptyResult(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	backends := []*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}
	if err := meta.replaceBackendsCache(backends, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	if err := meta.replaceBackendsCache(nil, "show backends", meta.getBackendsGeneration()); err == nil {
		t.Fatal("expected an empty backend list to be reported as a failed refresh")
	}

	if got := len(meta.Backends); got != 1 {
		t.Fatalf("expected the previous cache to be kept, got %d backends", got)
	}
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected the previous host:port index to be kept, got id=%d ok=%v", id, ok)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the previous cache to stay usable after a failed refresh")
	}
}

func TestInvalidateBackendsCache(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	meta.InvalidateBackendsCache()
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to be invalid after InvalidateBackendsCache")
	}

	// The entries stay readable until the next successful refresh replaces them.
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected invalidation to keep the entries readable, got id=%d ok=%v", id, ok)
	}
}

func TestGetBackendMapReturnsSnapshot(t *testing.T) {
	meta := NewMeta(&base.Spec{})

	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	backendMap, err := meta.GetBackendMap()
	if err != nil {
		t.Fatalf("get backend map failed: %v", err)
	}
	delete(backendMap, 1)

	if _, ok := meta.Backends[1]; !ok {
		t.Fatal("expected the cache to be unaffected by mutations of the returned map")
	}
}

// TestBackendsCacheConcurrentAccess is meant to be run under -race: refreshing
// the cache must not be observable as a partially filled map by readers.
func TestBackendsCacheConcurrentAccess(t *testing.T) {
	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			backends := make([]*base.Backend, 0, 8)
			for id := int64(1); id <= 8; id++ {
				backends = append(backends, newTestBackend(id, "10.0.0.1", uint16(9060+id)))
			}
			if err := meta.replaceBackendsCache(backends, "show backends", meta.getBackendsGeneration()); err != nil {
				t.Errorf("replace backends cache failed: %v", err)
				return
			}
			if i%3 == 0 {
				meta.InvalidateBackendsCache()
			}
		}
	}()

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				meta.lookupBackendId("10.0.0.1:9061")
				meta.isBackendsCacheValid()
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	close(done)
	wg.Wait()
}

// withBackendsCacheTTL sets the package level TTL for one test and restores it.
func withBackendsCacheTTL(t *testing.T, ttl time.Duration) {
	t.Helper()
	prev := GetBackendsCacheTTL()
	if err := SetBackendsCacheTTL(ttl); err != nil {
		t.Fatalf("set backends cache ttl %v failed: %v", ttl, err)
	}
	t.Cleanup(func() {
		if err := SetBackendsCacheTTL(prev); err != nil {
			t.Fatalf("restore backends cache ttl %v failed: %v", prev, err)
		}
	})
}

// TestBackendsCacheManualModeNeverExpires covers ttl=0: an old cache stays valid,
// and reads are served from it without querying FE. The empty Spec has no FE to
// connect to, so a refresh attempt would make GetBackends/GetBackendMap fail.
func TestBackendsCacheManualModeNeverExpires(t *testing.T) {
	withBackendsCacheTTL(t, 0)

	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	meta.backendsLastUpdate = time.Now().Add(-365 * 24 * time.Hour)

	if !meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay valid in manual mode (ttl=0)")
	}
	if backends, err := meta.GetBackends(); err != nil || len(backends) != 1 {
		t.Fatalf("expected GetBackends to be served from cache, got %v, err=%v", backends, err)
	}
	if backendMap, err := meta.GetBackendMap(); err != nil || len(backendMap) != 1 {
		t.Fatalf("expected GetBackendMap to be served from cache, got %v, err=%v", backendMap, err)
	}

	meta.InvalidateBackendsCache()
	if meta.isBackendsCacheValid() {
		t.Fatal("expected InvalidateBackendsCache to invalidate the cache in manual mode")
	}
}

func TestBackendsCacheAutoModeExpires(t *testing.T) {
	withBackendsCacheTTL(t, 30*time.Second)

	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}
	if !meta.isBackendsCacheValid() {
		t.Fatal("expected a fresh cache to be valid")
	}

	meta.backendsLastUpdate = time.Now().Add(-31 * time.Second)
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to expire after the configured ttl")
	}
}

// TestBackendsCacheEmptyIsInvalid: the first use always loads from FE, in both modes.
func TestBackendsCacheEmptyIsInvalid(t *testing.T) {
	for _, ttl := range []time.Duration{0, time.Hour} {
		withBackendsCacheTTL(t, ttl)
		meta := NewMeta(&base.Spec{})
		meta.backendsLastUpdate = time.Now()
		if meta.isBackendsCacheValid() {
			t.Fatalf("expected an empty cache to be invalid, ttl=%v", ttl)
		}
	}
}

func TestSetBackendsCacheTTL(t *testing.T) {
	withBackendsCacheTTL(t, 0)

	if err := SetBackendsCacheTTL(-time.Second); err == nil {
		t.Fatal("expected a negative ttl to be rejected")
	}
	if got := GetBackendsCacheTTL(); got != 0 {
		t.Fatalf("expected a rejected ttl to leave the setting unchanged, got %v", got)
	}

	if err := SetBackendsCacheTTL(60 * time.Second); err != nil {
		t.Fatalf("set ttl 60s failed: %v", err)
	}
	if got := GetBackendsCacheTTL(); got != 60*time.Second {
		t.Fatalf("expected ttl 60s, got %v", got)
	}
}

// fakeFE simulates `show backends`: the first query blocks until release is
// closed and then returns the old topology, later queries return the new one.
type fakeFE struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func newFakeFE(meta *Meta) *fakeFE {
	fe := &fakeFE{started: make(chan struct{}), release: make(chan struct{})}
	meta.fetchBackendsFn = func() ([]*base.Backend, string, error) {
		if fe.calls.Add(1) == 1 {
			close(fe.started)
			<-fe.release
			return []*base.Backend{newTestBackend(1, "old-be", 9060)}, "show backends", nil
		}
		return []*base.Backend{newTestBackend(2, "new-be", 9060)}, "show backends", nil
	}
	return fe
}

func requireBackendHosts(t *testing.T, meta *Meta, want string) {
	t.Helper()
	backends, err := meta.GetBackends()
	if err != nil {
		t.Fatalf("get backends failed: %v", err)
	}
	if len(backends) != 1 || backends[0].Host != want {
		t.Fatalf("expected backends [%s], got %v", want, backends)
	}
}

// TestInvalidateDuringRefreshIsNotLost: a query that read the old topology before
// POST /invalidate_backends_cache must not write it back as a valid cache. In
// manual mode such a cache would never expire.
func TestInvalidateDuringRefreshIsNotLost(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	fe := newFakeFE(meta)

	firstErr := make(chan error, 1)
	go func() {
		backends, err := meta.GetBackends()
		if err == nil && len(backends) == 0 {
			err = errors.New("first load returned an empty backend list")
		}
		firstErr <- err
	}()

	<-fe.started
	meta.InvalidateBackendsCache()
	close(fe.release)
	if err := <-firstErr; err != nil {
		t.Fatalf("first GetBackends failed: %v", err)
	}

	requireBackendHosts(t, meta, "new-be")
	if got := fe.calls.Load(); got < 2 {
		t.Fatalf("expected FE to be queried again after the invalidation, got %d queries", got)
	}

	// Once refreshed after the invalidation, the cache is valid again.
	calls := fe.calls.Load()
	requireBackendHosts(t, meta, "new-be")
	if got := fe.calls.Load(); got != calls {
		t.Fatalf("expected a cache hit after the refresh, FE queries %d -> %d", calls, got)
	}
}

// TestStaleRefreshDoesNotOverwriteNewerOne: a refresh that started before the
// invalidation must not overwrite a refresh that started after it.
func TestStaleRefreshDoesNotOverwriteNewerOne(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	fe := newFakeFE(meta)

	staleDone := make(chan error, 1)
	go func() { staleDone <- meta.UpdateBackends() }()

	<-fe.started
	meta.InvalidateBackendsCache()
	requireBackendHosts(t, meta, "new-be") // refresh started after the invalidation
	close(fe.release)
	if err := <-staleDone; err != nil {
		t.Fatalf("stale refresh failed: %v", err)
	}

	if id, ok := meta.lookupBackendId("old-be:9060"); ok {
		t.Fatalf("expected the stale topology not to be written back, found old-be id=%d", id)
	}
	requireBackendHosts(t, meta, "new-be")
}

func TestReplaceBackendsCacheRejectsStaleGeneration(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	if err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", meta.getBackendsGeneration()); err != nil {
		t.Fatalf("replace backends cache failed: %v", err)
	}

	generation := meta.getBackendsGeneration()
	meta.InvalidateBackendsCache()
	err := meta.replaceBackendsCache([]*base.Backend{newTestBackend(2, "10.0.0.2", 9060)}, "show backends", generation)
	if !errors.Is(err, errBackendsInvalidatedDuringRefresh) {
		t.Fatalf("expected errBackendsInvalidatedDuringRefresh, got %v", err)
	}
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay invalid after a stale write back")
	}
	if _, ok := meta.lookupBackendId("10.0.0.2:9060"); ok {
		t.Fatal("expected the stale result not to be written")
	}
	if id, ok := meta.lookupBackendId("10.0.0.1:9060"); !ok || id != 1 {
		t.Fatalf("expected the previous entries to stay readable, got id=%d ok=%v", id, ok)
	}
}

func TestUpdateBackendsGivesUpWhenAlwaysInvalidated(t *testing.T) {
	withBackendsCacheTTL(t, 0)
	meta := NewMeta(&base.Spec{})
	var calls atomic.Int32
	meta.fetchBackendsFn = func() ([]*base.Backend, string, error) {
		calls.Add(1)
		meta.InvalidateBackendsCache() // an invalidation lands during every query
		return []*base.Backend{newTestBackend(1, "10.0.0.1", 9060)}, "show backends", nil
	}

	if err := meta.UpdateBackends(); !errors.Is(err, errBackendsInvalidatedDuringRefresh) {
		t.Fatalf("expected UpdateBackends to give up, got %v", err)
	}
	if got := calls.Load(); got != maxBackendsRefreshAttempts {
		t.Fatalf("expected %d FE queries, got %d", maxBackendsRefreshAttempts, got)
	}
	if meta.isBackendsCacheValid() {
		t.Fatal("expected the cache to stay invalid")
	}
}

func makeTestTableCatalog(count int) map[int64]*TableMeta {
	catalog := make(map[int64]*TableMeta, count)
	for i := 1; i <= count; i++ {
		id := int64(20000 + i)
		tblType := record.TableTypeOlap
		name := fmt.Sprintf("tbl_%03d", i)
		if i%10 == 0 {
			tblType = record.TableTypeView
			name = fmt.Sprintf("view_%03d", i)
		}
		catalog[id] = &TableMeta{
			Id:   id,
			Name: name,
			Type: tblType,
		}
	}
	return catalog
}

// TestMetaUpdateTableCachesFullDirectory verifies that after a cache clear,
// resolving 200 distinct tables via GetTableId / GetTable triggers only 1 FE
// table directory enumeration (rather than 200).
func TestMetaUpdateTableCachesFullDirectory(t *testing.T) {
	meta := NewMeta(&base.Spec{Database: "dest_db"})
	catalog := makeTestTableCatalog(200)

	var fetchCalls atomic.Int32
	meta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		fetchCalls.Add(1)
		return catalog, nil
	}

	meta.ClearTablesCache()
	for id, tbl := range catalog {
		gotId, err := meta.GetTableId(tbl.Name)
		if err != nil {
			t.Fatalf("GetTableId(%s) failed: %v", tbl.Name, err)
		}
		if gotId != id {
			t.Fatalf("GetTableId(%s): got %d, want %d", tbl.Name, gotId, id)
		}
	}
	if got := fetchCalls.Load(); got != 1 {
		t.Fatalf("expected 1 directory enumeration for 200 GetTableId calls, got %d", got)
	}

	for id, tbl := range catalog {
		gotTbl, err := meta.GetTable(id)
		if err != nil {
			t.Fatalf("GetTable(%d) failed: %v", id, err)
		}
		if gotTbl.Name != tbl.Name || gotTbl.Type != tbl.Type {
			t.Fatalf("GetTable(%d): got (%s, %s), want (%s, %s)", id, gotTbl.Name, gotTbl.Type, tbl.Name, tbl.Type)
		}
	}
	if got := fetchCalls.Load(); got != 1 {
		t.Fatalf("expected GetTable lookups to hit cache (still 1 enumeration), got %d", got)
	}
}

// TestMetaUpdateTableRefreshesRenameAndPreservesOtherPartitions checks that
// UpdateTable refreshes renamed/dropped tables in the cache while keeping
// cached partition metadata for other unchanged tables.
func TestMetaUpdateTableRefreshesRenameAndPreservesOtherPartitions(t *testing.T) {
	meta := NewMeta(&base.Spec{Database: "dest_db"})
	meta.fetchLowerCaseTableNamesFn = func() (int, error) { return 0, nil }

	current := map[int64]*TableMeta{
		101: {Id: 101, Name: "keep_tbl", Type: record.TableTypeOlap},
		102: {Id: 102, Name: "old_name", Type: record.TableTypeOlap},
		103: {Id: 103, Name: "dropped_tbl", Type: record.TableTypeOlap},
	}
	var mu sync.Mutex
	var fetchCalls atomic.Int32
	meta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		fetchCalls.Add(1)
		mu.Lock()
		defer mu.Unlock()
		out := make(map[int64]*TableMeta, len(current))
		for id, tbl := range current {
			cp := *tbl
			out[id] = &cp
		}
		return out, nil
	}

	if _, err := meta.GetTables(); err != nil {
		t.Fatalf("initial GetTables failed: %v", err)
	}
	keepTbl, err := meta.GetTable(101)
	if err != nil {
		t.Fatalf("GetTable(101) failed: %v", err)
	}
	keepTbl.PartitionIdMap[9001] = &PartitionMeta{Id: 9001, Name: "p1"}

	// Simulate rename 102: old_name -> new_name and drop 103.
	mu.Lock()
	current = map[int64]*TableMeta{
		101: {Id: 101, Name: "keep_tbl", Type: record.TableTypeOlap},
		102: {Id: 102, Name: "new_name", Type: record.TableTypeOlap},
	}
	mu.Unlock()

	gotId, err := meta.GetTableId("new_name")
	if err != nil {
		t.Fatalf("GetTableId(new_name) failed: %v", err)
	}
	if gotId != 102 {
		t.Fatalf("expected id 102 for new_name, got %d", gotId)
	}
	if got := fetchCalls.Load(); got != 2 {
		t.Fatalf("expected 2 directory enumerations, got %d", got)
	}

	// Unchanged table 101 keeps its cached partition map.
	keepAfter, err := meta.GetTable(101)
	if err != nil {
		t.Fatalf("GetTable(101) after refresh failed: %v", err)
	}
	if _, ok := keepAfter.PartitionIdMap[9001]; !ok {
		t.Fatal("expected unchanged table 101 to preserve cached PartitionIdMap")
	}

	// Stale old_name and dropped_tbl must not stay in cache; looking them up returns xerror.Meta.
	if _, err := meta.GetTableId("old_name"); !xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("expected xerror.Meta for renamed old_name, got %v", err)
	}
	if _, err := meta.GetTable(103); !xerror.IsCategory(err, xerror.Meta) {
		t.Fatalf("expected xerror.Meta for dropped table 103, got %v", err)
	}
}

func TestMetaGetTablesReturnsSnapshot(t *testing.T) {
	meta := NewMeta(&base.Spec{Database: "dest_db"})
	meta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		return map[int64]*TableMeta{
			101: {Id: 101, Name: "t1", Type: record.TableTypeOlap},
		}, nil
	}

	tables, err := meta.GetTables()
	if err != nil {
		t.Fatalf("GetTables failed: %v", err)
	}
	delete(tables, 101)

	dirty := meta.DirtyGetTables()
	if _, ok := dirty[101]; !ok {
		t.Fatal("expected mutating GetTables snapshot not to affect cached tables")
	}
	delete(dirty, 101)

	if tbl, err := meta.GetTable(101); err != nil || tbl.Name != "t1" {
		t.Fatalf("expected mutating DirtyGetTables snapshot not to affect cached tables, got tbl=%v err=%v", tbl, err)
	}
}

// TestMetaTableCacheConcurrentAccess exercises table directory cache reads,
// refreshes, and clears concurrently under -race.
func TestMetaTableCacheConcurrentAccess(t *testing.T) {
	meta := NewMeta(&base.Spec{Database: "dest_db"})
	catalog := makeTestTableCatalog(64)
	meta.fetchTablesFn = func() (map[int64]*TableMeta, error) {
		return catalog, nil
	}
	meta.fetchLowerCaseTableNamesFn = func() (int, error) {
		return 1, nil
	}

	done := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-done:
				return
			default:
			}
			if _, err := meta.GetTables(); err != nil {
				t.Errorf("GetTables failed: %v", err)
				return
			}
			if i%2 == 0 {
				meta.ClearTablesCache()
			} else {
				meta.ClearTable("dest_db", "tbl_001")
			}
		}
	}()

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				idx := (worker*13+i)%64 + 1
				name := fmt.Sprintf("tbl_%03d", idx)
				if idx%10 == 0 {
					name = fmt.Sprintf("view_%03d", idx)
				}
				if i%3 == 0 {
					name = "TBL_001"
				}
				if _, err := meta.GetTableId(name); err != nil {
					t.Errorf("GetTableId(%s) failed: %v", name, err)
					return
				}
				if _, err := meta.GetTable(int64(20000 + idx)); err != nil {
					t.Errorf("GetTable(%d) failed: %v", 20000+idx, err)
					return
				}
				_ = meta.DirtyGetTables()
			}
		}(g)
	}

	time.Sleep(100 * time.Millisecond)
	close(done)
	wg.Wait()
}
