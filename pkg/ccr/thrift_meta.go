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
	"flag"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	utils "github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"

	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"

	"github.com/tidwall/btree"
)

const (
	defaultThriftMetaCacheTTL        = 5 * time.Second
	defaultThriftMetaCacheMaxEntries = 64
)

// thriftMetaCacheTTL holds the short TTL for per-Job ThriftMeta reuse during
// consecutive UPSERT batches. 0 disables the cache.
var thriftMetaCacheTTL atomic.Int64

func init() {
	thriftMetaCacheTTL.Store(int64(defaultThriftMetaCacheTTL))
	flag.Func("thrift_meta_cache_ttl",
		"TTL for per-job ThriftMeta cache during consecutive UPSERTs (0 disables caching, default 5s)",
		func(val string) error {
			ttl, err := time.ParseDuration(val)
			if err != nil {
				return err
			}
			return SetThriftMetaCacheTTL(ttl)
		})
}

// SetThriftMetaCacheTTL sets the per-job ThriftMeta cache TTL.
// A negative ttl is rejected; 0 disables caching.
func SetThriftMetaCacheTTL(ttl time.Duration) error {
	if ttl < 0 {
		return xerror.Errorf(xerror.Normal, "thrift_meta_cache_ttl must not be negative, got %v", ttl)
	}
	thriftMetaCacheTTL.Store(int64(ttl))
	return nil
}

// GetThriftMetaCacheTTL returns the per-job ThriftMeta cache TTL; 0 means disabled.
func GetThriftMetaCacheTTL() time.Duration {
	return time.Duration(thriftMetaCacheTTL.Load())
}

type cachedThriftMeta struct {
	meta      *ThriftMeta
	fetchedAt time.Time
}

// thriftMetaCache caches immutable ThriftMeta snapshots per Job, separately for
// src and dest, keyed by (dbId, sorted unique tableIds). Zero value is ready to use.
type thriftMetaCache struct {
	mu         sync.Mutex
	generation uint64
	srcEntries map[string]*cachedThriftMeta
	dstEntries map[string]*cachedThriftMeta
	nowFn      func() time.Time // tests only; nil uses time.Now
}

func (c *thriftMetaCache) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *thriftMetaCache) currentGeneration() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

func (c *thriftMetaCache) get(isSrc bool, key string) (*ThriftMeta, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	gen := c.generation
	ttl := GetThriftMetaCacheTTL()
	if ttl <= 0 {
		return nil, gen, false
	}

	var entries map[string]*cachedThriftMeta
	if isSrc {
		entries = c.srcEntries
	} else {
		entries = c.dstEntries
	}
	if len(entries) == 0 {
		return nil, gen, false
	}

	entry, ok := entries[key]
	if !ok {
		return nil, gen, false
	}
	if c.now().Sub(entry.fetchedAt) >= ttl {
		delete(entries, key)
		return nil, gen, false
	}
	return entry.meta, gen, true
}

func (c *thriftMetaCache) put(isSrc bool, key string, meta *ThriftMeta, generation uint64) {
	if meta == nil {
		return
	}
	ttl := GetThriftMetaCacheTTL()
	if ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Do not write back a result fetched before an invalidation.
	if c.generation != generation {
		return
	}

	var entries map[string]*cachedThriftMeta
	if isSrc {
		if c.srcEntries == nil {
			c.srcEntries = make(map[string]*cachedThriftMeta)
		}
		entries = c.srcEntries
	} else {
		if c.dstEntries == nil {
			c.dstEntries = make(map[string]*cachedThriftMeta)
		}
		entries = c.dstEntries
	}

	now := c.now()
	if _, exists := entries[key]; !exists && len(entries) >= defaultThriftMetaCacheMaxEntries {
		for k, e := range entries {
			if now.Sub(e.fetchedAt) >= ttl {
				delete(entries, k)
			}
		}
		if len(entries) >= defaultThriftMetaCacheMaxEntries {
			var oldestKey string
			var oldestTime time.Time
			first := true
			for k, e := range entries {
				if first || e.fetchedAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = e.fetchedAt
					first = false
				}
			}
			if !first {
				delete(entries, oldestKey)
			}
		}
	}

	entries[key] = &cachedThriftMeta{
		meta:      meta,
		fetchedAt: now,
	}
}

func (c *thriftMetaCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.generation++
	c.srcEntries = nil
	c.dstEntries = nil
}

func normalizeTableIds(tableIds []int64) []int64 {
	if len(tableIds) <= 1 {
		out := make([]int64, len(tableIds))
		copy(out, tableIds)
		return out
	}

	sorted := make([]int64, len(tableIds))
	copy(sorted, tableIds)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	unique := sorted[:1]
	for _, id := range sorted[1:] {
		if id != unique[len(unique)-1] {
			unique = append(unique, id)
		}
	}
	return unique
}

func thriftMetaCacheKey(dbId int64, sortedUniqueTableIds []int64) string {
	var sb strings.Builder
	sb.WriteString(strconv.FormatInt(dbId, 10))
	sb.WriteByte(':')
	for i, id := range sortedUniqueTableIds {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(strconv.FormatInt(id, 10))
	}
	return sb.String()
}

func cloneSpecForThriftMeta(spec *base.Spec) *base.Spec {
	if spec == nil {
		return nil
	}
	copied := *spec
	if spec.HostMapping != nil {
		copied.HostMapping = utils.CopyMap(spec.HostMapping)
	}
	return &copied
}

var DefaultThriftMetaFactory ThriftMetaFactory = &defaultThriftMetaFactory{}

type ThriftMetaFactory interface {
	NewThriftMeta(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error)
}

type defaultThriftMetaFactory struct{}

func (dtmf *defaultThriftMetaFactory) NewThriftMeta(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	return NewThriftMeta(spec, rpcFactory, tableIds)
}

func NewThriftMeta(spec *base.Spec, rpcFactory rpc.IRpcFactory, tableIds []int64) (*ThriftMeta, error) {
	specCopy := cloneSpecForThriftMeta(spec)
	meta := NewMeta(specCopy)
	feRpc, err := rpcFactory.NewFeRpc(spec)
	if err != nil {
		return nil, err
	}

	// Fetch backends and table meta concurrently to avoid serial FE RTTs.
	var (
		backendMetaResp *festruct.TGetBackendMetaResult_
		backendErr      error
		tableMetaResp   *festruct.TGetMetaResult_
		tableErr        error
		wg              sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		backendMetaResp, backendErr = feRpc.GetBackends(specCopy)
	}()
	go func() {
		defer wg.Done()
		tableMetaResp, tableErr = feRpc.GetTableMeta(specCopy, tableIds)
	}()
	wg.Wait()

	// Step 1: validate and build backends
	if backendErr != nil {
		return nil, backendErr
	}

	if backendMetaResp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
		return nil, xerror.Errorf(xerror.Meta, "get backend meta failed, status: %s", backendMetaResp.GetStatus())
	}

	if !backendMetaResp.IsSetBackends() {
		return nil, xerror.New(xerror.Meta, "get backend meta failed, backend meta not set")
	}

	meta.Backends = make(map[int64]*base.Backend, len(backendMetaResp.GetBackends()))
	for _, backend := range backendMetaResp.GetBackends() {
		backendMeta := &base.Backend{
			Id:       backend.GetId(),
			Host:     backend.GetHost(),
			BePort:   uint16(backend.GetBePort()),
			HttpPort: uint16(backend.GetHttpPort()),
			BrpcPort: uint16(backend.GetBrpcPort()),
		}
		meta.Backends[backendMeta.Id] = backendMeta
	}

	// Step 2: validate and build table metas
	if tableErr != nil {
		return nil, tableErr
	}

	if tableMetaResp.GetStatus().GetStatusCode() != tstatus.TStatusCode_OK {
		return nil, xerror.Errorf(xerror.Meta, "get table meta failed, status: %s", tableMetaResp.GetStatus())
	}

	if !tableMetaResp.IsSetDbMeta() {
		return nil, xerror.New(xerror.Meta, "get table meta failed, db meta not set")
	}

	dbMeta := tableMetaResp.GetDbMeta()
	meta.Id = dbMeta.GetId()
	for _, table := range dbMeta.GetTables() {
		partitions := table.GetPartitions()
		tableMeta := &TableMeta{
			DatabaseMeta:      &meta.DatabaseMeta,
			Id:                table.GetId(),
			Name:              table.GetName(),
			PartitionIdMap:    make(map[int64]*PartitionMeta, len(partitions)),
			PartitionRangeMap: make(map[string]*PartitionMeta, len(partitions)),
		}
		meta.Tables[tableMeta.Id] = tableMeta
		meta.TableName2IdMap[tableMeta.Name] = tableMeta.Id

		for _, partition := range partitions {
			indexes := partition.GetIndexes()
			partitionMeta := &PartitionMeta{
				TableMeta:      tableMeta,
				Id:             partition.GetId(),
				Name:           partition.GetName(),
				Range:          partition.GetRange(),
				VisibleVersion: partition.GetVisibleVersion(),
				IndexIdMap:     make(map[int64]*IndexMeta, len(indexes)),
				IndexNameMap:   make(map[string]*IndexMeta, len(indexes)),
			}
			tableMeta.PartitionIdMap[partitionMeta.Id] = partitionMeta
			tableMeta.PartitionRangeMap[partitionMeta.Range] = partitionMeta

			for _, index := range indexes {
				indexName := index.GetName()
				isBaseIndex := indexName == tableMeta.Name // it is accurate, since lock is held
				indexMeta := &IndexMeta{
					PartitionMeta: partitionMeta,
					Id:            index.GetId(),
					Name:          indexName,
					IsBaseIndex:   isBaseIndex,
					TabletMetas:   btree.NewMap[int64, *TabletMeta](degree),
					ReplicaMetas:  btree.NewMap[int64, *ReplicaMeta](degree),
				}
				partitionMeta.IndexIdMap[indexMeta.Id] = indexMeta
				partitionMeta.IndexNameMap[indexMeta.Name] = indexMeta
				if tableMeta.Name == indexMeta.Name {
					tableMeta.BaseIndexId = indexMeta.Id
				}

				for _, tablet := range index.GetTablets() {
					tabletMeta := &TabletMeta{
						IndexMeta:    indexMeta,
						Id:           tablet.GetId(),
						ReplicaMetas: btree.NewMap[int64, *ReplicaMeta](degree),
					}
					indexMeta.TabletMetas.Set(tabletMeta.Id, tabletMeta)

					for _, replica := range tablet.GetReplicas() {
						replicaMeta := &ReplicaMeta{
							TabletMeta: tabletMeta,
							Id:         replica.GetId(),
							TabletId:   tabletMeta.Id,
							BackendId:  replica.GetBackendId(),
							Version:    replica.GetVersion(),
						}
						tabletMeta.ReplicaMetas.Set(replicaMeta.Id, replicaMeta)
						indexMeta.ReplicaMetas.Set(replicaMeta.Id, replicaMeta)
					}
				}
			}
		}
	}

	droppedPartitions := make(map[int64]struct{}, len(dbMeta.GetDroppedPartitions()))
	for _, partition := range dbMeta.GetDroppedPartitions() {
		droppedPartitions[partition] = struct{}{}
	}
	droppedTables := make(map[int64]struct{}, len(dbMeta.GetDroppedTables()))
	for _, table := range dbMeta.GetDroppedTables() {
		droppedTables[table] = struct{}{}
	}
	droppedIndexes := make(map[int64]struct{}, len(dbMeta.GetDroppedIndexes()))
	for _, index := range dbMeta.GetDroppedIndexes() {
		droppedIndexes[index] = struct{}{}
	}
	droppedIndexMap := utils.CopyMap(dbMeta.GetDroppedIndexMap())
	droppedTableMap := utils.CopyMap(dbMeta.GetDroppedTableMap())
	droppedPartitionMap := utils.CopyMap(dbMeta.GetDroppedPartitionMap())

	return &ThriftMeta{
		meta:                meta,
		droppedPartitions:   droppedPartitions,
		droppedTables:       droppedTables,
		droppedIndexes:      droppedIndexes,
		droppedIndexMap:     droppedIndexMap,
		droppedTableMap:     droppedTableMap,
		droppedPartitionMap: droppedPartitionMap,
	}, nil
}

type ThriftMeta struct {
	meta                *Meta
	droppedPartitions   map[int64]struct{}
	droppedTables       map[int64]struct{}
	droppedIndexes      map[int64]struct{}
	droppedIndexMap     map[int64]int64
	droppedTableMap     map[int64]int64
	droppedPartitionMap map[int64]int64
}

func (tm *ThriftMeta) GetTablets(tableId, partitionId, indexId int64) (*btree.Map[int64, *TabletMeta], error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	partitionMeta, ok := tableMeta.PartitionIdMap[partitionId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionId: %d not found", dbId, tableId, partitionId)
	}

	indexMeta, ok := partitionMeta.IndexIdMap[indexId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionId: %d, indexId: %d not found", dbId, tableId, partitionId, indexId)
	}

	return indexMeta.TabletMetas, nil
}

func (tm *ThriftMeta) GetPartitionIdByRange(tableId int64, partitionRange string) (int64, error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return 0, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	partitionMeta, ok := tableMeta.PartitionRangeMap[partitionRange]
	if !ok {
		return 0, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionRange: %s not found", dbId, tableId, partitionRange)
	}

	return partitionMeta.Id, nil
}

func (tm *ThriftMeta) GetPartitionRangeMap(tableId int64) (map[string]*PartitionMeta, error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	return tableMeta.PartitionRangeMap, nil
}

func (tm *ThriftMeta) GetIndexIdMap(tableId, partitionId int64) (map[int64]*IndexMeta, error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	partitionMeta, ok := tableMeta.PartitionIdMap[partitionId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionId: %d not found", dbId, tableId, partitionId)
	}

	return partitionMeta.IndexIdMap, nil
}

func (tm *ThriftMeta) GetIndexNameMap(tableId, partitionId int64) (map[string]*IndexMeta, *IndexMeta, error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return nil, nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	partitionMeta, ok := tableMeta.PartitionIdMap[partitionId]
	if !ok {
		return nil, nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionId: %d not found", dbId, tableId, partitionId)
	}

	baseIndex, ok := partitionMeta.IndexNameMap[tableMeta.Name]
	if !ok {
		return nil, nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionId: %d, indexName: %s not found", dbId, tableId, partitionId, tableMeta.Name)
	}

	return partitionMeta.IndexNameMap, baseIndex, nil
}

func (tm *ThriftMeta) GetBackendMap() (map[int64]*base.Backend, error) {
	backends := make(map[int64]*base.Backend, len(tm.meta.Backends))
	for id, backend := range tm.meta.Backends {
		copied := *backend
		if tm.meta.HostMapping != nil {
			host, ok := tm.meta.HostMapping[copied.Host]
			if !ok {
				return nil, xerror.Errorf(xerror.Normal,
					"the public ip of host %s is not found, consider adding it via HTTP API /update_host_mapping", copied.Host)
			}
			copied.Host = host
		}
		backends[id] = &copied
	}
	return backends, nil
}

// Whether the target partition are dropped
func (tm *ThriftMeta) IsPartitionDropped(partitionId int64) bool {
	_, ok := tm.droppedPartitions[partitionId]
	return ok
}

// Whether the target table are dropped
func (tm *ThriftMeta) IsTableDropped(tableId int64) bool {
	_, ok := tm.droppedTables[tableId]
	return ok
}

// Whether the target index are dropped
func (tm *ThriftMeta) IsIndexDropped(indexId int64) bool {
	_, ok := tm.droppedIndexes[indexId]
	return ok
}

func (tm *ThriftMeta) GetDroppedIndexMap() map[int64]int64 {
	return tm.droppedIndexMap
}

func (tm *ThriftMeta) GetDroppedPartitionMap() map[int64]int64 {
	return tm.droppedPartitionMap
}

func (tm *ThriftMeta) GetDroppedTableMap() map[int64]int64 {
	return tm.droppedTableMap
}

func (tm *ThriftMeta) GetTable(tableId int64) (*TableMeta, error) {
	dbId := tm.meta.Id

	tableMeta, ok := tm.meta.Tables[tableId]
	if !ok {
		return nil, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d not found", dbId, tableId)
	}

	return tableMeta, nil
}
