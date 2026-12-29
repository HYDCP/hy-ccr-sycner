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
	"fmt"
	"sort"
	"strings"

	base "github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/btree"
)

const (
	IndexTypeInverted string = "INVERTED"
)

type DatabaseMeta struct {
	Id     int64
	Tables map[int64]*TableMeta // tableId -> tableMeta
}

type TableMeta struct {
	DatabaseMeta             *DatabaseMeta
	Id                       int64
	BaseIndexId              int64
	Name                     string // maybe dirty, such after rename
	Type                     string
	PartitionIdMap           map[int64]*PartitionMeta    // partitionId -> partitionMeta
	PartitionRangeMap        map[string]*PartitionMeta   // partitionRange -> formal partitionMeta
	AmbiguousPartitionRanges map[string][]*PartitionMeta // partitionRange -> conflicting non-temp partitions
}

// Stringer
func (t *TableMeta) String() string {
	return fmt.Sprintf("TableMeta{(id:%d), (name:%s), (type:%s)}", t.Id, t.Name, t.Type)
}

// registerPartitionRange indexes a formal partition by its range.
// Temporary partitions never enter or overwrite PartitionRangeMap.
// If multiple non-temp partitions share the same range (e.g. an older FE omits is_temp
// and returns both formal and temp partitions), the range is marked ambiguous and removed
// from PartitionRangeMap so routing never depends on partition return order.
func (t *TableMeta) registerPartitionRange(partition *PartitionMeta) {
	if partition == nil {
		return
	}
	if partition.IsTemp {
		log.Debugf("skip temp partition %d (%s) range %q from table %d (%s) range map",
			partition.Id, partition.Name, partition.Range, t.Id, t.Name)
		return
	}
	if t.PartitionRangeMap == nil {
		t.PartitionRangeMap = make(map[string]*PartitionMeta)
	}

	r := partition.Range
	if conflicts, ambiguous := t.AmbiguousPartitionRanges[r]; ambiguous {
		for _, existing := range conflicts {
			if existing.Id == partition.Id {
				return
			}
		}
		t.AmbiguousPartitionRanges[r] = append(conflicts, partition)
		log.Warnf("ambiguous partition range %q in table %d (%s), matched partitions: %s",
			r, t.Id, t.Name, formatPartitionMetas(t.AmbiguousPartitionRanges[r]))
		return
	}

	if existing, ok := t.PartitionRangeMap[r]; ok {
		if existing.Id == partition.Id {
			t.PartitionRangeMap[r] = partition
			return
		}
		if t.AmbiguousPartitionRanges == nil {
			t.AmbiguousPartitionRanges = make(map[string][]*PartitionMeta)
		}
		t.AmbiguousPartitionRanges[r] = []*PartitionMeta{existing, partition}
		delete(t.PartitionRangeMap, r)
		log.Warnf("ambiguous partition range %q in table %d (%s), matched partitions: %s",
			r, t.Id, t.Name, formatPartitionMetas(t.AmbiguousPartitionRanges[r]))
		return
	}

	t.PartitionRangeMap[r] = partition
}

func (t *TableMeta) resolvePartitionIdByRange(dbId int64, partitionRange string) (int64, error) {
	if conflicts, ambiguous := t.AmbiguousPartitionRanges[partitionRange]; ambiguous && len(conflicts) > 1 {
		return 0, newAmbiguousPartitionRangeError(dbId, t.Id, partitionRange, conflicts)
	}

	partitionMeta, ok := t.PartitionRangeMap[partitionRange]
	if !ok {
		return 0, xerror.Errorf(xerror.Meta, "dbId: %d, tableId: %d, partitionRange: %s not found", dbId, t.Id, partitionRange)
	}
	if partitionMeta.IsTemp {
		return 0, xerror.Errorf(xerror.Normal, "dbId: %d, tableId: %d, partitionRange: %s matched temp partition %d (%s)",
			dbId, t.Id, partitionRange, partitionMeta.Id, partitionMeta.Name)
	}

	return partitionMeta.Id, nil
}

func formatPartitionMetas(partitions []*PartitionMeta) string {
	sorted := make([]*PartitionMeta, len(partitions))
	copy(sorted, partitions)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Id < sorted[j].Id
	})
	parts := make([]string, 0, len(sorted))
	for _, p := range sorted {
		parts = append(parts, fmt.Sprintf("%d(%s)", p.Id, p.Name))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func newAmbiguousPartitionRangeError(dbId, tableId int64, partitionRange string, conflicts []*PartitionMeta) error {
	return xerror.XWrapf(errAmbiguousPartitionRange,
		"dbId: %d, tableId: %d, partitionRange: %s matched multiple partitions: %s",
		dbId, tableId, partitionRange, formatPartitionMetas(conflicts))
}

type PartitionMeta struct {
	TableMeta      *TableMeta
	Id             int64
	Name           string
	Range          string
	VisibleVersion int64
	IsTemp         bool
	IndexIdMap     map[int64]*IndexMeta  // indexId -> indexMeta
	IndexNameMap   map[string]*IndexMeta // indexName -> indexMeta
}

// Stringer
func (p *PartitionMeta) String() string {
	return fmt.Sprintf("PartitionMeta{(id:%d), (name:%s), (range:%s), (isTemp:%t)}", p.Id, p.Name, p.Range, p.IsTemp)
}

type IndexMeta struct {
	PartitionMeta *PartitionMeta
	Id            int64
	Name          string
	IsBaseIndex   bool
	TabletMetas   *btree.Map[int64, *TabletMeta]  // tabletId -> tablet
	ReplicaMetas  *btree.Map[int64, *ReplicaMeta] // replicaId -> replica
}

type TabletMeta struct {
	IndexMeta    *IndexMeta
	Id           int64
	ReplicaMetas *btree.Map[int64, *ReplicaMeta] // replicaId -> replica
}

type ReplicaMeta struct {
	TabletMeta *TabletMeta
	Id         int64
	TabletId   int64
	BackendId  int64
	Version    int64
}

type MaterializedIndexDesc struct {
	IndexName     string
	IndexKeysType string
	ColumnDesc    []ColumnDesc
}

func (m *MaterializedIndexDesc) String() string {
	return fmt.Sprintf("MaterializedIndexDesc{ indexName:%s, indexKeysType:%s, columnDesc:%v}",
		m.IndexName, m.IndexKeysType, m.ColumnDesc)
}

type ColumnDesc struct {
	Name         string
	Type         string
	InternalType string
	IsNull       bool
	IsKey        bool
	Default      string
	Extra        string
	Visible      bool
}

func (c *ColumnDesc) String() string {
	return fmt.Sprintf("ColumnDesc{ name:%s, type:%s, isNull:%t, isKey:%t, visible:%t}",
		c.Name, c.Type, c.IsNull, c.IsKey, c.Visible)
}

type IndexDesc struct {
	Name      string
	IndexType string
}

func (i *IndexDesc) String() string {
	return fmt.Sprintf("IndexDesc{ name:%s, indexType:%s}", i.Name, i.IndexType)
}

type MetaCleaner interface {
	ClearDB(dbName string)
	ClearTable(dbName string, tableName string)
}

type IngestBinlogMetaer interface {
	GetTablets(tableId, partitionId, indexId int64) (*btree.Map[int64, *TabletMeta], error)
	GetPartitionIdByRange(tableId int64, partitionRange string) (int64, error)
	GetPartitionRangeMap(tableId int64) (map[string]*PartitionMeta, error)
	GetIndexIdMap(tableId, partitionId int64) (map[int64]*IndexMeta, error)
	GetIndexNameMap(tableId, partitionId int64) (map[string]*IndexMeta, *IndexMeta, error)
	GetBackendMap() (map[int64]*base.Backend, error)
	IsPartitionDropped(partitionId int64) bool
	IsTableDropped(tableId int64) bool
	IsIndexDropped(indexId int64) bool
	GetDroppedIndexMap() map[int64]int64
	GetDroppedPartitionMap() map[int64]int64
	GetDroppedTableMap() map[int64]int64
}

type Metaer interface {
	GetDbId() (int64, error)
	GetFullTableName(tableName string) string

	UpdateTable(tableName string, tableId int64) (*TableMeta, error)
	GetTable(tableId int64) (*TableMeta, error)
	GetTableId(tableName string) (int64, error)
	GetTableNameById(tableId int64) (string, error)
	GetTables() (map[int64]*TableMeta, error)
	DescribeTableAll(tableName string) (map[string]*MaterializedIndexDesc, error)

	UpdatePartitions(tableId int64) error
	GetPartitionIdMap(tableId int64) (map[int64]*PartitionMeta, error)
	GetPartitionIds(tableName string) ([]int64, error)
	GetPartitionName(tableId int64, partitionId int64) (string, error)
	GetPartitionRange(tableId int64, partitionId int64) (string, error)
	GetPartitionIdByName(tableId int64, partitionName string) (int64, error)

	GetFrontends() ([]*base.Frontend, error)
	UpdateBackends() error
	GetBackends() ([]*base.Backend, error)
	GetBackendId(host, portStr string) (int64, error)
	InvalidateBackendsCache() // invalidate cache when cluster scaled

	UpdateIndexes(tableId, partitionId int64) error
	ShowIndexes(tableName string) ([]*IndexDesc, error)
	ShowTables() ([]string, error)

	UpdateReplicas(tableId, partitionId int64) error
	GetReplicas(tableId, partitionId int64) (*btree.Map[int64, *ReplicaMeta], error)

	UpdateToken(rpcFactory rpc.IRpcFactory) error
	GetMasterToken(rpcFactory rpc.IRpcFactory) (string, error)

	CheckBinlogFeature() error
	DirtyGetTables() map[int64]*TableMeta
	ClearTablesCache()

	IngestBinlogMetaer

	MetaCleaner
}
