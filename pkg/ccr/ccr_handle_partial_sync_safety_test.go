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
package ccr_test

import (
	"encoding/json"
	"math"
	"path/filepath"
	"sync"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type handleSafetyMeta struct {
	ccr.Metaer
	mu     sync.Mutex
	tables map[int64]string
}

func (m *handleSafetyMeta) GetTableNameById(tableId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tables[tableId], nil
}

func (m *handleSafetyMeta) GetTable(tableId int64) (*ccr.TableMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if name, ok := m.tables[tableId]; ok {
		return &ccr.TableMeta{Id: tableId, Name: name, Type: record.TableTypeOlap}, nil
	}
	return nil, nil
}

func (m *handleSafetyMeta) ClearTablesCache() {}

type handleSafetyMetaFactory struct {
	src  *handleSafetyMeta
	dest *handleSafetyMeta
}

func (f *handleSafetyMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type handleSafetySpecer struct {
	base.Specer
	mu           sync.Mutex
	droppedTbls  []string
	droppedParts []string
	addedParts   []string
	renamedParts []string
}

func (s *handleSafetySpecer) DropTable(tableName string, _ bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.droppedTbls = append(s.droppedTbls, tableName)
	return nil
}

func (s *handleSafetySpecer) DropPartition(destTableName string, dp *record.DropPartition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.droppedParts = append(s.droppedParts, destTableName+"."+dp.PartitionName)
	return nil
}

func (s *handleSafetySpecer) AddPartition(destTableName string, ap *record.AddPartition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addedParts = append(s.addedParts, destTableName+":"+ap.Sql)
	return nil
}

func (s *handleSafetySpecer) RenamePartition(destTableName, oldName, newName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renamedParts = append(s.renamedParts, destTableName+":"+oldName+"->"+newName)
	return nil
}

type handleSafetySpecerFactory struct{ spec *handleSafetySpecer }

func (f *handleSafetySpecerFactory) NewSpecer(*base.Spec) base.Specer { return f.spec }

type handleSafetyRpcFactory struct{}

func (f *handleSafetyRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return nil, nil }
func (f *handleSafetyRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return nil, nil }

type handleSafetyThriftFactory struct{}

func (f *handleSafetyThriftFactory) NewThriftMeta(*base.Spec, rpc.IRpcFactory, []int64) (*ccr.ThriftMeta, error) {
	return nil, nil
}

func newRegisteredHandleSafetyJob(t *testing.T, jobName string, srcTables, destTables map[int64]string, setup func(p *ccr.JobProgress)) (*ccr.Job, *handleSafetySpecer) {
	t.Helper()
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "handle_safety.db"))
	require.NoError(t, err)
	specer := &handleSafetySpecer{}
	factory := ccr.NewFactory(
		&handleSafetyRpcFactory{},
		&handleSafetyMetaFactory{
			src:  &handleSafetyMeta{tables: srcTables},
			dest: &handleSafetyMeta{tables: destTables},
		},
		&handleSafetySpecerFactory{spec: specer},
		&handleSafetyThriftFactory{},
	)
	p := ccr.NewJobProgress(jobName, ccr.DBSync, db)
	p.SyncState = ccr.DBTablesIncrementalSync
	p.SubSyncState = ccr.Done
	p.CommitSeq = 125
	p.PrevCommitSeq = 120
	setup(p)
	p.Persist()

	cfg, err := json.Marshal(map[string]any{
		"name":      jobName,
		"sync_type": ccr.DBSync,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"},
	})
	require.NoError(t, err)
	job, err := ccr.NewJobFromJson(string(cfg), db, factory)
	require.NoError(t, err)
	require.NoError(t, job.RecoverJobProgressForTest())
	return job, specer
}

func TestRegisteredHandles_PartitionFilteringAndRecoverSafety(t *testing.T) {
	job, specer := newRegisteredHandleSafetyJob(
		t,
		"handle_part_safety",
		map[int64]string{100: "t1"},
		map[int64]string{200: "t1"},
		func(p *ccr.JobProgress) {
			p.TableMapping = map[int64]int64{100: 200}
			p.TableNameMapping = map[int64]string{100: "t1"}
			p.PartitionCommitSeqMap = map[int64]int64{9001: 150}
			p.TablePartitionCommitSeqMap = map[int64]map[string]int64{100: {"p1": 150}}
		},
	)

	// Covered DROP_PARTITION p1 must be skipped by registered DropPartitionHandle.
	seq := int64(125)
	dpTyp := festruct.TBinlogType_DROP_PARTITION
	dpData := `{"tableId":100,"sql":"DROP PARTITION p1","partitionName":"p1","isTempPartition":false}`
	require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &dpTyp, Data: &dpData}))
	require.Empty(t, specer.droppedParts)

	// Uncovered DROP_PARTITION p2 must execute.
	dpP2 := `{"tableId":100,"sql":"DROP PARTITION p2","partitionName":"p2","isTempPartition":false}`
	require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &dpTyp, Data: &dpP2}))
	require.Equal(t, []string{"t1.p2"}, specer.droppedParts)

	// Covered ADD_PARTITION p1 must be skipped.
	apTyp := festruct.TBinlogType_ADD_PARTITION
	apP1 := `{"dbId":1,"tableId":100,"sql":"ADD PARTITION p1 VALUES LESS THAN (\"10\")","isTempPartition":false}`
	require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &apTyp, Data: &apP1}))
	require.Empty(t, specer.addedParts)

	// Covered RENAME_PARTITION (partitionId=9001) must be skipped.
	rpTyp := festruct.TBinlogType_RENAME_PARTITION
	rpP1 := `{"db":1,"tb":100,"p":9001,"oP":"p1_old","nP":"p1"}`
	require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &rpTyp, Data: &rpP1}))
	require.Empty(t, specer.renamedParts)
}

func TestRegisteredHandles_RecoverTableNotSwallowedByDroppedSentinel(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(p *ccr.JobProgress)
	}{
		{
			name: "explicit_dropped_partial_sync_tables",
			setup: func(p *ccr.JobProgress) {
				p.DroppedPartialSyncTables = map[int64]int64{100: 100}
			},
		},
		{
			name: "legacy_max_int64_checkpoint",
			setup: func(p *ccr.JobProgress) {
				p.TableCommitSeqMap = map[int64]int64{100: math.MaxInt64}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, _ := newRegisteredHandleSafetyJob(
				t,
				"handle_recover_"+tc.name,
				map[int64]string{100: "t1"},
				map[int64]string{},
				func(p *ccr.JobProgress) {
					p.CommitSeq = 200
					tc.setup(p)
				},
			)
			seq := int64(200)
			recTyp := festruct.TBinlogType_RECOVER_INFO
			recData := `{"dbId":1,"tableId":100,"tableName":"t1","partitionId":-1}`
			require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &recTyp, Data: &recData}))
			jp := job.GetJobProgress()
			require.Equal(t, ccr.DBPartialSync, jp.SyncState)
			require.NotContains(t, jp.DroppedPartialSyncTables, int64(100))
			require.NotContains(t, jp.TableCommitSeqMap, int64(100))
		})
	}
}

func TestRegisteredHandles_DropTableRefusesSharedDestId(t *testing.T) {
	job, specer := newRegisteredHandleSafetyJob(
		t,
		"handle_drop_shared",
		map[int64]string{},
		map[int64]string{21: "t1"},
		func(p *ccr.JobProgress) {
			p.CommitSeq = 105
			p.TableMapping = map[int64]int64{10: 21, 11: 21}
			p.TableNameMapping = map[int64]string{10: "t1", 11: "t1"}
			p.DroppedPartialSyncTables = map[int64]int64{10: 100}
		},
	)
	seq := int64(105)
	dropTyp := festruct.TBinlogType_DROP_TABLE
	dropData := `{"dbId":1,"tableId":10,"tableName":"t1","isView":false}`
	require.NoError(t, ccr.HandleBinlog(job, &festruct.TBinlog{CommitSeq: &seq, Type: &dropTyp, Data: &dropData}))
	require.Empty(t, specer.droppedTbls, "must not drop dest table shared with recreated active src table 11")
	jp := job.GetJobProgress()
	require.NotContains(t, jp.TableMapping, int64(10))
	require.NotContains(t, jp.DroppedPartialSyncTables, int64(10))
	require.Equal(t, int64(21), jp.TableMapping[11])
}
