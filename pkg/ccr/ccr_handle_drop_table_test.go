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
)

type fakeHandleMeta struct {
	ccr.Metaer
	mu     sync.Mutex
	tables map[int64]string
}

func (m *fakeHandleMeta) GetTableNameById(tableId int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tables[tableId], nil
}

func (m *fakeHandleMeta) ClearTablesCache() {}

type fakeHandleMetaFactory struct {
	src  *fakeHandleMeta
	dest *fakeHandleMeta
}

func (f *fakeHandleMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Host == "src" {
		return f.src
	}
	return f.dest
}

type fakeHandleSpecer struct {
	base.Specer
	mu     sync.Mutex
	tables map[int64]string
}

func (s *fakeHandleSpecer) DropTable(tableName string, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, name := range s.tables {
		if name == tableName {
			delete(s.tables, id)
			return nil
		}
	}
	return nil
}

type fakeHandleSpecerFactory struct {
	spec *fakeHandleSpecer
}

func (f *fakeHandleSpecerFactory) NewSpecer(*base.Spec) base.Specer { return f.spec }

type fakeHandleRpcFactory struct{}

func (f *fakeHandleRpcFactory) NewFeRpc(*base.Spec) (rpc.IFeRpc, error)    { return nil, nil }
func (f *fakeHandleRpcFactory) NewBeRpc(*base.Backend) (rpc.IBeRpc, error) { return nil, nil }

type fakeHandleThriftFactory struct{}

func (f *fakeHandleThriftFactory) NewThriftMeta(*base.Spec, rpc.IRpcFactory, []int64) (*ccr.ThriftMeta, error) {
	return nil, nil
}

func TestDropTableHandleVerifiesMappedDestTable(t *testing.T) {
	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "handle.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	tables := map[int64]string{2001: "t", 9001: "u"}
	srcMeta := &fakeHandleMeta{tables: map[int64]string{}}
	destMeta := &fakeHandleMeta{tables: tables}
	specer := &fakeHandleSpecer{tables: tables}
	factory := ccr.NewFactory(
		&fakeHandleRpcFactory{},
		&fakeHandleMetaFactory{src: srcMeta, dest: destMeta},
		&fakeHandleSpecerFactory{spec: specer},
		&fakeHandleThriftFactory{},
	)
	p := ccr.NewJobProgress("drop_handle_job", ccr.DBSync, db)
	p.SyncState = ccr.DBTablesIncrementalSync
	p.SubSyncState = ccr.Done
	p.CommitSeq = 102
	p.PrevCommitSeq = 100
	p.TableMapping = map[int64]int64{1001: 2001}
	p.TableNameMapping = map[int64]string{1001: "t"}
	p.TableCommitSeqMap = map[int64]int64{1001: math.MaxInt64}
	p.Persist()

	jobCfg, err := json.Marshal(map[string]any{
		"name":      "drop_handle_job",
		"sync_type": ccr.DBSync,
		"src":       base.Spec{Frontend: base.Frontend{Host: "src", Port: "9030", ThriftPort: "9020"}, Database: "src_db"},
		"dest":      base.Spec{Frontend: base.Frontend{Host: "dest", Port: "9030", ThriftPort: "9020"}, Database: "dest_db"},
	})
	if err != nil {
		t.Fatalf("marshal job: %v", err)
	}
	job, err := ccr.NewJobFromJson(string(jobCfg), db, factory)
	if err != nil {
		t.Fatalf("NewJobFromJson: %v", err)
	}
	if err := job.RecoverJobProgressForTest(); err != nil {
		t.Fatalf("RecoverJobProgressForTest: %v", err)
	}

	raw, err := json.Marshal(&record.DropTable{TableId: 1001, TableName: "u"})
	if err != nil {
		t.Fatalf("marshal DropTable: %v", err)
	}
	data := string(raw)
	seq := int64(102)
	typ := festruct.TBinlogType_DROP_TABLE
	binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	// Case 1: mapped target table t:2001 is dropped while unrelated u:9001 stays intact.
	if err := ccr.HandleBinlog(job, binlog); err != nil {
		t.Fatalf("HandleBinlog(DROP_TABLE): %v", err)
	}
	if len(tables) != 1 || tables[9001] != "u" {
		t.Fatalf("dest tables = %v, want only {9001: u}", tables)
	}
	jp := job.GetJobProgress()
	if _, ok := jp.TableMapping[1001]; ok {
		t.Fatalf("TableMapping still contains 1001")
	}
	if _, ok := jp.TableCommitSeqMap[1001]; ok {
		t.Fatalf("TableCommitSeqMap still contains 1001")
	}

	// Case 2: mapped dest table has unexpected name "z" -> stop with error and preserve TableMapping.
	tables[2001] = "z"
	jp.TableMapping = map[int64]int64{1001: 2001}
	jp.TableNameMapping = map[int64]string{1001: "t"}
	if err := ccr.HandleBinlog(job, binlog); err == nil {
		t.Fatalf("expected error when mapped dest table name is unexpected")
	}
	if tables[2001] != "z" || tables[9001] != "u" {
		t.Fatalf("dest tables modified unexpectedly: %v", tables)
	}
	if jp.TableMapping[1001] != 2001 {
		t.Fatalf("TableMapping lost on error: %v", jp.TableMapping)
	}
}
