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
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type separatedReplaceSpecStub struct {
	base.Specer
	exists       map[string]bool
	replaceCalls []string
}

func (s *separatedReplaceSpecStub) CheckTableExistsByName(name string) (bool, error) {
	return s.exists[name], nil
}
func (s *separatedReplaceSpecStub) GetLowerCaseTableNames() (int, error) { return 0, nil }
func (s *separatedReplaceSpecStub) ReplaceTable(fromName, toName string, swap bool) error {
	s.replaceCalls = append(s.replaceCalls, fromName+"->"+toName)
	return nil
}

type separatedReplaceMetaStub struct {
	ccr.Metaer
	tableNameById map[int64]string
}

func (m *separatedReplaceMetaStub) GetTableNameById(id int64) (string, error) {
	return m.tableNameById[id], nil
}
func (m *separatedReplaceMetaStub) GetTables() (map[int64]*ccr.TableMeta, error) {
	res := make(map[int64]*ccr.TableMeta, len(m.tableNameById))
	for id, name := range m.tableNameById {
		res[id] = &ccr.TableMeta{Id: id, Name: name, Type: record.TableTypeOlap}
	}
	return res, nil
}
func (m *separatedReplaceMetaStub) ClearTablesCache() {}

type separatedReplaceMetaFactory struct {
	src  ccr.Metaer
	dest ccr.Metaer
}

func (f *separatedReplaceMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Database == "src_db" {
		return f.src
	}
	return f.dest
}

type separatedReplaceSpecFactory struct {
	src  base.Specer
	dest base.Specer
}

func (f *separatedReplaceSpecFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Database == "src_db" {
		return f.src
	}
	return f.dest
}

// Regression test for buildGenericHandleMethod + ReplaceTableHandle:
// When OriginTableId is already synced (650 >= 601) and NewTableId is NOT synced (500 < 601)
// with SwapTable=true, HandleBinlog must NOT short-circuit on OriginTableId; it must trigger
// DBPartialSync with replace=true for NewTableId.
func TestReplaceTableSeperatedHandleTriggersPartialSyncWhenOnlyOriginSynced(t *testing.T) {
	defer ccr.SetFeatureSeperatedHandlesForTest(true)()

	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "sep_replace.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	jobJson := `{"name":"sep_rjob","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
	require.NoError(t, db.AddJob("sep_rjob", jobJson, "S1"))

	p := ccr.NewJobProgress("sep_rjob", ccr.DBSync, db)
	p.TableMapping = map[int64]int64{10: 110, 20: 120}
	p.TableNameMapping = map[int64]string{10: "t1", 20: "t2"}
	p.TableCommitSeqMap = map[int64]int64{10: 650, 20: 500}
	p.NextWithPersist(600, ccr.DBTablesIncrementalSync, ccr.Done, "")

	destSpec := &separatedReplaceSpecStub{exists: map[string]bool{"t2": true}}
	destMeta := &separatedReplaceMetaStub{tableNameById: map[int64]string{110: "t2", 120: "t2_old"}}
	factory := ccr.NewFactory(nil,
		&separatedReplaceMetaFactory{src: &separatedReplaceMetaStub{}, dest: destMeta},
		&separatedReplaceSpecFactory{src: &separatedReplaceSpecStub{}, dest: destSpec},
		ccr.DefaultThriftMetaFactory)

	j, err := ccr.NewJobFromJson(jobJson, db, factory)
	require.NoError(t, err)
	require.NoError(t, j.RecoverJobProgressForTest())

	seq := int64(601)
	typ := festruct.TBinlogType_REPLACE_TABLE
	data := `{"dbId":1,"origTblId":10,"origTblName":"t1","newTblName":20,"actualNewTblName":"t2","swapTable":true}`
	binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	require.NoError(t, j.HandleBinlogForTest(binlog))

	jp := j.GetJobProgress()
	require.Equal(t, ccr.DBPartialSync, jp.SyncState)
	require.NotNil(t, jp.PartialSyncData)
	require.Equal(t, int64(20), jp.PartialSyncData.TableId)
	require.Equal(t, "t1", jp.PartialSyncData.Table)
	require.NotEmpty(t, jp.TableAliases["t1"], "swap partial sync must use replace=true alias")
}

// Regression test for separated handle path with SwapTable=false and only OriginTableId synced:
// must execute dest ReplaceTable instead of skipping.
func TestReplaceTableSeperatedHandleNonSwapOriginSyncedExecutesReplace(t *testing.T) {
	defer ccr.SetFeatureSeperatedHandlesForTest(true)()

	db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "sep_replace_nonswap.db"))
	require.NoError(t, err)
	require.NoError(t, db.AddSyncer("S1"))
	jobJson := `{"name":"sep_rjob_ns","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
	require.NoError(t, db.AddJob("sep_rjob_ns", jobJson, "S1"))

	p := ccr.NewJobProgress("sep_rjob_ns", ccr.DBSync, db)
	p.TableMapping = map[int64]int64{10: 110, 20: 120}
	p.TableNameMapping = map[int64]string{10: "t1", 20: "t2"}
	p.TableCommitSeqMap = map[int64]int64{10: 650, 20: 500}
	p.NextWithPersist(600, ccr.DBTablesIncrementalSync, ccr.Done, "")

	destSpec := &separatedReplaceSpecStub{exists: map[string]bool{"t1": true, "t2": true}}
	destMeta := &separatedReplaceMetaStub{tableNameById: map[int64]string{110: "t1", 120: "t2"}}
	factory := ccr.NewFactory(nil,
		&separatedReplaceMetaFactory{src: &separatedReplaceMetaStub{}, dest: destMeta},
		&separatedReplaceSpecFactory{src: &separatedReplaceSpecStub{}, dest: destSpec},
		ccr.DefaultThriftMetaFactory)

	j, err := ccr.NewJobFromJson(jobJson, db, factory)
	require.NoError(t, err)
	require.NoError(t, j.RecoverJobProgressForTest())

	seq := int64(601)
	typ := festruct.TBinlogType_REPLACE_TABLE
	data := `{"dbId":1,"origTblId":10,"origTblName":"t1","newTblName":20,"actualNewTblName":"t2","swapTable":false}`
	binlog := &festruct.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

	require.NoError(t, j.HandleBinlogForTest(binlog))

	require.Equal(t, []string{"t2->t1"}, destSpec.replaceCalls)
	jp := j.GetJobProgress()
	_, hasOld := jp.TableMapping[10]
	require.False(t, hasOld)
	require.Equal(t, "t1", jp.TableNameMapping[20])
}
