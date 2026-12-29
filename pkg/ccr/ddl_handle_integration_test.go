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
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/ccr/record"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	fe "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	ttypes "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/types"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/stretchr/testify/require"
)

type ddlIntegrationSpec struct {
	base.Specer
	alterViewErr   error
	droppedRollups []string
}

func (s *ddlIntegrationSpec) AlterViewDef(srcDatabase, viewName string, alterView *record.AlterView) error {
	return s.alterViewErr
}

func (s *ddlIntegrationSpec) DropRollup(destTableName, rollupName string) error {
	s.droppedRollups = append(s.droppedRollups, destTableName+"."+rollupName)
	return nil
}

type ddlIntegrationMeta struct {
	ccr.Metaer
	tableNames          map[int64]string
	tableNameErr        error
	updatePartitionsArg int64
	updateCalled        bool
}

func (m *ddlIntegrationMeta) GetTableNameById(tableId int64) (string, error) {
	if m.tableNameErr != nil {
		return "", m.tableNameErr
	}
	return m.tableNames[tableId], nil
}

func (m *ddlIntegrationMeta) UpdatePartitions(tableId int64) error {
	m.updateCalled = true
	m.updatePartitionsArg = tableId
	if tableId == 0 {
		return errors.New("dest table id 0 not found in meta")
	}
	return nil
}

type ddlIntegrationMetaFactory struct {
	destMeta ccr.Metaer
}

func (f *ddlIntegrationMetaFactory) NewMeta(spec *base.Spec) ccr.Metaer {
	if spec.Database == "dest_db" && f.destMeta != nil {
		return f.destMeta
	}
	return ccr.NewMeta(spec)
}

type ddlIntegrationSpecFactory struct {
	destSpec base.Specer
}

func (f *ddlIntegrationSpecFactory) NewSpecer(spec *base.Spec) base.Specer {
	if spec.Database == "dest_db" && f.destSpec != nil {
		return f.destSpec
	}
	return base.NewSpecerFactory().NewSpecer(spec)
}

type ddlDroppedTableRpc struct {
	rpc.IRpcFactory
	rpc.IFeRpc
	droppedTableId int64
}

func (r *ddlDroppedTableRpc) NewFeRpc(*base.Spec) (rpc.IFeRpc, error) { return r, nil }

func (r *ddlDroppedTableRpc) GetBackends(_ *base.Spec) (*fe.TGetBackendMetaResult_, error) {
	return &fe.TGetBackendMetaResult_{
		Status:   &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		Backends: []*ttypes.TBackend{},
	}, nil
}

func (r *ddlDroppedTableRpc) GetTableMeta(_ *base.Spec, _ []int64) (*fe.TGetMetaResult_, error) {
	return &fe.TGetMetaResult_{
		Status: &tstatus.TStatus{StatusCode: tstatus.TStatusCode_OK},
		DbMeta: &fe.TGetMetaDBMeta{
			DroppedTables: []int64{r.droppedTableId},
		},
	}, nil
}

func TestDummyUnknownReplayTriggersFullSyncBothHandleModes(t *testing.T) {
	for _, seperated := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperated), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

			db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "dummy.db"))
			require.NoError(t, err)
			j, err := ccr.NewDBSyncJobForTest("dummy_job", db,
				base.Spec{Database: "src_db"}, base.Spec{Database: "dest_db"}, 100)
			require.NoError(t, err)

			p := j.GetJobProgress()
			p.StartHandle(101)
			p.Rollback()
			require.Equal(t, int64(101), p.UnknownCommitSeq)

			seq := int64(101)
			typ := fe.TBinlogType_DUMMY
			data := ""
			binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

			require.NoError(t, j.HandleBinlogForTest(binlog))

			after, err := ccr.NewJobProgressFromJson("dummy_job", db)
			require.NoError(t, err)
			require.Equal(t, ccr.DBFullSync, after.SyncState)
			require.Equal(t, ccr.BeginCreateSnapshot, after.SubSyncState)
			require.Equal(t, int64(101), after.CommitSeq)
		})
	}
}

func TestRenamePartitionHandleDroppedTableReturnsFalseNilInDBSync(t *testing.T) {
	for _, seperated := range []bool{false, true} {
		t.Run(fmt.Sprintf("feature_seperated_handles=%t", seperated), func(t *testing.T) {
			defer ccr.SetFeatureSeperatedHandlesForTest(seperated)()

			db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "rp.db"))
			require.NoError(t, err)
			require.NoError(t, db.AddSyncer("S1"))
			require.NoError(t, db.AddJob("rp_job", "{}", "S1"))
			p := ccr.NewJobProgress("rp_job", ccr.DBSync, db)
			p.NextWithPersist(700, ccr.DBIncrementalSync, ccr.Done, "")

			destMeta := &ddlIntegrationMeta{}
			rpcStub := &ddlDroppedTableRpc{droppedTableId: 99}
			factory := ccr.NewFactory(
				rpcStub,
				&ddlIntegrationMetaFactory{destMeta: destMeta},
				base.NewSpecerFactory(),
				ccr.DefaultThriftMetaFactory,
			)
			jobJson := `{"name":"rp_job","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
			j, err := ccr.NewJobFromJson(jobJson, db, factory)
			require.NoError(t, err)
			require.NoError(t, j.RecoverJobProgressForTest())

			seq := int64(701)
			typ := fe.TBinlogType_RENAME_PARTITION
			data := `{"db":1,"tb":99,"p":501,"oP":"p1","nP":"p2"}`
			binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

			committed, err := ccr.IsBinlogCommitted(j, binlog)
			require.NoError(t, err)
			require.False(t, committed)
			require.False(t, destMeta.updateCalled, "UpdatePartitions must not be called when destTableId == 0")
		})
	}
}

func TestSeperatedHandlesAlterViewAndRenameRollupReturnErrors(t *testing.T) {
	defer ccr.SetFeatureSeperatedHandlesForTest(true)()

	t.Run("AlterViewDefHandle_returns_exec_error", func(t *testing.T) {
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "av.db"))
		require.NoError(t, err)
		require.NoError(t, db.AddSyncer("S1"))
		require.NoError(t, db.AddJob("av_job", "{}", "S1"))
		p := ccr.NewJobProgress("av_job", ccr.DBSync, db)
		p.TableMapping = map[int64]int64{10: 20}
		p.NextWithPersist(200, ccr.DBIncrementalSync, ccr.Done, "")

		destSpec := &ddlIntegrationSpec{alterViewErr: errors.New("permission denied")}
		destMeta := &ddlIntegrationMeta{tableNames: map[int64]string{20: "v1"}}
		factory := ccr.NewFactory(
			nil,
			&ddlIntegrationMetaFactory{destMeta: destMeta},
			&ddlIntegrationSpecFactory{destSpec: destSpec},
			ccr.DefaultThriftMetaFactory,
		)
		jobJson := `{"name":"av_job","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
		j, err := ccr.NewJobFromJson(jobJson, db, factory)
		require.NoError(t, err)
		require.NoError(t, j.RecoverJobProgressForTest())

		seq := int64(201)
		typ := fe.TBinlogType_MODIFY_VIEW_DEF
		data := `{"dbId":1,"tableId":10,"inlineViewDef":"SELECT 1"}`
		binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

		err = j.HandleBinlogForTest(binlog)
		require.Error(t, err)
		require.Contains(t, err.Error(), "permission denied")
	})

	t.Run("RenameRollupHandle_returns_meta_error", func(t *testing.T) {
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "rr.db"))
		require.NoError(t, err)
		require.NoError(t, db.AddSyncer("S1"))
		require.NoError(t, db.AddJob("rr_job", "{}", "S1"))
		p := ccr.NewJobProgress("rr_job", ccr.DBSync, db)
		p.TableMapping = map[int64]int64{10: 20}
		p.NextWithPersist(300, ccr.DBIncrementalSync, ccr.Done, "")

		destMeta := &ddlIntegrationMeta{tableNameErr: errors.New("FE RPC timeout")}
		factory := ccr.NewFactory(
			nil,
			&ddlIntegrationMetaFactory{destMeta: destMeta},
			&ddlIntegrationSpecFactory{destSpec: &ddlIntegrationSpec{}},
			ccr.DefaultThriftMetaFactory,
		)
		jobJson := `{"name":"rr_job","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
		j, err := ccr.NewJobFromJson(jobJson, db, factory)
		require.NoError(t, err)
		require.NoError(t, j.RecoverJobProgressForTest())

		seq := int64(301)
		typ := fe.TBinlogType_RENAME_ROLLUP
		data := `{"db":1,"tb":10,"ind":500,"oR":"r_old","nR":"r_new"}`
		binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

		err = j.HandleBinlogForTest(binlog)
		require.Error(t, err)
		require.Contains(t, err.Error(), "FE RPC timeout")
	})

	t.Run("DropRollupHandle_resolves_current_dest_table_name", func(t *testing.T) {
		db, err := storage.NewSQLiteDB(filepath.Join(t.TempDir(), "dr.db"))
		require.NoError(t, err)
		require.NoError(t, db.AddSyncer("S1"))
		require.NoError(t, db.AddJob("dr_job", "{}", "S1"))
		p := ccr.NewJobProgress("dr_job", ccr.DBSync, db)
		p.TableMapping = map[int64]int64{10: 20}
		p.NextWithPersist(400, ccr.DBIncrementalSync, ccr.Done, "")

		destSpec := &ddlIntegrationSpec{}
		destMeta := &ddlIntegrationMeta{tableNames: map[int64]string{20: "t_current"}}
		factory := ccr.NewFactory(
			nil,
			&ddlIntegrationMetaFactory{destMeta: destMeta},
			&ddlIntegrationSpecFactory{destSpec: destSpec},
			ccr.DefaultThriftMetaFactory,
		)
		jobJson := `{"name":"dr_job","sync_type":0,"src":{"database":"src_db"},"dest":{"database":"dest_db"}}`
		j, err := ccr.NewJobFromJson(jobJson, db, factory)
		require.NoError(t, err)
		require.NoError(t, j.RecoverJobProgressForTest())

		seq := int64(401)
		typ := fe.TBinlogType_DROP_ROLLUP
		data := `{"dbId":1,"tableId":10,"tableName":"t_stale","indexId":5001,"indexName":"r1"}`
		binlog := &fe.TBinlog{CommitSeq: &seq, Type: &typ, Data: &data}

		require.NoError(t, j.HandleBinlogForTest(binlog))
		require.Equal(t, []string{"t_current.r1"}, destSpec.droppedRollups)
	})
}
