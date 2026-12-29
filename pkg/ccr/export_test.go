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

// Test-only hooks for the external ccr_test package, which can import pkg/ccr/handle
// (pkg/ccr itself cannot, handle imports ccr).

import (
	"context"
	"encoding/json"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	festruct "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/frontendservice"
	"github.com/selectdb/ccr_syncer/pkg/storage"
)

// NewTableSyncJobForTest stores a running table sync job in db, with its progress in the
// incremental sync and every binlog up to prevCommitSeq consumed.
func NewTableSyncJobForTest(name string, db storage.DB, src, dest base.Spec, prevCommitSeq int64) (*Job, error) {
	return newSyncJobForTest(name, TableSync, db, src, dest, prevCommitSeq)
}

// NewTableSyncJobWithFactoryForTest creates a running table sync job backed by db and factory,
// ready to run fullSync/incrementalSync through the real Job state machine.
func NewTableSyncJobWithFactoryForTest(name string, db storage.DB, factory *Factory, src, dest base.Spec, prevCommitSeq int64) (*Job, error) {
	if _, err := newSyncJobForTest(name, TableSync, db, src, dest, prevCommitSeq); err != nil {
		return nil, err
	}
	return ReloadJobForTest(name, db, factory)
}

// ReloadJobForTest recreates a Job from db the way JobManager.Recover + Job.Run does on restart.
func ReloadJobForTest(name string, db storage.DB, factory *Factory) (*Job, error) {
	jobInfo, err := db.GetJobInfo(name)
	if err != nil {
		return nil, err
	}
	job, err := NewJobFromJson(jobInfo, db, factory)
	if err != nil {
		return nil, err
	}
	job.ctx, job.cancel = context.WithCancel(context.Background())
	if err := job.recoverJobProgress(); err != nil {
		return nil, err
	}
	return job, nil
}

// NewDBSyncJobForTest is NewTableSyncJobForTest for a db sync job.
func NewDBSyncJobForTest(name string, db storage.DB, src, dest base.Spec, prevCommitSeq int64) (*Job, error) {
	return newSyncJobForTest(name, DBSync, db, src, dest, prevCommitSeq)
}

func newSyncJobForTest(name string, syncType SyncType, db storage.DB, src, dest base.Spec, prevCommitSeq int64) (*Job, error) {
	incrementalSync := TableIncrementalSync
	if syncType == DBSync {
		incrementalSync = DBIncrementalSync
	}
	job := &Job{
		Name:     name,
		SyncType: syncType,
		Src:      src,
		Dest:     dest,
		State:    JobRunning,
		db:       db,
	}
	data, err := json.Marshal(job)
	if err != nil {
		return nil, err
	}
	if err := db.AddJob(name, string(data), "127.0.0.1:9190"); err != nil {
		return nil, err
	}
	job.progress = NewJobProgress(name, syncType, db)
	job.progress.isDeleted = &job.isDeleted
	job.progress.NextWithPersist(prevCommitSeq, incrementalSync, Done, "")
	return job, nil
}

// HandleBinlogForTest dispatches a binlog the way the incremental sync does.
func (j *Job) HandleBinlogForTest(binlog *festruct.TBinlog) error {
	return j.handleBinlogInternal(binlog)
}

// SyncOnceForTest executes one tick of the job sync state machine.
func (j *Job) SyncOnceForTest() error {
	return j.sync()
}

// SetFeatureSeperatedHandlesForTest sets the -feature_seperated_handles flag and returns a
// function restoring the previous value.
func SetFeatureSeperatedHandlesForTest(enable bool) func() {
	prev := featureSeperatedHandles
	featureSeperatedHandles = enable
	return func() { featureSeperatedHandles = prev }
}

// SetFeaturePipelineCommitForTest sets the -feature_pipeline_commit flag and returns a
// function restoring the previous value.
func SetFeaturePipelineCommitForTest(enable bool) func() {
	prev := featurePipelineCommit
	featurePipelineCommit = enable
	return func() { featurePipelineCommit = prev }
}

// RecoverJobProgressForTest exposes recoverJobProgress for external-package tests (e.g. ccr_test).
func (j *Job) RecoverJobProgressForTest() error {
	return j.recoverJobProgress()
}

// RunSyncRoundForTest exposes runSyncRound for external-package tests (e.g. ccr_test).
func (j *Job) RunSyncRoundForTest() error {
	return j.runSyncRound()
}

// SyncOnceForTest exposes sync for external-package tests (e.g. ccr_test).
func (j *Job) SyncOnceForTest() error {
	return j.sync()
}
