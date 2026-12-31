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
package main

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	tstatus "github.com/selectdb/ccr_syncer/pkg/rpc/kitex_gen/status"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	utils "github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	"github.com/selectdb/ccr_syncer/pkg/xmetrics"
	log "github.com/sirupsen/logrus"
)

const defaultJobCollectorConcurrency = 8

type JobCollector struct {
	db             storage.DB
	hostInfo       string
	factory        *ccr.Factory
	stop           chan struct{}
	stopOnce       sync.Once
	maxConcurrency int
	lastJobs       map[string]struct{}
}

func NewJobCollector(db storage.DB, hostInfo string, factory *ccr.Factory) *JobCollector {
	log.Infof("JobCollector initialized with hostInfo: %s", hostInfo)
	return &JobCollector{
		db:             db,
		hostInfo:       hostInfo,
		factory:        factory,
		stop:           make(chan struct{}),
		maxConcurrency: defaultJobCollectorConcurrency,
	}
}

func (c *JobCollector) Collect() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			if err := c.updateMetrics(); err != nil {
				log.Warnf("update metrics failed: %+v", err)
			}
		}
	}
}

func (c *JobCollector) Stop() {
	c.stopOnce.Do(func() {
		close(c.stop)
	})
}

func (c *JobCollector) isStopped() bool {
	if c.stop == nil {
		return false
	}
	select {
	case <-c.stop:
		return true
	default:
		return false
	}
}

type collectedJobResult struct {
	jobName string
	running bool
}

func (c *JobCollector) updateMetrics() error {
	if c.isStopped() {
		return nil
	}

	_, jobs, err := c.db.GetStampAndJobs(c.hostInfo)
	if err != nil {
		return xerror.Wrapf(err, xerror.Normal, "get jobs by belong_to %s failed", c.hostInfo)
	}

	log.Debugf("JobCollector fetched %d jobs for hostInfo: %s", len(jobs), c.hostInfo)

	results := make([]collectedJobResult, len(jobs))
	if len(jobs) > 0 {
		workers := c.maxConcurrency
		if workers <= 0 {
			workers = defaultJobCollectorConcurrency
		}
		if workers > len(jobs) {
			workers = len(jobs)
		}

		jobIndices := make(chan int, len(jobs))
		for i := range jobs {
			jobIndices <- i
		}
		close(jobIndices)

		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				for {
					if c.isStopped() {
						return
					}
					select {
					case <-c.stop:
						return
					case idx, ok := <-jobIndices:
						if !ok {
							return
						}
						results[idx] = c.collectOneJob(jobs[idx])
					}
				}
			}()
		}
		wg.Wait()
	}

	if c.isStopped() {
		return nil
	}

	runningJobNum := 0
	currentJobs := make(map[string]struct{}, len(jobs))
	for _, res := range results {
		if res.jobName == "" {
			continue
		}
		currentJobs[res.jobName] = struct{}{}
		if res.running {
			runningJobNum++
		}
	}
	xmetrics.UpdateJobNum(runningJobNum)

	// Clean up Prometheus series for jobs that were deleted or migrated off this syncer.
	for prevJobName := range c.lastJobs {
		if _, stillPresent := currentJobs[prevJobName]; !stillPresent {
			xmetrics.DeleteJobMetrics(prevJobName)
		}
	}
	c.lastJobs = currentJobs

	return nil
}

func (c *JobCollector) collectOneJob(jobName string) collectedJobResult {
	res := collectedJobResult{jobName: jobName}

	jobInfo, err := loadJobInfo(jobName, c.db)
	if err != nil {
		log.Warnf("load job %s info failed: %+v", jobName, err)
		return res
	}

	jobProgress, err := loadJobProgress(jobName, c.db)
	if err != nil {
		log.Warnf("load job %s progress failed: %+v", jobName, err)
		return res
	}

	if jobInfo.State == ccr.JobRunning {
		res.running = true
	}

	// Sync state comes from persisted progress and does not depend on the lag RPC.
	xmetrics.UpdateJobSyncState(jobName, int(jobProgress.SyncState), jobProgress.SubSyncState.State)

	srcSpec := &jobInfo.Src
	commitSeq := jobProgress.SyncedCommitSeq()
	lag, interval, err := c.getJobLag(srcSpec, commitSeq)
	if err != nil {
		log.Warnf("get job %s lag failed: %+v", jobName, err)
		return res
	}

	xmetrics.UpdateJobLag(jobName, lag, interval)
	return res
}

func loadJobProgress(jobName string, db storage.DB) (*ccr.JobProgress, error) {
	progressData, err := db.GetProgress(jobName)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.Normal, "get job progress data failed")
	}

	var jobProgress ccr.JobProgress
	err = json.Unmarshal([]byte(progressData), &jobProgress)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.Normal, "unmarshal get job progress failed")
	}

	return &jobProgress, nil
}

func loadJobInfo(jobName string, db storage.DB) (*ccr.Job, error) {
	jobInfo, err := db.GetJobInfo(jobName)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.Normal, "get job info failed")
	}

	var job ccr.Job
	err = json.Unmarshal([]byte(jobInfo), &job)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.Normal, "unmarshal get job info failed")
	}

	return &job, nil
}

func (c *JobCollector) getJobLag(spec *base.Spec, commitSeq int64) (int64, float64, error) {
	feRpc, err := c.factory.NewFeRpc(spec)
	if err != nil {
		return 0, 0, xerror.Wrapf(err, xerror.Normal, "new fe rpc failed")
	}

	resp, err := feRpc.GetBinlogLag(spec, commitSeq)
	if err != nil {
		return 0, 0, xerror.Wrapf(err, xerror.Normal, "rpc get bin log failed")
	}

	if resp == nil {
		return 0, 0, xerror.Errorf(xerror.Normal, "get binlog lag failed, status: empty response")
	}

	status := resp.GetStatus()
	if status == nil || status.GetStatusCode() != tstatus.TStatusCode_OK {
		statusMsg := "empty status"
		if status != nil {
			statusMsg = utils.FirstOr(status.GetErrorMsgs(), status.GetStatusCode().String())
		}
		return 0, 0, xerror.Errorf(xerror.Normal, "get binlog lag failed, status: %s", statusMsg)
	}

	lag := resp.GetLag()
	nextTimestampMs := resp.GetNextBinlogTimestamp()
	lastTimestampMs := resp.GetLastBinlogTimestamp()
	var intervals float64
	if lag > 0 && nextTimestampMs > 0 && lastTimestampMs > nextTimestampMs {
		intervals = float64(lastTimestampMs-nextTimestampMs) / 1000.0
	}
	return lag, intervals, nil
}
