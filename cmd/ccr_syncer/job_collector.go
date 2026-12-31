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

	// mutationGen optionally returns the JobManager mutation generation observed
	// before each round starts so in-flight rounds never overwrite newer evictions.
	mutationGen func() uint64

	// publishLags receives the lag snapshot of every complete round, may be nil.
	publishLags func(*ccr.JobLagSnapshot)
	lastLags    *ccr.JobLagSnapshot
}

func NewJobCollector(db storage.DB, hostInfo string, factory *ccr.Factory, publishLags func(*ccr.JobLagSnapshot)) *JobCollector {
	log.Infof("JobCollector initialized with hostInfo: %s", hostInfo)
	return &JobCollector{
		db:             db,
		hostInfo:       hostInfo,
		factory:        factory,
		stop:           make(chan struct{}),
		maxConcurrency: defaultJobCollectorConcurrency,
		publishLags:    publishLags,
	}
}

func (c *JobCollector) Collect() {
	ticker := time.NewTicker(ccr.JobLagCollectInterval)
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

func (c *JobCollector) SetMutationGen(fn func() uint64) {
	c.mutationGen = fn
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
	jobName        string
	jobFingerprint string
	syncId         int64
	running        bool
	commitSeq      int64
	sample         jobLagSample
	computedAt     int64
	err            error
}

func (c *JobCollector) updateMetrics() error {
	if c.isStopped() {
		return nil
	}

	var baseGen uint64
	if c.mutationGen != nil {
		baseGen = c.mutationGen()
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

	// Do not publish a partial snapshot if stopped mid-round.
	if c.isStopped() {
		return nil
	}

	// Build the whole snapshot of this round, then publish it at once. A job
	// whose lag fails this round keeps its last computed lag only if it still
	// matches the same job instance identity, with the error attached.
	lags := make(map[string]ccr.JobLag, len(jobs))
	keepLastLag := func(res collectedJobResult) {
		var lag ccr.JobLag
		if c.lastLags != nil {
			if prev, ok := c.lastLags.Jobs[res.jobName]; ok &&
				ccr.MatchesJobLagIdentity(prev, res.jobFingerprint, res.syncId) {
				lag = prev
			}
		}
		if res.jobFingerprint != "" {
			lag.JobFingerprint = res.jobFingerprint
		}
		if res.syncId != 0 {
			lag.SyncId = res.syncId
		}
		lag.Error = res.err.Error()
		lags[res.jobName] = lag
	}

	runningJobNum := 0
	for _, res := range results {
		if res.jobName == "" {
			continue
		}
		if res.running {
			runningJobNum++
		}
		if res.err != nil {
			keepLastLag(res)
			continue
		}

		lags[res.jobName] = ccr.JobLag{
			Lag:                   res.sample.lag,
			NextCommitSeq:         res.sample.nextCommitSeq,
			NextBinlogTimestampMs: res.sample.nextTimestampMs,
			LastBinlogTimestampMs: res.sample.lastTimestampMs,
			CommitSeq:             res.commitSeq,
			ComputedAt:            res.computedAt,
			JobFingerprint:        res.jobFingerprint,
			SyncId:                res.syncId,
		}
	}
	xmetrics.UpdateJobNum(runningJobNum)

	// Clean up Prometheus series for jobs that were deleted or migrated off this syncer.
	if c.lastLags != nil {
		for prevJobName := range c.lastLags.Jobs {
			if _, stillPresent := lags[prevJobName]; !stillPresent {
				xmetrics.DeleteJobMetrics(prevJobName)
			}
		}
	}

	c.lastLags = &ccr.JobLagSnapshot{
		GeneratedAt: time.Now().UnixMilli(),
		BaseGen:     baseGen,
		Jobs:        lags,
	}
	if c.publishLags != nil {
		c.publishLags(c.lastLags)
	}
	return nil
}

func (c *JobCollector) collectOneJob(jobName string) collectedJobResult {
	res := collectedJobResult{jobName: jobName}

	jobInfo, err := loadJobInfo(jobName, c.db)
	if err != nil {
		log.Warnf("load job %s info failed: %+v", jobName, err)
		res.err = err
		return res
	}
	res.jobFingerprint = ccr.JobLagFingerprint(jobInfo)

	jobProgress, err := loadJobProgress(jobName, c.db)
	if err != nil {
		log.Warnf("load job %s progress failed: %+v", jobName, err)
		res.err = err
		return res
	}
	res.syncId = jobProgress.SyncId

	if jobInfo.State == ccr.JobRunning {
		res.running = true
	}

	// Sync state comes from persisted progress and does not depend on the lag RPC.
	xmetrics.UpdateJobSyncState(jobName, int(jobProgress.SyncState), jobProgress.SubSyncState.State)

	srcSpec := &jobInfo.Src
	commitSeq := jobProgress.SyncedCommitSeq()
	sample, err := c.getJobLag(srcSpec, commitSeq)
	if err != nil {
		log.Warnf("get job %s lag failed: %+v", jobName, err)
		res.err = err
		return res
	}

	xmetrics.UpdateJobLag(jobName, sample.lag, sample.interval)
	res.commitSeq = commitSeq
	res.sample = sample
	res.computedAt = time.Now().UnixMilli()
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

type jobLagSample struct {
	lag             int64
	interval        float64
	nextCommitSeq   int64
	nextTimestampMs int64
	lastTimestampMs int64
}

// getJobLag returns the lag, the seconds between the next and the last binlog,
// the next commit seq, and the next/last binlog timestamps in ms (<= 0 when unknown).
func (c *JobCollector) getJobLag(spec *base.Spec, commitSeq int64) (jobLagSample, error) {
	feRpc, err := c.factory.NewFeRpc(spec)
	if err != nil {
		return jobLagSample{}, xerror.Wrapf(err, xerror.Normal, "new fe rpc failed")
	}

	resp, err := feRpc.GetBinlogLag(spec, commitSeq)
	if err != nil {
		return jobLagSample{}, xerror.Wrapf(err, xerror.Normal, "rpc get bin log failed")
	}

	if resp == nil {
		return jobLagSample{}, xerror.Errorf(xerror.Normal, "get binlog lag failed, status: empty response")
	}

	status := resp.GetStatus()
	if status == nil || status.GetStatusCode() != tstatus.TStatusCode_OK {
		statusMsg := "empty status"
		if status != nil {
			statusMsg = utils.FirstOr(status.GetErrorMsgs(), status.GetStatusCode().String())
		}
		return jobLagSample{}, xerror.Errorf(xerror.Normal, "get binlog lag failed, status: %s", statusMsg)
	}

	lag := resp.GetLag()
	nextCommitSeq := resp.GetNextCommitSeq()
	nextTimestampMs := resp.GetNextBinlogTimestamp()
	lastTimestampMs := resp.GetLastBinlogTimestamp()
	var intervals float64
	if lag > 0 && nextTimestampMs > 0 && lastTimestampMs > nextTimestampMs {
		intervals = float64(lastTimestampMs-nextTimestampMs) / 1000.0
	}
	return jobLagSample{
		lag:             lag,
		interval:        intervals,
		nextCommitSeq:   nextCommitSeq,
		nextTimestampMs: nextTimestampMs,
		lastTimestampMs: lastTimestampMs,
	}, nil
}
