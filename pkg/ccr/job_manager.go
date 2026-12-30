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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

var errJobExist = xerror.NewWithoutStack(xerror.Normal, "job exist")
var errJobDeleting = xerror.NewWithoutStack(xerror.Normal, "job is being deleted, please wait and retry")
var errJobName = xerror.NewWithoutStack(xerror.Normal, "job name does not match the regex of doris")

// job manager is thread safety
type JobManager struct {
	db          storage.DB
	jobs        map[string]*Job
	pendingAdds map[string]struct{}
	lock        sync.RWMutex
	factory     *Factory
	hostInfo    string
	stop        chan struct{}
	stopOnce    sync.Once
	stopped     atomic.Bool
	wg          sync.WaitGroup

	// Lock-free copies for the monitoring endpoints, see job_lags.go.
	jobsView    atomic.Pointer[[]*Job]
	lagSnapshot atomic.Pointer[JobLagSnapshot]
}

func NewJobManager(db storage.DB, factory *Factory, hostInfo string) *JobManager {
	return &JobManager{
		db:          db,
		jobs:        make(map[string]*Job),
		pendingAdds: make(map[string]struct{}),
		factory:     factory,
		hostInfo:    hostInfo,
		stop:        make(chan struct{}),
	}
}

func (jm *JobManager) GetFactory() *Factory {
	return jm.factory
}

// add job to job manager && run job
func (jm *JobManager) AddJob(job *Job) error {
	log.Infof("add job: %s", job.Name)

	// Step 0: check job name
	if !CheckLabelRegex(job.Name) {
		return xerror.XWrapf(errJobName, "job: %s", job.Name)
	}

	// Step 1: check job exist and reserve name before running remote FE checks
	jm.lock.Lock()
	if jm.stopped.Load() {
		jm.lock.Unlock()
		return xerror.New(xerror.Normal, "job manager is stopped")
	}
	if existingJob, ok := jm.jobs[job.Name]; ok {
		jm.lock.Unlock()
		// Distinguish between "job is running" and "job is being deleted"
		if existingJob.IsDeleted() {
			return xerror.XWrapf(errJobDeleting, "job: %s", job.Name)
		}
		return xerror.XWrapf(errJobExist, "job: %s", job.Name)
	}
	if jm.pendingAdds == nil {
		jm.pendingAdds = make(map[string]struct{})
	}
	if _, pending := jm.pendingAdds[job.Name]; pending {
		jm.lock.Unlock()
		return xerror.XWrapf(errJobExist, "job: %s", job.Name)
	}
	jm.pendingAdds[job.Name] = struct{}{}
	jm.lock.Unlock()

	registered := false
	defer func() {
		if !registered {
			jm.lock.Lock()
			delete(jm.pendingAdds, job.Name)
			jm.lock.Unlock()
		}
	}()

	// Step 2: check job first run outside jm.lock (mostly remote dest/src FE I/O)
	if err := job.FirstRun(); err != nil {
		return err
	}

	// Step 3: serialize and persist job info to db under jm.lock
	data, err := json.Marshal(job)
	if err != nil {
		return xerror.Wrap(err, xerror.Normal, "marshal job error")
	}

	jm.lock.Lock()
	defer jm.lock.Unlock()

	if jm.stopped.Load() {
		return xerror.New(xerror.Normal, "job manager is stopped")
	}
	if existingJob, ok := jm.jobs[job.Name]; ok {
		if existingJob.IsDeleted() {
			return xerror.XWrapf(errJobDeleting, "job: %s", job.Name)
		}
		return xerror.XWrapf(errJobExist, "job: %s", job.Name)
	}
	if err := jm.db.AddJob(job.Name, string(data), jm.hostInfo); err != nil {
		return err
	}

	// Step 4: run job
	jm.jobs[job.Name] = job
	delete(jm.pendingAdds, job.Name)
	registered = true
	jm.refreshJobsViewLocked()
	jm.runJob(job)

	return nil
}

func (jm *JobManager) Recover(jobNames []string) error {
	_, err := jm.recoverJobs(jobNames)
	return err
}

// recoverJobs isolates per-job recovery errors so a single corrupt job record
// cannot prevent healthy jobs from recovering. hasLoadErr is true when reading
// job metadata from the meta DB failed (excluding missing rows).
func (jm *JobManager) recoverJobs(jobNames []string) (bool, error) {
	log.Info("job manager recover")

	jm.lock.Lock()
	defer jm.lock.Unlock()

	if jm.stopped.Load() {
		return true, xerror.New(xerror.Normal, "job manager is stopped")
	}

	jobs := make([]*Job, 0, len(jobNames))
	errs := make([]error, 0)
	hasLoadErr := false

	for _, jobName := range jobNames {
		if existing, ok := jm.jobs[jobName]; ok {
			// Skip jobs that are actively running, being deleted, or not yet exited.
			// Allow reloading jobs whose goroutine already exited abnormally.
			if existing.IsDeleted() || existing.running.Load() || !existing.exited.Load() {
				continue
			}
			log.Warnf("recover previously exited job: %s", jobName)
		}

		log.Infof("recover job: %s", jobName)

		jobInfo, err := jm.db.GetJobInfo(jobName)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				hasLoadErr = true
			}
			wrapped := xerror.Wrapf(err, xerror.DB, "recover job get info failed, job_name=%q", jobName)
			log.Errorf("%+v", wrapped)
			errs = append(errs, wrapped)
			continue
		}

		job, err := NewJobFromJson(jobInfo, jm.db, jm.factory)
		if err != nil {
			wrapped := xerror.Wrapf(err, xerror.Normal, "recover job failed, job_name=%q", jobName)
			log.Errorf("%+v", wrapped)
			errs = append(errs, wrapped)
			continue
		}

		jobs = append(jobs, job)
	}

	for _, job := range jobs {
		jm.jobs[job.Name] = job
		jm.runJob(job)
	}
	if len(jobs) > 0 {
		jm.refreshJobsViewLocked()
	}

	switch len(errs) {
	case 0:
		return hasLoadErr, nil
	case 1:
		return hasLoadErr, errs[0]
	default:
		return hasLoadErr, errors.Join(errs...)
	}
}

// remove job
func (jm *JobManager) RemoveJob(name string) error {
	log.Infof("remove job: %s", name)

	jm.lock.Lock()
	defer jm.lock.Unlock()

	job := jm.jobs[name]
	// check job exist
	if job == nil {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", name)
	}

	// Idempotent handling when a previous RemoveJob already deleted the DB record
	// and the goroutine is still exiting (or has already exited).
	if job.IsDeleted() && !job.dbRemoveFailed.Load() {
		job.Delete()
		if !job.running.Load() {
			delete(jm.jobs, name)
			jm.refreshJobsViewLocked()
		}
		return nil
	}

	// Mark DB removal pending before stopping the job so an early goroutine exit
	// will not remove the job from jm.jobs if DB deletion fails.
	job.dbRemoveFailed.Store(true)

	// Step 1: Mark job as deleted and interrupt running operations
	job.Delete()

	// Step 2: Remove from database (only once, maybeDeleted no longer does this)
	if err := jm.db.RemoveJob(name); err != nil {
		log.Errorf("remove job [%s] in db failed: %+v, job is stopped and kept for retry", name, err)
		return xerror.Wrapf(err, xerror.DB, "remove job [%s] in db failed, job is stopped and kept in deleting state, please retry delete", name)
	}

	job.dbRemoveFailed.Store(false)

	// Step 3: Remove from map immediately if no goroutine is running; otherwise
	// let runJob's defer clean up after the goroutine exits.
	if !job.running.Load() {
		delete(jm.jobs, name)
		jm.refreshJobsViewLocked()
		log.Infof("job [%s] removed from map immediately", name)
		return nil
	}

	log.Infof("job [%s] has been marked for deletion, will be removed from map after goroutine exits", name)
	return nil
}

// go run all jobs and wait for stop chan
func (jm *JobManager) Start() error {
	jm.lock.RLock()
	for _, job := range jm.jobs {
		if job.IsDeleted() || job.running.Load() || job.exited.Load() {
			continue
		}
		jm.runJob(job)
	}
	jm.lock.RUnlock()

	<-jm.stop
	return nil
}

// stop job manager
// first stop all jobs, then stop job manager
func (jm *JobManager) Stop() error {
	jm.lock.Lock()
	jm.stopped.Store(true)
	jobs := make([]*Job, 0, len(jm.jobs))
	for _, job := range jm.jobs {
		jobs = append(jobs, job)
	}
	jm.lock.Unlock()

	// stop all jobs outside jm.lock
	for _, job := range jobs {
		job.Stop()
	}

	// stop job manager (idempotent)
	jm.stopOnce.Do(func() {
		if jm.stop != nil {
			close(jm.stop)
		}
	})
	jm.wg.Wait()
	return nil
}

// run job loop in job manager
func (jm *JobManager) runJob(job *Job) {
	if !job.running.CompareAndSwap(false, true) {
		log.Warnf("job [%s] is already running, skip duplicate run", job.Name)
		return
	}
	job.exited.Store(false)
	jm.wg.Add(1)

	go func() {
		defer func() {
			// 1. Recover from panic to ensure cleanup always runs
			if r := recover(); r != nil {
				log.Errorf("job %s panic: %v", job.Name, r)
				job.errStats.recordFailure(fmt.Errorf("panic: %v", r), true, time.Now())
			}

			// 2. Update running/exited flags under jm.lock and remove from map if
			// deletion completed in DB.
			jm.lock.Lock()
			job.running.Store(false)
			job.exited.Store(true)
			if current, ok := jm.jobs[job.Name]; ok && current == job {
				if job.IsDeleted() && !job.dbRemoveFailed.Load() {
					delete(jm.jobs, job.Name)
					jm.refreshJobsViewLocked()
					log.Infof("job [%s] goroutine exited, removed from map", job.Name)
				}
			}
			jm.lock.Unlock()

			// 3. Always call wg.Done()
			jm.wg.Done()
		}()

		err := job.Run()
		if err != nil {
			log.Errorf("job run failed, job name: %s, error: %+v", job.Name, err)
			// The job routine exits and never syncs again, like after a panic.
			job.errStats.recordFailure(err, true, time.Now())
		}
	}()
}

func (jm *JobManager) dealJob(jobName string, dealFunc func(job *Job) error) error {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	if job, ok := jm.jobs[jobName]; ok {
		return dealFunc(job)
	} else {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

func (jm *JobManager) Pause(jobName string) error {
	return jm.dealJob(jobName, func(job *Job) error {
		return job.Pause()
	})
}

func (jm *JobManager) Resume(jobName string) error {
	return jm.dealJob(jobName, func(job *Job) error {
		return job.Resume()
	})
}

func (jm *JobManager) GetJobStatus(jobName string) (*JobStatus, error) {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	if job, ok := jm.jobs[jobName]; ok {
		return job.Status(), nil
	} else {
		return nil, xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

func (jm *JobManager) Desync(jobName string) error {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	if job, ok := jm.jobs[jobName]; ok {
		return job.Desync()
	} else {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

func (jm *JobManager) Sync(jobName string) error {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	if job, ok := jm.jobs[jobName]; ok {
		return job.Sync()
	} else {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

func (jm *JobManager) ListJobs() []*JobStatus {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	jobs := make([]*JobStatus, 0)
	for _, job := range jm.jobs {
		jobs = append(jobs, job.Status())
	}
	return jobs
}

func (jm *JobManager) UpdateHostMapping(jobName string, srcHostMapping, destHostMapping map[string]string) error {
	jm.lock.Lock()
	defer jm.lock.Unlock()

	if job, ok := jm.jobs[jobName]; ok {
		return job.UpdateHostMapping(srcHostMapping, destHostMapping)
	} else {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

func (jm *JobManager) SkipBinlog(jobName string, params SkipBinlogParams) error {
	jm.lock.Lock()
	defer jm.lock.Unlock()

	if job, ok := jm.jobs[jobName]; ok {
		return job.SkipBinlog(params)
	} else {
		return xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}
}

// InvalidateBackendsCache invalidates backends cache. If jobName is empty, invalidates all jobs.
func (jm *JobManager) InvalidateBackendsCache(jobName string) (int, error) {
	jm.lock.RLock()
	defer jm.lock.RUnlock()

	if jobName != "" {
		if job, ok := jm.jobs[jobName]; ok {
			job.InvalidateBackendsCache()
			return 1, nil
		}
		return 0, xerror.Errorf(xerror.Normal, "job not exist: %s", jobName)
	}

	for _, job := range jm.jobs {
		job.InvalidateBackendsCache()
	}
	return len(jm.jobs), nil
}
