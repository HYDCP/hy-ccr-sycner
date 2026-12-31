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
	"time"
)

const (
	// JobLagCollectInterval is how often the job collector computes the lags.
	JobLagCollectInterval = 10 * time.Second

	jobLagsMessageMaxChars = 200
)

// JobLag is the lag of a job from one job collector round, computed against
// the completed commit seq (PrevCommitSeq) persisted in the job progress, as
// /get_lag does.
type JobLag struct {
	Lag                   int64
	NextCommitSeq         int64 // 0 when caught up (no pending binlog)
	NextBinlogTimestampMs int64 // the oldest unsynced binlog, <= 0 when unknown
	LastBinlogTimestampMs int64 // the latest source binlog, <= 0 when unknown
	CommitSeq             int64
	ComputedAt            int64  // unix ms, 0 when never computed
	Error                 string // why the latest round failed, the other fields are from the last success

	// Internal job instance identity to prevent reusing cached lag across
	// same-name recreated jobs. Not serialized in /job_lags responses.
	JobFingerprint string
	SyncId         int64
}

// JobLagFingerprint returns a stable identity fingerprint derived from a job's
// definition (Id, InstanceId, source and destination endpoints/db/table) for
// matching lag snapshots without taking any lock. Returns "" when all identity
// fields are empty (e.g. minimal unit-test fixtures).
func JobLagFingerprint(job *Job) string {
	if job == nil {
		return ""
	}
	srcTableId := job.lagSrcTableId()
	if job.Id == "" && job.InstanceId == "" &&
		job.Src.Host == "" && job.Src.Port == "" && job.Src.ThriftPort == "" &&
		job.Src.Cluster == "" && job.Src.Database == "" && job.Src.DbId == 0 &&
		job.Src.Table == "" && srcTableId == 0 &&
		job.Dest.Host == "" && job.Dest.Port == "" && job.Dest.ThriftPort == "" &&
		job.Dest.Cluster == "" && job.Dest.Database == "" && job.Dest.DbId == 0 &&
		job.Dest.Table == "" {
		return ""
	}
	return fmt.Sprintf("id=%s|inst=%s|src=%s:%s:%s/%s/%s(%d)/%s(%d)|dest=%s:%s:%s/%s/%s(%d)/%s",
		job.Id, job.InstanceId,
		job.Src.Host, job.Src.Port, job.Src.ThriftPort, job.Src.Cluster, job.Src.Database, job.Src.DbId, job.Src.Table, srcTableId,
		job.Dest.Host, job.Dest.Port, job.Dest.ThriftPort, job.Dest.Cluster, job.Dest.Database, job.Dest.DbId, job.Dest.Table)
}

// MatchesJobLagIdentity reports whether a cached JobLag entry belongs to the
// same job instance described by fingerprint and syncId. When the cached entry
// carries an identity (non-empty JobFingerprint or non-zero SyncId), the caller
// must match it exactly; an empty fingerprint or zero syncId never acts as a
// wildcard, so newly recreated same-name jobs without progress/syncId yet will
// not inherit or surface a previous instance's lag.
func MatchesJobLagIdentity(lag JobLag, fingerprint string, syncId int64) bool {
	if lag.JobFingerprint != "" && lag.JobFingerprint != fingerprint {
		return false
	}
	if lag.SyncId != 0 && lag.SyncId != syncId {
		return false
	}
	return true
}

// JobLagSnapshot is the result of one job collector round. It is published as
// a whole and must not be modified afterwards.
type JobLagSnapshot struct {
	GeneratedAt int64 // unix ms
	// BaseGen is the JobManager lag mutation generation observed before this
	// collector round started (0 when not tracked, e.g. in unit-test fixtures).
	// PublishJobLagSnapshot skips any job mutated after BaseGen so an in-flight
	// round cannot overwrite an eviction with a previous instance's lag.
	BaseGen uint64
	Jobs    map[string]JobLag
}

// JobLagEntry is one job of GET /job_lags. Time fields are unix epoch
// milliseconds. lag, next_binlog_timestamp_ms, commit_seq and computed_at are
// null until computed; next_commit_seq is omitted until computed (0 when caught
// up), and last_binlog_timestamp_ms is omitted when unknown (<= 0) or not yet
// computed.
type JobLagEntry struct {
	Name                  string `json:"name"`
	Lag                   *int64 `json:"lag"`
	NextCommitSeq         *int64 `json:"next_commit_seq,omitempty"`
	NextBinlogTimestampMs *int64 `json:"next_binlog_timestamp_ms"`
	LastBinlogTimestampMs *int64 `json:"last_binlog_timestamp_ms,omitempty"`
	CommitSeq             *int64 `json:"commit_seq"`
	ComputedAt            *int64 `json:"computed_at"`
	LagError              string `json:"lag_error,omitempty"`

	LastErrorCategory   string `json:"last_error_category,omitempty"`
	LastErrorAt         int64  `json:"last_error_at,omitempty"`
	FirstFailureAt      int64  `json:"first_failure_at,omitempty"`
	ConsecutiveFailures int64  `json:"consecutive_failures"`
	LastSuccessAt       int64  `json:"last_success_at,omitempty"`
	LastError           string `json:"last_error,omitempty"` // the first 200 characters
	Panicked            bool   `json:"panicked"`
	BinlogGapSuspected  bool   `json:"binlog_gap_suspected"`
}

// BuildJobLagEntries joins the jobs with the lag snapshot (may be nil) and the
// error summary of each job. It only reads the snapshot and the per-job
// atomic/small-lock fields.
func BuildJobLagEntries(jobs []*Job, snapshot *JobLagSnapshot) []JobLagEntry {
	entries := make([]JobLagEntry, 0, len(jobs))
	for _, job := range jobs {
		if job.IsDeleted() {
			continue
		}

		entry := JobLagEntry{Name: job.Name}
		if snapshot != nil {
			if lag, ok := snapshot.Jobs[job.Name]; ok &&
				MatchesJobLagIdentity(lag, JobLagFingerprint(job), job.LagSyncId()) {
				if lag.ComputedAt != 0 {
					entry.Lag, entry.CommitSeq, entry.ComputedAt = &lag.Lag, &lag.CommitSeq, &lag.ComputedAt
					entry.NextCommitSeq = &lag.NextCommitSeq
					if lag.NextBinlogTimestampMs > 0 {
						entry.NextBinlogTimestampMs = &lag.NextBinlogTimestampMs
					}
					if lag.LastBinlogTimestampMs > 0 {
						entry.LastBinlogTimestampMs = &lag.LastBinlogTimestampMs
					}
				}
				entry.LagError = truncateChars(lag.Error, jobLagsMessageMaxChars)
			}
		}

		stats := job.errStats.get()
		entry.LastErrorCategory = stats.LastErrorCategory
		entry.LastErrorAt = stats.LastErrorAt
		entry.FirstFailureAt = stats.FirstFailureAt
		entry.ConsecutiveFailures = stats.ConsecutiveFailures
		entry.LastSuccessAt = stats.LastSuccessAt
		entry.LastError = truncateChars(stats.LastError, jobLagsMessageMaxChars)
		entry.Panicked = stats.Panicked
		entry.BinlogGapSuspected = job.binlogGap.get().BinlogGapSuspected
		entries = append(entries, entry)
	}
	return entries
}

// LagMutationGen returns the current monotonic job add/remove generation
// (>= 1) without acquiring jm.lock, so the collector can tag each round.
func (jm *JobManager) LagMutationGen() uint64 {
	if gen := jm.lagMutationGen.Load(); gen > 0 {
		return gen
	}
	return 1
}

// PublishJobLagSnapshot replaces the lag snapshot read by JobLagSnapshot.
// If snapshot.BaseGen > 0, entries for jobs mutated by AddJob/RemoveJob after
// BaseGen are omitted so an in-flight collector round cannot resurrect evicted
// lag data for a recreated job.
func (jm *JobManager) PublishJobLagSnapshot(snapshot *JobLagSnapshot) {
	jm.lagMu.Lock()
	defer jm.lagMu.Unlock()

	if snapshot == nil {
		jm.lagSnapshot.Store(nil)
		return
	}
	if snapshot.BaseGen > 0 && len(jm.jobMutationGen) > 0 && len(snapshot.Jobs) > 0 {
		hasStale := false
		for name := range snapshot.Jobs {
			if jm.jobMutationGen[name] > snapshot.BaseGen {
				hasStale = true
				break
			}
		}
		if hasStale {
			filtered := make(map[string]JobLag, len(snapshot.Jobs))
			for name, lag := range snapshot.Jobs {
				if jm.jobMutationGen[name] > snapshot.BaseGen {
					continue
				}
				filtered[name] = lag
			}
			snapshot = &JobLagSnapshot{
				GeneratedAt: snapshot.GeneratedAt,
				BaseGen:     snapshot.BaseGen,
				Jobs:        filtered,
			}
		}
	}
	jm.lagSnapshot.Store(snapshot)
}

// JobLagSnapshot returns the latest lag snapshot, nil before the first round.
func (jm *JobManager) JobLagSnapshot() *JobLagSnapshot {
	return jm.lagSnapshot.Load()
}

// evictJobLag records a mutation generation for jobName and removes jobName
// from the published lag snapshot using copy-on-write so a recreated job with
// the same name never surfaces a previous instance's cached lag before the
// collector runs a new round.
func (jm *JobManager) evictJobLag(jobName string) {
	jm.lagMu.Lock()
	defer jm.lagMu.Unlock()

	cur := jm.lagMutationGen.Load()
	if cur == 0 {
		cur = 1
	}
	gen := cur + 1
	jm.lagMutationGen.Store(gen)
	if jm.jobMutationGen == nil {
		jm.jobMutationGen = make(map[string]uint64)
	}
	jm.jobMutationGen[jobName] = gen

	old := jm.lagSnapshot.Load()
	if old == nil {
		return
	}
	if _, ok := old.Jobs[jobName]; !ok {
		return
	}
	nextJobs := make(map[string]JobLag, len(old.Jobs)-1)
	for name, lag := range old.Jobs {
		if name == jobName {
			continue
		}
		nextJobs[name] = lag
	}
	jm.lagSnapshot.Store(&JobLagSnapshot{
		GeneratedAt: old.GeneratedAt,
		BaseGen:     old.BaseGen,
		Jobs:        nextJobs,
	})
}

// JobsView returns the jobs of this node sorted by name, without taking the
// job manager lock, which AddJob holds while it calls FE. Read only.
func (jm *JobManager) JobsView() []*Job {
	if view := jm.jobsView.Load(); view != nil {
		return *view
	}
	return nil
}

// refreshJobsViewLocked rebuilds the JobsView copy, call it with jm.lock held
// after jm.jobs changed.
func (jm *JobManager) refreshJobsViewLocked() {
	view := make([]*Job, 0, len(jm.jobs))
	for _, job := range jm.jobs {
		view = append(view, job)
	}
	sort.Slice(view, func(i, k int) bool { return view[i].Name < view[k].Name })
	jm.jobsView.Store(&view)
}

// truncateChars returns the first maxChars characters of s.
func truncateChars(s string, maxChars int) string {
	chars := 0
	for i := range s {
		if chars == maxChars {
			return s[:i]
		}
		chars++
	}
	return s
}
