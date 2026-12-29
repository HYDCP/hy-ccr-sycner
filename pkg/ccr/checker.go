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
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

const (
	CHECK_DURATION = time.Second * 5
	CHECK_TIMEOUT  = CHECK_DURATION*2 + time.Second*2
)

func newSyncerInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("inst-%d-%d", os.Getpid(), time.Now().UnixNano())
}

type CheckerState int

const (
	checkerStateRefresh   CheckerState = 0
	checkerStateUpdate    CheckerState = 1
	checkerStateCheck     CheckerState = 2
	checkerStateRebalance CheckerState = 3

	checkerStateFinish CheckerState = 200
	checkerStateError  CheckerState = 201
)

func (cs CheckerState) String() string {
	switch cs {
	case checkerStateRefresh:
		return "checkerStateRefresh"
	case checkerStateUpdate:
		return "checkerStateUpdate"
	case checkerStateCheck:
		return "checkerStateCheck"
	case checkerStateRebalance:
		return "checkerStateRebalance"
	case checkerStateFinish:
		return "checkerStateFinish"
	case checkerStateError:
		return "checkerStateError"
	default:
		return fmt.Sprintf("Unknown checker state: %d", cs)
	}
}

type Checker struct {
	lastStamp        int64
	lastRefreshAt    time.Time
	instanceID       string
	registered       bool
	hostInfo         string
	db               storage.DB
	jobManager       *JobManager
	state            CheckerState
	firstCheck       bool
	updatedThisRound bool
	deadSyncers      []string
	checkExpiredTime int64
	err              error
	stop             chan struct{}
	stopOnce         sync.Once
}

func NewChecker(hostInfo string, db storage.DB, jm *JobManager) *Checker {
	return &Checker{
		lastStamp:  storage.InvalidCheckTimestamp,
		instanceID: newSyncerInstanceID(),
		hostInfo:   hostInfo,
		db:         db,
		jobManager: jm,
		stop:       make(chan struct{}),
	}
}

func (c *Checker) InstanceID() string {
	return c.instanceID
}

func (c *Checker) activeInstanceID() string {
	if c.registered {
		return c.instanceID
	}
	return ""
}

func (c *Checker) RegisterSyncer() error {
	var err error
	if fdb, ok := c.db.(storage.FencingDB); ok {
		err = fdb.AddSyncerWithInstance(c.hostInfo, c.instanceID)
		if err == nil {
			c.registered = true
		}
	} else {
		err = c.db.AddSyncer(c.hostInfo)
	}
	if err != nil {
		return err
	}
	c.lastRefreshAt = time.Now()
	return nil
}

func (c *Checker) evictOnLeaseExpiry() {
	if !c.lastRefreshAt.IsZero() && time.Since(c.lastRefreshAt) >= CHECK_TIMEOUT {
		log.Warnf("syncer %s (instance=%s) lease expired without heartbeat refresh for %v, evicting local jobs",
			c.hostInfo, c.activeInstanceID(), time.Since(c.lastRefreshAt))
		c.jobManager.EvictAllJobs("syncer heartbeat lease expired")
	}
}

func (s *Checker) reset() {
	s.state = checkerStateRefresh
	s.firstCheck = true
	s.updatedThisRound = false
	s.deadSyncers = nil
	s.checkExpiredTime = 0
	s.err = nil
}

func (c *Checker) next() {
	if c.err != nil {
		c.state = checkerStateError
		return
	}

	switch c.state {
	case checkerStateRefresh:
		if c.lastStamp == storage.InvalidCheckTimestamp {
			c.state = checkerStateUpdate
		} else if c.firstCheck {
			c.state = checkerStateCheck
		} else {
			c.state = checkerStateFinish
		}
		c.firstCheck = false
	case checkerStateUpdate:
		c.state = checkerStateRefresh
	case checkerStateCheck:
		if len(c.deadSyncers) != 0 {
			c.state = checkerStateRebalance
		} else {
			c.state = checkerStateFinish
		}
	case checkerStateRebalance:
		c.state = checkerStateRefresh
	default:
		c.err = xerror.Errorf(xerror.Normal, "Unknown checker state %d", c.state)
		c.state = checkerStateError
	}
}

func (c *Checker) handleRefresh() {
	var stamp int64
	var err error
	if fdb, ok := c.db.(storage.FencingDB); ok {
		stamp, err = fdb.RefreshSyncerWithInstance(c.hostInfo, c.activeInstanceID(), c.lastStamp)
	} else {
		stamp, err = c.db.RefreshSyncer(c.hostInfo, c.lastStamp)
	}
	if err != nil {
		c.err = err
		c.evictOnLeaseExpiry()
		return
	}
	c.lastStamp = stamp
	if stamp != storage.InvalidCheckTimestamp {
		c.lastRefreshAt = time.Now()
	}
}

func (c *Checker) handleUpdate() {
	c.updatedThisRound = true

	if fdb, ok := c.db.(storage.FencingDB); ok {
		stamp, jobsWithEpoch, err := fdb.GetStampAndJobsWithInstance(c.hostInfo, c.activeInstanceID())
		if err != nil {
			if errors.Is(err, storage.ErrSyncerNotFound) {
				c.lastStamp = storage.InvalidCheckTimestamp
				c.jobManager.EvictAllJobs("syncer removed from metadata db")
			} else if errors.Is(err, storage.ErrSyncerReplaced) {
				c.lastStamp = storage.InvalidCheckTimestamp
				c.jobManager.EvictAllJobs("syncer instance replaced by newer process")
			} else {
				c.evictOnLeaseExpiry()
			}
			c.err = err
			return
		}
		if err := c.jobManager.ReconcileJobs(jobsWithEpoch); err != nil {
			c.err = err
			return
		}
		c.lastStamp = stamp
		c.lastRefreshAt = time.Now()
		log.Infof("update jobs %v", jobsWithEpoch)
		return
	}

	stamp, jobs, err := c.db.GetStampAndJobs(c.hostInfo)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			c.lastStamp = storage.InvalidCheckTimestamp
			c.jobManager.EvictAllJobs("syncer removed from metadata db")
		} else {
			c.evictOnLeaseExpiry()
		}
		c.err = err
		return
	}
	expected := make(map[string]int64, len(jobs))
	for _, jobName := range jobs {
		expected[jobName] = 0
	}
	if err := c.jobManager.ReconcileJobs(expected); err != nil {
		c.err = err
		return
	}
	c.lastStamp = stamp
	c.lastRefreshAt = time.Now()
	log.Infof("update jobs %v", jobs)
}

func (c *Checker) handleCheck() {
	// Even when our syncers heartbeat row was untouched, reconcile locally running
	// jobs against metadata DB so any job moved, deleted, or epoch-bumped is evicted promptly.
	if !c.updatedThisRound {
		if fdb, ok := c.db.(storage.FencingDB); ok {
			_, jobsWithEpoch, err := fdb.GetStampAndJobsWithInstance(c.hostInfo, c.activeInstanceID())
			if err != nil {
				if errors.Is(err, storage.ErrSyncerNotFound) {
					c.lastStamp = storage.InvalidCheckTimestamp
					c.jobManager.EvictAllJobs("syncer removed from metadata db")
				} else if errors.Is(err, storage.ErrSyncerReplaced) {
					c.lastStamp = storage.InvalidCheckTimestamp
					c.jobManager.EvictAllJobs("syncer instance replaced by newer process")
				} else {
					c.evictOnLeaseExpiry()
				}
				c.err = err
				return
			}
			if err := c.jobManager.ReconcileJobs(jobsWithEpoch); err != nil {
				c.err = err
				return
			}
		}
	}

	c.checkExpiredTime = c.lastStamp - int64(CHECK_TIMEOUT.Nanoseconds())
	c.deadSyncers, c.err = c.db.GetDeadSyncers(c.checkExpiredTime)
}

func (c *Checker) handleRebalance() {
	log.Infof("rebalance dead syncers: %v", c.deadSyncers)
	if fdb, ok := c.db.(storage.FencingDB); ok {
		c.err = fdb.RebalanceLoadFromDeadSyncersBefore(c.deadSyncers, c.checkExpiredTime)
		return
	}
	c.err = c.db.RebalanceLoadFromDeadSyncers(c.deadSyncers)
}

func (c *Checker) check() error {
	c.reset()

	for {
		log.Tracef("checker state: %s", c.state)
		switch c.state {
		case checkerStateRefresh:
			c.handleRefresh()
		case checkerStateUpdate:
			c.handleUpdate()
		case checkerStateCheck:
			c.handleCheck()
		case checkerStateRebalance:
			c.handleRebalance()
		case checkerStateFinish:
			return nil
		case checkerStateError:
			return c.err
		default:
			return xerror.Errorf(xerror.Normal, "Unknown checker state %d", c.state)
		}
		c.next()
	}
}

func (c *Checker) Start() error {
	if err := c.RegisterSyncer(); err != nil {
		log.Errorf("add failed, host info: %s, err: %+v", c.hostInfo, err)
		return err
	}
	if err := c.check(); err != nil {
		log.Errorf("checker first failed, host info: %s, err: %+v", c.hostInfo, err)
		return err
	}
	return c.run()
}

func (c *Checker) Stop() {
	log.Info("checker stopping")
	c.stopOnce.Do(func() {
		close(c.stop)
	})
}

func (c *Checker) run() error {
	ticker := time.NewTicker(CHECK_DURATION)
	defer ticker.Stop()

	for {
		select {
		case <-c.stop:
			log.Info("checker stopped")
			return nil
		case <-ticker.C:
			if err := c.check(); err != nil {
				log.Errorf("checker failed, host info: %s, err: %+v", c.hostInfo, err)
			}
		}
	}
}
