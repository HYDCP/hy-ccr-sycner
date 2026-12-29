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
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"

	sqlite3 "github.com/mattn/go-sqlite3"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

type SQLiteDB struct {
	db *sql.DB
}

var _ FencingDB = (*SQLiteDB)(nil)

func isSQLiteDuplicateColumnErr(err error) bool {
	if err == nil {
		return false
	}
	var sqliteErr sqlite3.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code == sqlite3.ErrError {
		return strings.Contains(strings.ToLower(sqliteErr.Error()), "duplicate column name")
	}
	return false
}

func (s *SQLiteDB) migrateSchema() error {
	migrations := []string{
		"ALTER TABLE jobs ADD COLUMN owner_epoch INTEGER NOT NULL DEFAULT 1",
		"ALTER TABLE syncers ADD COLUMN instance_id TEXT NOT NULL DEFAULT ''",
	}
	for _, ddl := range migrations {
		if _, err := s.db.Exec(ddl); err != nil && !isSQLiteDuplicateColumnErr(err) {
			return xerror.Wrapf(err, xerror.DB, "sqlite: migrate schema failed, ddl: %s", ddl)
		}
	}
	return nil
}

func NewSQLiteDB(dbPath string) (DB, error) {
	dsn := dbPath
	if dsn != ":memory:" && !strings.Contains(dsn, "_busy_timeout") {
		if strings.Contains(dsn, "?") {
			dsn += "&_busy_timeout=5000"
		} else {
			dsn += "?_busy_timeout=5000"
		}
	}

	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "sqlite: open sqlite3 path %s failed", dbPath)
	}

	SetDBOptions(db)

	// create table info && progress, if not exists
	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS jobs (job_name TEXT PRIMARY KEY, job_info TEXT, belong_to TEXT, owner_epoch INTEGER NOT NULL DEFAULT 1)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: create table jobs failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS progresses (job_name TEXT PRIMARY KEY, progress TEXT)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: create table progresses failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS syncers (host_info TEXT PRIMARY KEY, timestamp INTEGER, instance_id TEXT NOT NULL DEFAULT '')"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: create table syncers failed")
	}

	s := &SQLiteDB{db: db}
	if err = s.migrateSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return s, nil
}

func (s *SQLiteDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info with initial owner_epoch = 1
	if _, err := s.db.Exec("INSERT INTO jobs (job_name, job_info, belong_to, owner_epoch) VALUES (?, ?, ?, 1)", jobName, jobInfo, hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *SQLiteDB) GetJobOwnership(jobName string) (JobOwnership, error) {
	var own JobOwnership
	err := s.db.QueryRow("SELECT belong_to, owner_epoch FROM jobs WHERE job_name = ?", jobName).Scan(&own.BelongTo, &own.OwnerEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return JobOwnership{}, ErrJobNotExists
	}
	if err != nil {
		return JobOwnership{}, xerror.Wrapf(err, xerror.DB, "sqlite: get job ownership failed, name: %s", jobName)
	}
	return own, nil
}

// Update Job
func (s *SQLiteDB) UpdateJob(jobName string, jobInfo string) error {
	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec("UPDATE jobs SET job_info = ? WHERE job_name = ?", jobInfo, jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *SQLiteDB) UpdateJobWithOwner(jobName string, jobInfo string, belongTo string, ownerEpoch int64) error {
	result, err := s.db.Exec(
		"UPDATE jobs SET job_info = ? WHERE job_name = ? AND belong_to = ? AND owner_epoch = ?",
		jobInfo, jobName, belongTo, ownerEpoch,
	)
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update job with owner failed, name: %s", jobName)
	}
	rowNum, err := result.RowsAffected()
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update job with owner rows affected failed, name: %s", jobName)
	}
	if rowNum == 0 {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "sqlite: update job %s fenced (owner=%s, epoch=%d)", jobName, belongTo, ownerEpoch)
	}
	return nil
}

func (s *SQLiteDB) RemoveJob(jobName string) error {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: remove job begin transaction failed, name: %s", jobName)
	}

	defer func() {
		if err != nil {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	if _, err = txn.Exec("DELETE FROM jobs WHERE job_name = ?", jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: remove job failed, name: %s", jobName)
	}

	if _, err = txn.Exec("DELETE FROM progresses WHERE job_name = ?", jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: remove progresses failed, name: %s", jobName)
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrap(err, xerror.DB, "sqlite: remove job txn commit failed.")
	}

	return nil
}

func (s *SQLiteDB) IsJobExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "sqlite: query job name %s failed", jobName)
	} else {
		return count > 0, nil
	}
}

func (s *SQLiteDB) GetJobInfo(jobName string) (string, error) {
	var jobInfo string
	if err := s.db.QueryRow("SELECT job_info FROM jobs WHERE job_name = ?", jobName).Scan(&jobInfo); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "sqlite: get job failed, name: %s", jobName)
	}
	return jobInfo, nil
}

func (s *SQLiteDB) GetJobBelong(jobName string) (string, error) {
	var belong string
	if err := s.db.QueryRow("SELECT belong_to FROM jobs WHERE job_name = ?", jobName).Scan(&belong); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "sqlite: get job belong failed, name: %s", jobName)
	}
	return belong, nil
}

func (s *SQLiteDB) UpdateProgress(jobName string, progress string) error {
	if result, err := s.db.Exec("INSERT INTO progresses (job_name, progress) VALUES (?, ?) ON CONFLICT (job_name) DO UPDATE SET progress = excluded.progress", jobName, progress); err != nil {
		return xerror.Wrap(err, xerror.DB, "sqlite: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrap(err, xerror.DB, "sqlite: update progress get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Errorf(xerror.DB, "sqlite: update progress affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *SQLiteDB) UpdateProgressWithOwner(jobName string, progress string, belongTo string, ownerEpoch int64) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update progress with owner begin txn failed, name: %s", jobName)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	// Write-first conditional check acquires SQLite's write lock immediately (avoiding
	// SHARED->RESERVED upgrade deadlocks) and atomically verifies job ownership.
	res, err := txn.Exec(
		"UPDATE jobs SET owner_epoch = owner_epoch WHERE job_name = ? AND belong_to = ? AND owner_epoch = ?",
		jobName, belongTo, ownerEpoch,
	)
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: verify job ownership failed, name: %s", jobName)
	}
	rowNum, err := res.RowsAffected()
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: verify job ownership rows affected failed, name: %s", jobName)
	}
	if rowNum == 0 {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "sqlite: update progress %s fenced (owner=%s, epoch=%d)", jobName, belongTo, ownerEpoch)
	}

	if _, err := txn.Exec(
		"INSERT INTO progresses (job_name, progress) VALUES (?, ?) ON CONFLICT (job_name) DO UPDATE SET progress = excluded.progress",
		jobName, progress,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update progress failed, name: %s", jobName)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update progress with owner commit failed, name: %s", jobName)
	}
	committed = true
	return nil
}

func (s *SQLiteDB) IsProgressExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM progresses WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "sqlite: query job name %s failed", jobName)
	}
	return count > 0, nil
}

func (s *SQLiteDB) GetProgress(jobName string) (string, error) {
	var progress string
	if err := s.db.QueryRow("SELECT progress FROM progresses WHERE job_name = ?", jobName).Scan(&progress); err != nil {
		return "", xerror.Wrap(err, xerror.DB, "sqlite: query progress failed")
	}
	return progress, nil
}

func (s *SQLiteDB) AddSyncer(hostInfo string) error {
	return s.AddSyncerWithInstance(hostInfo, "")
}

func (s *SQLiteDB) AddSyncerWithInstance(hostInfo string, instanceID string) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: add syncer begin txn failed, host: %s", hostInfo)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	timestamp := time.Now().UnixNano()
	if _, err := txn.Exec(
		"INSERT INTO syncers (host_info, timestamp, instance_id) VALUES (?, ?, ?) "+
			"ON CONFLICT (host_info) DO UPDATE SET "+
			"timestamp = CASE WHEN syncers.timestamp >= excluded.timestamp THEN syncers.timestamp + 1 ELSE excluded.timestamp END, "+
			"instance_id = excluded.instance_id",
		hostInfo, timestamp, instanceID,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: add syncer failed, host: %s", hostInfo)
	}

	// Fence any previous process running at the same hostInfo by bumping owner_epoch
	// on jobs assigned to this hostInfo.
	if _, err := txn.Exec("UPDATE jobs SET owner_epoch = owner_epoch + 1 WHERE belong_to = ?", hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: bump owner_epoch on add syncer failed, host: %s", hostInfo)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: add syncer commit failed, host: %s", hostInfo)
	}
	committed = true
	return nil
}

func (s *SQLiteDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec("UPDATE syncers SET timestamp = ? WHERE host_info = ? AND timestamp = ?", nowTime, hostInfo, lastStamp)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrap(err, xerror.DB, "sqlite: refresh syncer failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrap(err, xerror.DB, "sqlite: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *SQLiteDB) RefreshSyncerWithInstance(hostInfo string, instanceID string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec(
		"UPDATE syncers SET timestamp = ? WHERE host_info = ? AND instance_id = ? AND timestamp = ?",
		nowTime, hostInfo, instanceID, lastStamp,
	)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrap(err, xerror.DB, "sqlite: refresh syncer with instance failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrap(err, xerror.DB, "sqlite: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *SQLiteDB) GetStampAndJobs(hostInfo string) (int64, []string, error) {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: begin IMMEDIATE transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow("SELECT timestamp FROM syncers WHERE host_info = ?", hostInfo).Scan(&timestamp); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get job_nums failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: iterate job_name failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get jobs & stamp txn commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *SQLiteDB) GetStampAndJobsWithInstance(hostInfo string, instanceID string) (int64, map[string]int64, error) {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: begin transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	var dbInstanceID string
	err = txn.QueryRow("SELECT timestamp, instance_id FROM syncers WHERE host_info = ?", hostInfo).Scan(&timestamp, &dbInstanceID)
	if errors.Is(err, sql.ErrNoRows) {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerNotFound, xerror.DB, "sqlite: syncer %s not found", hostInfo)
	}
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get stamp and instance_id failed.")
	}
	if instanceID != "" && dbInstanceID != instanceID {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerReplaced, xerror.DB,
			"sqlite: syncer %s replaced (local instance=%s, db instance=%s)", hostInfo, instanceID, dbInstanceID)
	}

	rows, err := txn.Query("SELECT job_name, owner_epoch FROM jobs WHERE belong_to = ?", hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get jobs with epoch failed.")
	}
	defer rows.Close()

	jobs := make(map[string]int64)
	for rows.Next() {
		var jobName string
		var ownerEpoch int64
		if err = rows.Scan(&jobName, &ownerEpoch); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: scan job_name and owner_epoch failed.")
		}
		jobs[jobName] = ownerEpoch
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: iterate jobs with epoch failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrap(err, xerror.DB, "sqlite: get stamp & jobs with instance commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *SQLiteDB) GetJobs() ([]string, error) {
	jobs := make([]string, 0)
	rows, err := s.db.Query("SELECT job_name FROM jobs")
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "sqlite: get job names failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "sqlite: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}

	if err = rows.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "sqlite: get job names failed.")
	}

	return jobs, nil
}

func (s *SQLiteDB) GetDeadSyncers(expiredTime int64) ([]string, error) {
	row, err := s.db.Query("SELECT host_info FROM syncers WHERE timestamp < ?", expiredTime)
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: get orphan job info failed.")
	}
	defer row.Close()
	deadSyncers := make([]string, 0)
	for row.Next() {
		var hostInfo string
		if err := row.Scan(&hostInfo); err != nil {
			return nil, xerror.Wrap(err, xerror.DB, "sqlite: scan host_info and jobs failed")
		}
		deadSyncers = append(deadSyncers, hostInfo)
	}
	return deadSyncers, nil
}

func (s *SQLiteDB) getOrphanJobs(txn *sql.Tx, syncers []string, expiredTime int64, checkExpired bool) ([]string, error) {
	orphanJobs := make([]string, 0)
	for _, deadSyncer := range syncers {
		// Delete first so SQLite acquires the write lock immediately and
		// expiration is atomically re-verified inside the transaction.
		if checkExpired {
			res, err := txn.Exec("DELETE FROM syncers WHERE host_info = ? AND timestamp < ?", deadSyncer, expiredTime)
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "sqlite: delete dead syncer failed, name: %s", deadSyncer)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "sqlite: delete dead syncer rows affected failed, name: %s", deadSyncer)
			}
			if affected == 0 {
				// Syncer already recovered heartbeat or was already rebalanced by another node.
				continue
			}
		} else {
			if _, err := txn.Exec("DELETE FROM syncers WHERE host_info = ?", deadSyncer); err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "sqlite: delete dead syncer failed, name: %s", deadSyncer)
			}
		}

		rows, err := txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", deadSyncer)
		if err != nil {
			return nil, xerror.Wrap(err, xerror.DB, "sqlite: get orphan jobs failed.")
		}

		for rows.Next() {
			var jobName string
			if err := rows.Scan(&jobName); err != nil {
				rows.Close()
				return nil, xerror.Wrap(err, xerror.DB, "sqlite: scan orphan job name failed.")
			}
			orphanJobs = append(orphanJobs, jobName)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "sqlite: iterate orphan jobs failed.")
		}
		rows.Close()
	}
	return orphanJobs, nil
}

func (s *SQLiteDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	host_rows, err := txn.Query("SELECT host_info FROM syncers")
	if err != nil {
		return nil, -1, xerror.Wrap(err, xerror.DB, "sqlite: get all syncers failed.")
	}
	for host_rows.Next() {
		loadInfo := LoadInfo{AddedLoad: 0}
		if err := host_rows.Scan(&loadInfo.HostInfo); err != nil {
			host_rows.Close()
			return nil, -1, xerror.Wrap(err, xerror.DB, "sqlite: scan load info failed.")
		}
		load = append(load, loadInfo)
	}
	if err := host_rows.Err(); err != nil {
		host_rows.Close()
		return nil, -1, xerror.Wrap(err, xerror.DB, "sqlite: iterate load info failed.")
	}
	host_rows.Close()

	for i := range load {
		if err := txn.QueryRow("SELECT COUNT(*) FROM jobs WHERE belong_to = ?", load[i].HostInfo).Scan(&load[i].NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "sqlite: get syncer %s load failed.", load[i].HostInfo)
		}
		sumLoad += load[i].NowLoad
	}

	return load, sumLoad, nil
}

func (s *SQLiteDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	if len(additionalJobs) == 0 {
		return nil
	}
	for _, jobName := range additionalJobs {
		if _, err := txn.Exec("UPDATE jobs SET belong_to = ?, owner_epoch = owner_epoch + 1 WHERE job_name = ?", hostInfo, jobName); err != nil {
			return xerror.Wrapf(err, xerror.DB, "sqlite: update job belong_to failed, name: %s", jobName)
		}
	}
	now := time.Now().UnixNano()
	if _, err := txn.Exec(
		"UPDATE syncers SET timestamp = CASE WHEN timestamp >= ? THEN timestamp + 1 ELSE ? END WHERE host_info = ?",
		now, now, hostInfo,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "sqlite: update syncer timestamp failed, host: %s", hostInfo)
	}
	return nil
}

func (s *SQLiteDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, 0, false)
}

func (s *SQLiteDB) RebalanceLoadFromDeadSyncersBefore(syncers []string, expiredTime int64) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, expiredTime, true)
}

func (s *SQLiteDB) rebalanceLoadFromDeadSyncers(syncers []string, expiredTime int64, checkExpired bool) error {
	if len(syncers) == 0 {
		return nil
	}

	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrap(err, xerror.DB, "sqlite: rebalance load begin txn failed")
	}

	committed := false
	defer func() {
		if !committed {
			log.Errorf("rebalance load failed and rollback")
			_ = txn.Rollback()
		}
	}()

	orphanJobs, err := s.getOrphanJobs(txn, syncers, expiredTime, checkExpired)
	if err != nil {
		return err
	}

	additionalLoad := len(orphanJobs)
	if additionalLoad > 0 {
		loadList, currentLoad, err := s.getLoadInfo(txn)
		if err != nil {
			return err
		}

		loadList, err = RebalanceLoad(additionalLoad, currentLoad, loadList)
		if err != nil {
			return err
		}
		for i := range loadList {
			if loadList[i].AddedLoad <= 0 {
				continue
			}
			beginIdx := additionalLoad - loadList[i].AddedLoad
			if beginIdx < 0 || beginIdx > additionalLoad || additionalLoad > len(orphanJobs) {
				return xerror.Errorf(xerror.Normal, "sqlite: rebalance slice out of range: beginIdx=%d, endIdx=%d, orphanJobs=%d",
					beginIdx, additionalLoad, len(orphanJobs))
			}
			if err = s.dispatchJobs(txn, loadList[i].HostInfo, orphanJobs[beginIdx:additionalLoad]); err != nil {
				return err
			}
			additionalLoad = beginIdx
		}
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrap(err, xerror.DB, "sqlite: rebalance txn commit failed.")
	}
	committed = true

	return nil
}

func (s *SQLiteDB) GetAllData() (map[string][]string, error) {
	ans := make(map[string][]string)

	jobRows, err := s.db.Query("SELECT job_name, belong_to FROM jobs")
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: get jobs data failed.")
	}
	jobData := make([]string, 0)
	for jobRows.Next() {
		var jobName string
		var belong_to string
		if err := jobRows.Scan(&jobName, &belong_to); err != nil {
			jobRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "sqlite: scan jobs row failed.")
		}
		jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belong_to))
	}
	ans["jobs"] = jobData
	jobRows.Close()

	syncerRows, err := s.db.Query("SELECT host_info, timestamp FROM syncers")
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "sqlite: get syncers data failed.")
	}
	syncerData := make([]string, 0)
	for syncerRows.Next() {
		var hostInfo string
		var timestamp int64
		if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
			syncerRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "sqlite: scan syncers row failed.")
		}
		syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
	}
	ans["syncers"] = syncerData
	syncerRows.Close()

	return ans, nil
}
