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
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	log "github.com/sirupsen/logrus"

	pq "github.com/lib/pq"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

type PostgresqlDB struct {
	db     *sql.DB
	dbName string
}

var _ FencingDB = (*PostgresqlDB)(nil)

func isPGDuplicateColumnErr(err error) bool {
	if err == nil {
		return false
	}
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "42701"
}

func (s *PostgresqlDB) migrateSchema() error {
	migrations := []string{
		fmt.Sprintf("ALTER TABLE %s.jobs ADD COLUMN owner_epoch BIGINT NOT NULL DEFAULT 1", s.dbName),
		fmt.Sprintf("ALTER TABLE %s.syncers ADD COLUMN instance_id VARCHAR(128) NOT NULL DEFAULT ''", s.dbName),
	}
	for _, ddl := range migrations {
		if _, err := s.db.Exec(ddl); err != nil && !isPGDuplicateColumnErr(err) {
			return xerror.Wrapf(err, xerror.DB, "postgresql: migrate schema failed, ddl: %s", ddl)
		}
	}
	return nil
}

func NewPostgresqlDB(host string, port int, user string, password string, remoteDBName string) (DB, error) {
	url := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", user, password, host, port, "postgres")
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: open %s:%d failed", host, port)
	}

	SetDBOptions(db)

	if _, err := db.Exec(fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", remoteDBName)); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: create schema %s failed", remoteDBName)
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.jobs (job_name VARCHAR(512) PRIMARY KEY, job_info TEXT, belong_to VARCHAR(96), owner_epoch BIGINT NOT NULL DEFAULT 1)", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table jobs failed")
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.progresses (job_name VARCHAR(512) PRIMARY KEY, progress TEXT)", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table progresses failed")
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.syncers (host_info VARCHAR(96) PRIMARY KEY, timestamp BIGINT, instance_id VARCHAR(128) NOT NULL DEFAULT '')", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table syncers failed")
	}

	s := &PostgresqlDB{db: db, dbName: remoteDBName}
	if err = s.migrateSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return s, nil
}

func (s *PostgresqlDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE job_name = $1", s.dbName), jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info with initial owner_epoch = 1
	if _, err := s.db.Exec(fmt.Sprintf("INSERT INTO %s.jobs (job_name, job_info, belong_to, owner_epoch) VALUES ($1, $2, $3, 1)", s.dbName), jobName, jobInfo, hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *PostgresqlDB) GetJobOwnership(jobName string) (JobOwnership, error) {
	var own JobOwnership
	err := s.db.QueryRow(fmt.Sprintf("SELECT belong_to, owner_epoch FROM %s.jobs WHERE job_name = $1", s.dbName), jobName).Scan(&own.BelongTo, &own.OwnerEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return JobOwnership{}, ErrJobNotExists
	}
	if err != nil {
		return JobOwnership{}, xerror.Wrapf(err, xerror.DB, "postgresql: get job ownership failed, name: %s", jobName)
	}
	return own, nil
}

// Update Job
func (s *PostgresqlDB) UpdateJob(jobName string, jobInfo string) error {
	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE job_name = $1", s.dbName), jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec(fmt.Sprintf("UPDATE %s.jobs SET job_info = $1 WHERE job_name = $2", s.dbName), jobInfo, jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *PostgresqlDB) UpdateJobWithOwner(jobName string, jobInfo string, belongTo string, ownerEpoch int64) error {
	result, err := s.db.Exec(
		fmt.Sprintf("UPDATE %s.jobs SET job_info = $1 WHERE job_name = $2 AND belong_to = $3 AND owner_epoch = $4", s.dbName),
		jobInfo, jobName, belongTo, ownerEpoch,
	)
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update job with owner failed, name: %s", jobName)
	}
	rowNum, err := result.RowsAffected()
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update job with owner rows affected failed, name: %s", jobName)
	}
	if rowNum == 0 {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "postgresql: update job %s fenced (owner=%s, epoch=%d)", jobName, belongTo, ownerEpoch)
	}
	return nil
}

func (s *PostgresqlDB) RemoveJob(jobName string) error {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job begin transaction failed, name: %s", jobName)
	}

	defer func() {
		if err != nil {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job failed, name: %s", jobName)
	}

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM %s.progresses WHERE job_name = '%s'", s.dbName, jobName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove progresses failed, name: %s", jobName)
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job txn commit failed.")
	}

	return nil
}

func (s *PostgresqlDB) IsJobExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	} else {
		return count > 0, nil
	}
}

func (s *PostgresqlDB) GetJobInfo(jobName string) (string, error) {
	var jobInfo string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT job_info FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)).Scan(&jobInfo); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: get job failed, name: %s", jobName)
	}
	return jobInfo, nil
}

func (s *PostgresqlDB) GetJobBelong(jobName string) (string, error) {
	var belong string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT belong_to FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)).Scan(&belong); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: get job belong failed, name: %s", jobName)
	}
	return belong, nil
}

func (s *PostgresqlDB) UpdateProgress(jobName string, progress string) error {
	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	if result, err := s.db.Exec(
		fmt.Sprintf("INSERT INTO %s.progresses (job_name, progress) VALUES ($1, $2) ON CONFLICT (job_name) DO UPDATE SET progress = EXCLUDED.progress", s.dbName),
		jobName, encodeProgress,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Errorf(xerror.DB, "postgresql: update progress affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *PostgresqlDB) UpdateProgressWithOwner(jobName string, progress string, belongTo string, ownerEpoch int64) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress with owner begin txn failed, name: %s", jobName)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var curBelong string
	var curEpoch int64
	err = txn.QueryRow(fmt.Sprintf("SELECT belong_to, owner_epoch FROM %s.jobs WHERE job_name = $1 FOR UPDATE", s.dbName), jobName).Scan(&curBelong, &curEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "postgresql: update progress %s fenced (not found)", jobName)
	}
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: verify job ownership failed, name: %s", jobName)
	}
	if curBelong != belongTo || curEpoch != ownerEpoch {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB,
			"postgresql: update progress %s fenced (want owner=%s epoch=%d, got owner=%s epoch=%d)",
			jobName, belongTo, ownerEpoch, curBelong, curEpoch)
	}

	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	if _, err := txn.Exec(
		fmt.Sprintf("INSERT INTO %s.progresses (job_name, progress) VALUES ($1, $2) ON CONFLICT (job_name) DO UPDATE SET progress = EXCLUDED.progress", s.dbName),
		jobName, encodeProgress,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress failed, name: %s", jobName)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress with owner commit failed, name: %s", jobName)
	}
	committed = true
	return nil
}

func (s *PostgresqlDB) IsProgressExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.progresses WHERE job_name = $1", s.dbName), jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	return count > 0, nil
}

func (s *PostgresqlDB) GetProgress(jobName string) (string, error) {
	var progress string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT progress FROM %s.progresses WHERE job_name = $1", s.dbName), jobName).Scan(&progress); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: query progress failed")
	}
	decodeProgress, err := base64.StdEncoding.DecodeString(progress)
	if err != nil {
		return "", xerror.Errorf(xerror.DB, "postgresql: base64 decode error")
	}

	return string(decodeProgress), nil
}

func (s *PostgresqlDB) AddSyncer(hostInfo string) error {
	return s.AddSyncerWithInstance(hostInfo, "")
}

func (s *PostgresqlDB) AddSyncerWithInstance(hostInfo string, instanceID string) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer begin txn failed, host: %s", hostInfo)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	timestamp := time.Now().UnixNano()
	if _, err := txn.Exec(
		fmt.Sprintf(
			"INSERT INTO %s.syncers (host_info, timestamp, instance_id) VALUES ($1, $2, $3) "+
				"ON CONFLICT (host_info) DO UPDATE SET "+
				"timestamp = CASE WHEN syncers.timestamp >= EXCLUDED.timestamp THEN syncers.timestamp + 1 ELSE EXCLUDED.timestamp END, "+
				"instance_id = EXCLUDED.instance_id",
			s.dbName,
		),
		hostInfo, timestamp, instanceID,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer failed, host: %s", hostInfo)
	}

	if _, err := txn.Exec(fmt.Sprintf("UPDATE %s.jobs SET owner_epoch = owner_epoch + 1 WHERE belong_to = $1", s.dbName), hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: bump owner_epoch on add syncer failed, host: %s", hostInfo)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer commit failed, host: %s", hostInfo)
	}
	committed = true
	return nil
}

func (s *PostgresqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec(
		fmt.Sprintf("UPDATE %s.syncers SET timestamp = $1 WHERE host_info = $2 AND timestamp = $3", s.dbName),
		nowTime, hostInfo, lastStamp,
	)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "postgresql: refresh syncer failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "postgresql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *PostgresqlDB) RefreshSyncerWithInstance(hostInfo string, instanceID string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec(
		fmt.Sprintf("UPDATE %s.syncers SET timestamp = $1 WHERE host_info = $2 AND instance_id = $3 AND timestamp = $4", s.dbName),
		nowTime, hostInfo, instanceID, lastStamp,
	)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "postgresql: refresh syncer with instance failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "postgresql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *PostgresqlDB) GetStampAndJobs(hostInfo string) (int64, []string, error) {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: begin IMMEDIATE transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow(fmt.Sprintf("SELECT timestamp FROM %s.syncers WHERE host_info = $1", s.dbName), hostInfo).Scan(&timestamp); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = txn.Query(fmt.Sprintf("SELECT job_name FROM %s.jobs WHERE belong_to = $1", s.dbName), hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get job_nums failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate job_name failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get jobs & stamp txn commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *PostgresqlDB) GetStampAndJobsWithInstance(hostInfo string, instanceID string) (int64, map[string]int64, error) {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: begin transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	var dbInstanceID string
	err = txn.QueryRow(fmt.Sprintf("SELECT timestamp, instance_id FROM %s.syncers WHERE host_info = $1", s.dbName), hostInfo).Scan(&timestamp, &dbInstanceID)
	if errors.Is(err, sql.ErrNoRows) {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerNotFound, xerror.DB, "postgresql: syncer %s not found", hostInfo)
	}
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get stamp and instance_id failed.")
	}
	if instanceID != "" && dbInstanceID != instanceID {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerReplaced, xerror.DB,
			"postgresql: syncer %s replaced (local instance=%s, db instance=%s)", hostInfo, instanceID, dbInstanceID)
	}

	rows, err := txn.Query(fmt.Sprintf("SELECT job_name, owner_epoch FROM %s.jobs WHERE belong_to = $1", s.dbName), hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get jobs with epoch failed.")
	}
	defer rows.Close()

	jobs := make(map[string]int64)
	for rows.Next() {
		var jobName string
		var ownerEpoch int64
		if err = rows.Scan(&jobName, &ownerEpoch); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan job_name and owner_epoch failed.")
		}
		jobs[jobName] = ownerEpoch
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate jobs with epoch failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get stamp & jobs with instance commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *PostgresqlDB) GetJobs() ([]string, error) {
	jobs := make([]string, 0)
	rows, err := s.db.Query("SELECT job_name FROM jobs")
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: get job names failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}

	if err = rows.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: get job names failed.")
	}

	return jobs, nil
}

func (s *PostgresqlDB) GetDeadSyncers(expiredTime int64) ([]string, error) {
	row, err := s.db.Query(fmt.Sprintf("SELECT host_info FROM %s.syncers WHERE timestamp < %d", s.dbName, expiredTime))
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: get orphan job info failed.")
	}
	defer row.Close()
	deadSyncers := make([]string, 0)
	for row.Next() {
		var hostInfo string
		if err := row.Scan(&hostInfo); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan host_info and jobs failed")
		}
		deadSyncers = append(deadSyncers, hostInfo)
	}

	return deadSyncers, nil
}

func (s *PostgresqlDB) getOrphanJobs(txn *sql.Tx, syncers []string, expiredTime int64, checkExpired bool) ([]string, error) {
	orphanJobs := make([]string, 0)
	for _, deadSyncer := range syncers {
		if checkExpired {
			res, err := txn.Exec(fmt.Sprintf("DELETE FROM %s.syncers WHERE host_info = $1 AND timestamp < $2", s.dbName), deadSyncer, expiredTime)
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "postgresql: delete dead syncer failed, name: %s", deadSyncer)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "postgresql: delete dead syncer rows affected failed, name: %s", deadSyncer)
			}
			if affected == 0 {
				continue
			}
		} else {
			if _, err := txn.Exec(fmt.Sprintf("DELETE FROM %s.syncers WHERE host_info = $1", s.dbName), deadSyncer); err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "postgresql: delete dead syncer failed, name: %s", deadSyncer)
			}
		}

		rows, err := txn.Query(fmt.Sprintf("SELECT job_name FROM %s.jobs WHERE belong_to = $1", s.dbName), deadSyncer)
		if err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: get orphan jobs failed.")
		}

		for rows.Next() {
			var jobName string
			if err := rows.Scan(&jobName); err != nil {
				rows.Close()
				return nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan orphan job name failed.")
			}
			orphanJobs = append(orphanJobs, jobName)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate orphan jobs failed.")
		}
		rows.Close()
	}

	return orphanJobs, nil
}

func (s *PostgresqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	host_rows, err := txn.Query(fmt.Sprintf("SELECT host_info FROM %s.syncers", s.dbName))
	if err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: get all syncers failed.")
	}
	for host_rows.Next() {
		loadInfo := LoadInfo{AddedLoad: 0}
		if err := host_rows.Scan(&loadInfo.HostInfo); err != nil {
			host_rows.Close()
			return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: scan load info failed.")
		}
		load = append(load, loadInfo)
	}
	if err := host_rows.Err(); err != nil {
		host_rows.Close()
		return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: iterate load info failed.")
	}
	host_rows.Close()

	for i := range load {
		if err := txn.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE belong_to = $1", s.dbName), load[i].HostInfo).Scan(&load[i].NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: get syncer %s load failed.", load[i].HostInfo)
		}
		sumLoad += load[i].NowLoad
	}

	return load, sumLoad, nil
}

func (s *PostgresqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	if len(additionalJobs) == 0 {
		return nil
	}
	for _, jobName := range additionalJobs {
		if _, err := txn.Exec(fmt.Sprintf("UPDATE %s.jobs SET belong_to = $1, owner_epoch = owner_epoch + 1 WHERE job_name = $2", s.dbName), hostInfo, jobName); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: update job belong_to failed, name: %s", jobName)
		}
	}
	now := time.Now().UnixNano()
	if _, err := txn.Exec(
		fmt.Sprintf("UPDATE %s.syncers SET timestamp = CASE WHEN timestamp >= $1 THEN timestamp + 1 ELSE $2 END WHERE host_info = $3", s.dbName),
		now, now, hostInfo,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update syncer timestamp failed, host: %s", hostInfo)
	}

	return nil
}

func (s *PostgresqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, 0, false)
}

func (s *PostgresqlDB) RebalanceLoadFromDeadSyncersBefore(syncers []string, expiredTime int64) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, expiredTime, true)
}

func (s *PostgresqlDB) rebalanceLoadFromDeadSyncers(syncers []string, expiredTime int64, checkExpired bool) error {
	if len(syncers) == 0 {
		return nil
	}

	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelSerializable,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: rebalance load begin txn failed")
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
				return xerror.Errorf(xerror.Normal, "postgresql: rebalance slice out of range: beginIdx=%d, endIdx=%d, orphanJobs=%d",
					beginIdx, additionalLoad, len(orphanJobs))
			}
			if err = s.dispatchJobs(txn, loadList[i].HostInfo, orphanJobs[beginIdx:additionalLoad]); err != nil {
				return err
			}
			additionalLoad = beginIdx
		}
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: rebalance txn commit failed.")
	}
	committed = true

	return nil
}

func (s *PostgresqlDB) GetAllData() (map[string][]string, error) {
	ans := make(map[string][]string)

	jobRows, err := s.db.Query(fmt.Sprintf("SELECT job_name, belong_to FROM %s.jobs", s.dbName))
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: get jobs data failed.")
	}
	jobData := make([]string, 0)
	for jobRows.Next() {
		var jobName string
		var belongTo string
		if err := jobRows.Scan(&jobName, &belongTo); err != nil {
			jobRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "postgresql: scan jobs row failed.")
		}
		jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
	}
	ans["jobs"] = jobData
	jobRows.Close()

	syncerRows, err := s.db.Query(fmt.Sprintf("SELECT host_info, timestamp FROM %s.syncers", s.dbName))
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: get syncers data failed.")
	}

	syncerData := make([]string, 0)
	for syncerRows.Next() {
		var hostInfo string
		var timestamp int64
		if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
			syncerRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "postgresql: scan syncers row failed.")
		}
		syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
	}
	ans["syncers"] = syncerData
	syncerRows.Close()

	return ans, nil
}
