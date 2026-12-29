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

	mysql "github.com/go-sql-driver/mysql"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

const (
	defaultMaxAllowedPacket = 1024 * 1024 * 1024
)

type MysqlDB struct {
	db     *sql.DB
	dbName string
}

var _ FencingDB = (*MysqlDB)(nil)

func isMySQLDuplicateColumnErr(err error) bool {
	if err == nil {
		return false
	}
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1060
}

func (s *MysqlDB) migrateSchema() error {
	migrations := []string{
		"ALTER TABLE jobs ADD COLUMN `owner_epoch` BIGINT NOT NULL DEFAULT 1",
		"ALTER TABLE syncers ADD COLUMN `instance_id` VARCHAR(128) NOT NULL DEFAULT ''",
	}
	for _, ddl := range migrations {
		if _, err := s.db.Exec(ddl); err != nil && !isMySQLDuplicateColumnErr(err) {
			return xerror.Wrapf(err, xerror.DB, "mysql: migrate schema failed, ddl: %s", ddl)
		}
	}
	return nil
}

func NewMysqlDB(host string, port int, user string, password string, remoteDBName string) (DB, error) {
	dbForDDL, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/?maxAllowedPacket=%d", user, password, host, port, maxAllowedPacket))
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: open %s@tcp(%s:%d) failed", user, host, port)
	}

	if _, err := dbForDDL.Exec(fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", remoteDBName)); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: create database %s failed", remoteDBName)
	}
	dbForDDL.Close()

	db, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?maxAllowedPacket=%d", user, password, host, port, remoteDBName, maxAllowedPacket))
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: open mysql in db %s@tcp(%s:%d)/%s failed", user, host, port, remoteDBName)
	}

	SetDBOptions(db)

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS jobs (`job_name` VARCHAR(512) PRIMARY KEY, `job_info` TEXT, `belong_to` VARCHAR(96), `owner_epoch` BIGINT NOT NULL DEFAULT 1)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table jobs failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS progresses (`job_name` VARCHAR(512) PRIMARY KEY, `progress` LONGTEXT)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table progresses failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS syncers (`host_info` VARCHAR(96) PRIMARY KEY, `timestamp` BIGINT, `instance_id` VARCHAR(128) NOT NULL DEFAULT '')"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table syncers failed")
	}

	s := &MysqlDB{db: db, dbName: remoteDBName}
	if err = s.migrateSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return s, nil
}

func (s *MysqlDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info with initial owner_epoch = 1
	if _, err := s.db.Exec("INSERT INTO jobs (job_name, job_info, belong_to, owner_epoch) VALUES (?, ?, ?, 1)", jobName, jobInfo, hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *MysqlDB) GetJobOwnership(jobName string) (JobOwnership, error) {
	var own JobOwnership
	err := s.db.QueryRow("SELECT belong_to, owner_epoch FROM jobs WHERE job_name = ?", jobName).Scan(&own.BelongTo, &own.OwnerEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return JobOwnership{}, ErrJobNotExists
	}
	if err != nil {
		return JobOwnership{}, xerror.Wrapf(err, xerror.DB, "mysql: get job ownership failed, name: %s", jobName)
	}
	return own, nil
}

// Update Job
func (s *MysqlDB) UpdateJob(jobName string, jobInfo string) error {
	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec("UPDATE jobs SET job_info = ? WHERE job_name = ?", jobInfo, jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *MysqlDB) UpdateJobWithOwner(jobName string, jobInfo string, belongTo string, ownerEpoch int64) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update job with owner begin txn failed, name: %s", jobName)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var curBelong string
	var curEpoch int64
	err = txn.QueryRow("SELECT belong_to, owner_epoch FROM jobs WHERE job_name = ? FOR UPDATE", jobName).Scan(&curBelong, &curEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "mysql: update job %s fenced (not found)", jobName)
	}
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: verify job ownership failed, name: %s", jobName)
	}
	if curBelong != belongTo || curEpoch != ownerEpoch {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB,
			"mysql: update job %s fenced (want owner=%s epoch=%d, got owner=%s epoch=%d)",
			jobName, belongTo, ownerEpoch, curBelong, curEpoch)
	}

	if _, err := txn.Exec(
		"UPDATE jobs SET job_info = ? WHERE job_name = ? AND belong_to = ? AND owner_epoch = ?",
		jobInfo, jobName, belongTo, ownerEpoch,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update job with owner failed, name: %s", jobName)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update job with owner commit failed, name: %s", jobName)
	}
	committed = true
	return nil
}

func (s *MysqlDB) RemoveJob(jobName string) error {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove job begin transaction failed, name: %s", jobName)
	}

	defer func() {
		if err != nil {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM jobs WHERE job_name = '%s'", jobName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove job failed, name: %s", jobName)
	}

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM progresses WHERE job_name = '%s'", jobName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove progresses failed, name: %s", jobName)
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove job txn commit failed.")
	}

	return nil
}

func (s *MysqlDB) IsJobExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM jobs WHERE job_name = '%s'", jobName)).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	} else {
		return count > 0, nil
	}
}

func (s *MysqlDB) GetJobInfo(jobName string) (string, error) {
	var jobInfo string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT job_info FROM jobs WHERE job_name = '%s'", jobName)).Scan(&jobInfo); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "mysql: get job failed, name: %s", jobName)
	}
	return jobInfo, nil
}

func (s *MysqlDB) GetJobBelong(jobName string) (string, error) {
	var belong string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT belong_to FROM jobs WHERE job_name = '%s'", jobName)).Scan(&belong); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "mysql: get job belong failed, name: %s", jobName)
	}
	return belong, nil
}

func (s *MysqlDB) UpdateProgress(jobName string, progress string) error {
	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	if _, err := s.db.Exec(
		"INSERT INTO progresses (job_name, progress) VALUES (?, ?) ON DUPLICATE KEY UPDATE progress = ?",
		jobName, encodeProgress, encodeProgress,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress failed")
	}

	return nil
}

func (s *MysqlDB) UpdateProgressWithOwner(jobName string, progress string, belongTo string, ownerEpoch int64) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress with owner begin txn failed, name: %s", jobName)
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var curBelong string
	var curEpoch int64
	err = txn.QueryRow("SELECT belong_to, owner_epoch FROM jobs WHERE job_name = ? FOR UPDATE", jobName).Scan(&curBelong, &curEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB, "mysql: update progress %s fenced (not found)", jobName)
	}
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: verify job ownership failed, name: %s", jobName)
	}
	if curBelong != belongTo || curEpoch != ownerEpoch {
		return xerror.Wrapf(ErrOwnershipLost, xerror.DB,
			"mysql: update progress %s fenced (want owner=%s epoch=%d, got owner=%s epoch=%d)",
			jobName, belongTo, ownerEpoch, curBelong, curEpoch)
	}

	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	if _, err := txn.Exec(
		"INSERT INTO progresses (job_name, progress) VALUES (?, ?) ON DUPLICATE KEY UPDATE progress = ?",
		jobName, encodeProgress, encodeProgress,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress failed, name: %s", jobName)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress with owner commit failed, name: %s", jobName)
	}
	committed = true
	return nil
}

func (s *MysqlDB) IsProgressExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM progresses WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}
	return count > 0, nil
}

func (s *MysqlDB) GetProgress(jobName string) (string, error) {
	var progress string
	if err := s.db.QueryRow("SELECT progress FROM progresses WHERE job_name = ?", jobName).Scan(&progress); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "mysql: query progress failed")
	}
	decodeProgress, err := base64.StdEncoding.DecodeString(progress)
	if err != nil {
		return "", xerror.Errorf(xerror.DB, "mysql: base64 decode error")
	}
	return string(decodeProgress), nil
}

func (s *MysqlDB) AddSyncer(hostInfo string) error {
	return s.AddSyncerWithInstance(hostInfo, "")
}

func (s *MysqlDB) AddSyncerWithInstance(hostInfo string, instanceID string) error {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer begin txn failed, host: %s", hostInfo)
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
			"ON DUPLICATE KEY UPDATE "+
			"timestamp = CASE WHEN timestamp >= ? THEN timestamp + 1 ELSE ? END, "+
			"instance_id = ?",
		hostInfo, timestamp, instanceID, timestamp, timestamp, instanceID,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer failed, host: %s", hostInfo)
	}

	if _, err := txn.Exec("UPDATE jobs SET owner_epoch = owner_epoch + 1 WHERE belong_to = ?", hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: bump owner_epoch on add syncer failed, host: %s", hostInfo)
	}

	if err := txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer commit failed, host: %s", hostInfo)
	}
	committed = true
	return nil
}

func (s *MysqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec("UPDATE syncers SET timestamp = ? WHERE host_info = ? AND timestamp = ?", nowTime, hostInfo, lastStamp)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "mysql: refresh syncer failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "mysql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *MysqlDB) RefreshSyncerWithInstance(hostInfo string, instanceID string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	if nowTime <= lastStamp {
		nowTime = lastStamp + 1
	}
	result, err := s.db.Exec(
		"UPDATE syncers SET timestamp = ? WHERE host_info = ? AND instance_id = ? AND timestamp = ?",
		nowTime, hostInfo, instanceID, lastStamp,
	)
	if err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "mysql: refresh syncer with instance failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return InvalidCheckTimestamp, xerror.Wrapf(err, xerror.DB, "mysql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return InvalidCheckTimestamp, nil
	} else {
		return nowTime, nil
	}
}

func (s *MysqlDB) GetStampAndJobs(hostInfo string) (int64, []string, error) {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: begin IMMEDIATE transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow("SELECT timestamp FROM syncers WHERE host_info = ?", hostInfo).Scan(&timestamp); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get job_nums failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate job_name failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get jobs & stamp txn commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *MysqlDB) GetStampAndJobsWithInstance(hostInfo string, instanceID string) (int64, map[string]int64, error) {
	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: begin transaction failed.")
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
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerNotFound, xerror.DB, "mysql: syncer %s not found", hostInfo)
	}
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get stamp and instance_id failed.")
	}
	if instanceID != "" && dbInstanceID != instanceID {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(ErrSyncerReplaced, xerror.DB,
			"mysql: syncer %s replaced (local instance=%s, db instance=%s)", hostInfo, instanceID, dbInstanceID)
	}

	rows, err := txn.Query("SELECT job_name, owner_epoch FROM jobs WHERE belong_to = ?", hostInfo)
	if err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get jobs with epoch failed.")
	}
	defer rows.Close()

	jobs := make(map[string]int64)
	for rows.Next() {
		var jobName string
		var ownerEpoch int64
		if err = rows.Scan(&jobName, &ownerEpoch); err != nil {
			return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: scan job_name and owner_epoch failed.")
		}
		jobs[jobName] = ownerEpoch
	}
	if err = rows.Err(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate jobs with epoch failed.")
	}

	if err = txn.Commit(); err != nil {
		return InvalidCheckTimestamp, nil, xerror.Wrapf(err, xerror.DB, "mysql: get stamp & jobs with instance commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *MysqlDB) GetJobs() ([]string, error) {
	jobs := make([]string, 0)
	rows, err := s.db.Query("SELECT job_name FROM jobs")
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: get job names failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}

	if err = rows.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: get job names failed.")
	}

	return jobs, nil
}

func (s *MysqlDB) GetDeadSyncers(expiredTime int64) ([]string, error) {
	row, err := s.db.Query(fmt.Sprintf("SELECT host_info FROM syncers WHERE timestamp < %d", expiredTime))
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: get orphan job info failed.")
	}
	defer row.Close()
	deadSyncers := make([]string, 0)
	for row.Next() {
		var hostInfo string
		if err := row.Scan(&hostInfo); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: scan host_info and jobs failed")
		}
		deadSyncers = append(deadSyncers, hostInfo)
	}
	return deadSyncers, nil
}

func (s *MysqlDB) getOrphanJobs(txn *sql.Tx, syncers []string, expiredTime int64, checkExpired bool) ([]string, error) {
	orphanJobs := make([]string, 0)
	for _, deadSyncer := range syncers {
		if checkExpired {
			res, err := txn.Exec("DELETE FROM syncers WHERE host_info = ? AND timestamp < ?", deadSyncer, expiredTime)
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "mysql: delete dead syncer failed, name: %s", deadSyncer)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "mysql: delete dead syncer rows affected failed, name: %s", deadSyncer)
			}
			if affected == 0 {
				continue
			}
		} else {
			if _, err := txn.Exec("DELETE FROM syncers WHERE host_info = ?", deadSyncer); err != nil {
				return nil, xerror.Wrapf(err, xerror.DB, "mysql: delete dead syncer failed, name: %s", deadSyncer)
			}
		}

		rows, err := txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", deadSyncer)
		if err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: get orphan jobs failed.")
		}

		for rows.Next() {
			var jobName string
			if err := rows.Scan(&jobName); err != nil {
				rows.Close()
				return nil, xerror.Wrapf(err, xerror.DB, "mysql: scan orphan job name failed.")
			}
			orphanJobs = append(orphanJobs, jobName)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate orphan jobs failed.")
		}
		rows.Close()
	}
	return orphanJobs, nil
}

func (s *MysqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	host_rows, err := txn.Query("SELECT host_info FROM syncers")
	if err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: get all syncers failed.")
	}
	for host_rows.Next() {
		loadInfo := LoadInfo{AddedLoad: 0}
		if err := host_rows.Scan(&loadInfo.HostInfo); err != nil {
			host_rows.Close()
			return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: scan load info failed.")
		}
		load = append(load, loadInfo)
	}
	if err := host_rows.Err(); err != nil {
		host_rows.Close()
		return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: iterate load info failed.")
	}
	host_rows.Close()

	for i := range load {
		if err := txn.QueryRow("SELECT COUNT(*) FROM jobs WHERE belong_to = ?", load[i].HostInfo).Scan(&load[i].NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: get syncer %s load failed.", load[i].HostInfo)
		}
		sumLoad += load[i].NowLoad
	}

	return load, sumLoad, nil
}

func (s *MysqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	if len(additionalJobs) == 0 {
		return nil
	}
	for _, jobName := range additionalJobs {
		if _, err := txn.Exec("UPDATE jobs SET belong_to = ?, owner_epoch = owner_epoch + 1 WHERE job_name = ?", hostInfo, jobName); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: update job belong_to failed, name: %s", jobName)
		}
	}
	now := time.Now().UnixNano()
	if _, err := txn.Exec(
		"UPDATE syncers SET timestamp = CASE WHEN timestamp >= ? THEN timestamp + 1 ELSE ? END WHERE host_info = ?",
		now, now, hostInfo,
	); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update syncer timestamp failed, host: %s", hostInfo)
	}
	return nil
}

func (s *MysqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, 0, false)
}

func (s *MysqlDB) RebalanceLoadFromDeadSyncersBefore(syncers []string, expiredTime int64) error {
	return s.rebalanceLoadFromDeadSyncers(syncers, expiredTime, true)
}

func (s *MysqlDB) rebalanceLoadFromDeadSyncers(syncers []string, expiredTime int64, checkExpired bool) error {
	if len(syncers) == 0 {
		return nil
	}

	txn, err := s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelSerializable,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: rebalance load begin txn failed")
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
				return xerror.Errorf(xerror.Normal, "mysql: rebalance slice out of range: beginIdx=%d, endIdx=%d, orphanJobs=%d",
					beginIdx, additionalLoad, len(orphanJobs))
			}
			if err = s.dispatchJobs(txn, loadList[i].HostInfo, orphanJobs[beginIdx:additionalLoad]); err != nil {
				return err
			}
			additionalLoad = beginIdx
		}
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: rebalance txn commit failed.")
	}
	committed = true

	return nil
}

func (s *MysqlDB) GetAllData() (map[string][]string, error) {
	ans := make(map[string][]string)

	jobRows, err := s.db.Query("SELECT job_name, belong_to FROM jobs")
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: get jobs data failed.")
	}
	jobData := make([]string, 0)
	for jobRows.Next() {
		var jobName string
		var belongTo string
		if err := jobRows.Scan(&jobName, &belongTo); err != nil {
			jobRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "mysql: scan jobs row failed.")
		}
		jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
	}
	ans["jobs"] = jobData
	jobRows.Close()

	syncerRows, err := s.db.Query("SELECT host_info, timestamp FROM syncers")
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: get syncers data failed.")
	}

	syncerData := make([]string, 0)
	for syncerRows.Next() {
		var hostInfo string
		var timestamp int64
		if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
			syncerRows.Close()
			return nil, xerror.Wrap(err, xerror.DB, "mysql: scan syncers row failed.")
		}
		syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
	}
	ans["syncers"] = syncerData
	syncerRows.Close()

	return ans, nil
}
