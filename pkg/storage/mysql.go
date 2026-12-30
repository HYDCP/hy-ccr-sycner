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
	"fmt"
	"time"

	log "github.com/sirupsen/logrus"

	_ "github.com/go-sql-driver/mysql"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

const (
	defaultMaxAllowedPacket = 1024 * 1024 * 1024
)

type MysqlDB struct {
	db     *sql.DB
	dbName string
}

func NewMysqlDB(host string, port int, user string, password string, remoteDBName string) (DB, error) {
	ddlDSN := fmt.Sprintf("%s:%s@tcp(%s:%d)/?maxAllowedPacket=%d", user, password, host, port, maxAllowedPacket)
	dbDSN := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?maxAllowedPacket=%d", user, password, host, port, remoteDBName, maxAllowedPacket)
	return newMysqlDBWithDriver("mysql", ddlDSN, dbDSN, host, port, user, remoteDBName)
}

func newMysqlDBWithDriver(driverName string, ddlDSN string, dbDSN string, host string, port int, user string, remoteDBName string) (DB, error) {
	if err := validateSQLIdentifier(remoteDBName); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: invalid database name %q", remoteDBName)
	}

	dbForDDL, err := sql.Open(driverName, ddlDSN)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: open %s@tcp(%s:%d) failed", user, host, port)
	}
	defer dbForDDL.Close()

	if _, err := dbForDDL.Exec(fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", remoteDBName)); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: create database %s failed", remoteDBName)
	}
	_ = dbForDDL.Close()

	db, err := sql.Open(driverName, dbDSN)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: open mysql in db %s@tcp(%s:%d)/%s failed", user, host, port, remoteDBName)
	}

	SetDBOptions(db)

	initSuccess := false
	defer func() {
		if !initSuccess {
			_ = db.Close()
		}
	}()

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS jobs (`job_name` VARCHAR(512) PRIMARY KEY, `job_info` TEXT, `belong_to` VARCHAR(96))"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table jobs failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS progresses (`job_name` VARCHAR(512) PRIMARY KEY, `progress` LONGTEXT)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table progresses failed")
	}

	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS syncers (`host_info` VARCHAR(96) PRIMARY KEY, `timestamp` BIGINT)"); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: create table syncers failed")
	}

	initSuccess = true
	return &MysqlDB{db: db, dbName: remoteDBName}, nil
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

	// insert job info
	if _, err := s.db.Exec("INSERT INTO jobs (job_name, job_info, belong_to) VALUES (?, ?, ?)", jobName, jobInfo, hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: insert job name %s failed", jobName)
	} else {
		return nil
	}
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

	committed := false
	defer func() {
		if !committed {
			log.Errorf("mysql: remove job failed and rollback, name: %s, err: %v", jobName, err)
			_ = txn.Rollback()
		}
	}()

	if _, err = txn.Exec("DELETE FROM jobs WHERE job_name = ?", jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove job failed, name: %s", jobName)
	}

	if _, err = txn.Exec("DELETE FROM progresses WHERE job_name = ?", jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove progresses failed, name: %s", jobName)
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: remove job txn commit failed.")
	}
	committed = true

	return nil
}

func (s *MysqlDB) IsJobExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM jobs WHERE job_name = ?", jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	} else {
		return count > 0, nil
	}
}

func (s *MysqlDB) GetJobInfo(jobName string) (string, error) {
	var jobInfo string
	if err := s.db.QueryRow("SELECT job_info FROM jobs WHERE job_name = ?", jobName).Scan(&jobInfo); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "mysql: get job failed, name: %s", jobName)
	}
	return jobInfo, nil
}

func (s *MysqlDB) GetJobBelong(jobName string) (string, error) {
	var belong string
	if err := s.db.QueryRow("SELECT belong_to FROM jobs WHERE job_name = ?", jobName).Scan(&belong); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "mysql: get job belong failed, name: %s", jobName)
	}
	return belong, nil
}

func (s *MysqlDB) UpdateProgress(jobName string, progress string) error {
	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	if result, err := s.db.Exec("INSERT INTO progresses (job_name, progress) VALUES (?, ?) ON DUPLICATE KEY UPDATE progress = VALUES(progress)", jobName, encodeProgress); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress get affected rows failed")
	} else if rowNum < 0 || rowNum > 2 {
		// MySQL ON DUPLICATE KEY UPDATE returns: 1 for insert, 2 for update, 0 when values are unchanged.
		return xerror.Errorf(xerror.DB, "mysql: update progress affected rows error, rows: %d", rowNum)
	}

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
	timestamp := time.Now().UnixNano()
	if result, err := s.db.Exec("INSERT INTO syncers (host_info, timestamp) VALUES (?, ?) ON DUPLICATE KEY UPDATE timestamp = VALUES(timestamp)", hostInfo, timestamp); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer get affected rows failed")
	} else if rowNum < 0 || rowNum > 2 {
		// MySQL ON DUPLICATE KEY UPDATE returns: 1 for insert, 2 for update, 0 when values are unchanged.
		return xerror.Errorf(xerror.DB, "mysql: add syncer affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *MysqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	result, err := s.db.Exec("UPDATE syncers SET timestamp = ? WHERE host_info = ? AND timestamp = ?", nowTime, hostInfo, lastStamp)
	if err != nil {
		return -1, xerror.Wrapf(err, xerror.DB, "mysql: refresh syncer failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return -1, xerror.Wrapf(err, xerror.DB, "mysql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return -1, nil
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
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: begin IMMEDIATE transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			log.Errorf("mysql: get stamp and jobs failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow("SELECT timestamp FROM syncers WHERE host_info = ?", hostInfo).Scan(&timestamp); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", hostInfo)
	if err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: get job_nums failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err = rows.Err(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate job_name rows failed.")
	}
	if err = rows.Close(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: close job_name rows failed.")
	}

	if err = txn.Commit(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: get jobs & stamp txn commit failed.")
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
	row, err := s.db.Query("SELECT host_info FROM syncers WHERE timestamp < ?", expiredTime)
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
	if err := row.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate dead syncers failed.")
	}
	return deadSyncers, nil
}

func (s *MysqlDB) getOrphanJobs(txn *sql.Tx, syncers []string) ([]string, error) {
	orphanJobs := make([]string, 0)
	for _, deadSyncer := range syncers {
		if err := func() error {
			rows, err := txn.Query("SELECT job_name FROM jobs WHERE belong_to = ?", deadSyncer)
			if err != nil {
				return xerror.Wrapf(err, xerror.DB, "mysql: get orphan jobs failed.")
			}
			defer rows.Close()

			for rows.Next() {
				var jobName string
				if err := rows.Scan(&jobName); err != nil {
					return xerror.Wrapf(err, xerror.DB, "mysql: scan orphan job name failed.")
				}
				orphanJobs = append(orphanJobs, jobName)
			}
			if err := rows.Err(); err != nil {
				return xerror.Wrapf(err, xerror.DB, "mysql: iterate orphan jobs failed.")
			}
			return nil
		}(); err != nil {
			return nil, err
		}

		if _, err := txn.Exec("DELETE FROM syncers WHERE host_info = ?", deadSyncer); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: delete dead syncer failed, name: %s", deadSyncer)
		}
	}
	return orphanJobs, nil
}

func (s *MysqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	if err := func() error {
		hostRows, err := txn.Query("SELECT host_info FROM syncers")
		if err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: get all syncers failed.")
		}
		defer hostRows.Close()

		for hostRows.Next() {
			loadInfo := LoadInfo{AddedLoad: 0}
			if err := hostRows.Scan(&loadInfo.HostInfo); err != nil {
				return xerror.Wrapf(err, xerror.DB, "mysql: scan load info failed.")
			}
			load = append(load, loadInfo)
		}
		if err := hostRows.Err(); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: iterate all syncers failed.")
		}
		return nil
	}(); err != nil {
		return nil, -1, err
	}

	for i := range load {
		if err := txn.QueryRow("SELECT COUNT(*) FROM jobs WHERE belong_to = ?", load[i].HostInfo).Scan(&load[i].NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: get syncer %s load failed.", load[i].HostInfo)
		}
		sumLoad += load[i].NowLoad
	}

	return load, sumLoad, nil
}

func (s *MysqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	for _, jobName := range additionalJobs {
		if _, err := txn.Exec("UPDATE jobs SET belong_to = ? WHERE job_name = ?", hostInfo, jobName); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: update job belong_to failed, name: %s", jobName)
		}
	}
	if _, err := txn.Exec("UPDATE syncers SET timestamp = ? WHERE host_info = ?", time.Now().UnixNano(), hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update syncer timestamp failed, host: %s", hostInfo)
	}
	return nil
}

func (s *MysqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	var err error
	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelSerializable,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: rebalance load begin txn failed")
	}

	committed := false
	defer func() {
		if !committed {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	var orphanJobs []string
	orphanJobs, err = s.getOrphanJobs(txn, syncers)
	if err != nil {
		return err
	}

	additionalLoad := len(orphanJobs)
	var loadList LoadSlice
	var currentLoad int
	loadList, currentLoad, err = s.getLoadInfo(txn)
	if err != nil {
		return err
	}

	loadList, err = RebalanceLoad(additionalLoad, currentLoad, loadList)
	if err != nil {
		return err
	}
	for i := range loadList {
		beginIdx := additionalLoad - loadList[i].AddedLoad
		if err = s.dispatchJobs(txn, loadList[i].HostInfo, orphanJobs[beginIdx:additionalLoad]); err != nil {
			return err
		}
		additionalLoad = beginIdx
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: rebalance txn commit failed.")
	}
	committed = true

	return nil
}

func (s *MysqlDB) GetAllData() (map[string][]string, error) {
	ans := make(map[string][]string)

	jobData := make([]string, 0)
	if err := func() error {
		jobRows, err := s.db.Query("SELECT job_name, belong_to FROM jobs")
		if err != nil {
			return xerror.Wrap(err, xerror.DB, "mysql: get jobs data failed.")
		}
		defer jobRows.Close()

		for jobRows.Next() {
			var jobName string
			var belongTo string
			if err := jobRows.Scan(&jobName, &belongTo); err != nil {
				return xerror.Wrap(err, xerror.DB, "mysql: scan jobs row failed.")
			}
			jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
		}
		if err := jobRows.Err(); err != nil {
			return xerror.Wrap(err, xerror.DB, "mysql: iterate jobs rows failed.")
		}
		return nil
	}(); err != nil {
		return nil, err
	}
	ans["jobs"] = jobData

	syncerData := make([]string, 0)
	if err := func() error {
		syncerRows, err := s.db.Query("SELECT host_info, timestamp FROM syncers")
		if err != nil {
			return xerror.Wrap(err, xerror.DB, "mysql: get syncers data failed.")
		}
		defer syncerRows.Close()

		for syncerRows.Next() {
			var hostInfo string
			var timestamp int64
			if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
				return xerror.Wrap(err, xerror.DB, "mysql: scan syncers row failed.")
			}
			syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
		}
		if err := syncerRows.Err(); err != nil {
			return xerror.Wrap(err, xerror.DB, "mysql: iterate syncers rows failed.")
		}
		return nil
	}(); err != nil {
		return nil, err
	}
	ans["syncers"] = syncerData

	return ans, nil
}
