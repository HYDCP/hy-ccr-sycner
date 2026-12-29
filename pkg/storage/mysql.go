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
	mysqlErrDupKeyName      = 1061
)

type MysqlDB struct {
	db     *sql.DB
	dbName string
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

	if err = initMysqlSchema(db); err != nil {
		_ = db.Close()
		return nil, err
	}

	return &MysqlDB{db: db, dbName: remoteDBName}, nil
}

func isMySQLDupKeyNameErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDupKeyName
}

func ensureMysqlJobsBelongToIndex(db *sql.DB) error {
	if _, err := db.Exec("CREATE INDEX idx_jobs_belong_to ON jobs (`belong_to`)"); err != nil && !isMySQLDupKeyNameErr(err) {
		return xerror.Wrap(err, xerror.DB, "mysql: create index idx_jobs_belong_to failed")
	}
	return nil
}

func initMysqlSchema(db *sql.DB) error {
	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS jobs (`job_name` VARCHAR(512) PRIMARY KEY, `job_info` TEXT, `belong_to` VARCHAR(96))"); err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: create table jobs failed")
	}

	if err := ensureMysqlJobsBelongToIndex(db); err != nil {
		return err
	}

	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS progresses (`job_name` VARCHAR(512) PRIMARY KEY, `progress` LONGTEXT)"); err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: create table progresses failed")
	}

	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS syncers (`host_info` VARCHAR(96) PRIMARY KEY, `timestamp` BIGINT)"); err != nil {
		return xerror.Wrap(err, xerror.DB, "mysql: create table syncers failed")
	}

	return nil
}

func (s *MysqlDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM jobs WHERE job_name = '%s'", jobName)).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info
	insertSql := fmt.Sprintf("INSERT INTO jobs (job_name, job_info, belong_to) VALUES ('%s', '%s', '%s')", jobName, jobInfo, hostInfo)
	if _, err := s.db.Exec(insertSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

// Update Job
func (s *MysqlDB) UpdateJob(jobName string, jobInfo string) error {
	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM jobs WHERE job_name = '%s'", jobName)).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec(fmt.Sprintf("UPDATE jobs SET job_info = '%s' WHERE job_name = '%s'", jobInfo, jobName)); err != nil {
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
	// quoteProgress := strings.ReplaceAll(progress, "\"", "\\\"")
	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	updateSql := fmt.Sprintf("INSERT INTO progresses (job_name, progress) VALUES ('%s', '%s') ON DUPLICATE KEY UPDATE progress = VALUES(progress)", jobName, encodeProgress)
	if result, err := s.db.Exec(updateSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Wrapf(err, xerror.DB, "mysql: update progress affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *MysqlDB) IsProgressExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM progresses WHERE job_name = '%s'", jobName)).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "mysql: query job name %s failed", jobName)
	}
	return count > 0, nil
}

func (s *MysqlDB) GetProgress(jobName string) (string, error) {
	var progress string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT progress FROM progresses WHERE job_name = '%s'", jobName)).Scan(&progress); err != nil {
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
	addSql := fmt.Sprintf("INSERT INTO syncers (host_info, timestamp) VALUES ('%s', %d) ON DUPLICATE KEY UPDATE timestamp = VALUES(timestamp)", hostInfo, timestamp)
	if result, err := s.db.Exec(addSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Wrapf(err, xerror.DB, "mysql: add syncer affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *MysqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	refreshSql := fmt.Sprintf("UPDATE syncers SET timestamp = %d WHERE host_info = '%s' AND timestamp = %d", nowTime, hostInfo, lastStamp)
	result, err := s.db.Exec(refreshSql)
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

	defer func() {
		if err != nil {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow(fmt.Sprintf("SELECT timestamp FROM syncers WHERE host_info = '%s'", hostInfo)).Scan(&timestamp); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = s.db.Query(fmt.Sprintf("SELECT job_name FROM jobs WHERE belong_to = '%s'", hostInfo))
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

	if err = txn.Commit(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "mysql: get jobs & stamp txn commit failed.")
	}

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

func (s *MysqlDB) queryOrphanJobsBatch(txn *sql.Tx, deadSyncers []string) ([]string, error) {
	query := fmt.Sprintf("SELECT job_name FROM jobs WHERE belong_to IN (%s)", buildQuestionPlaceholders(len(deadSyncers)))
	rows, err := txn.Query(query, stringsToAny(deadSyncers)...)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: get orphan jobs failed.")
	}
	defer rows.Close()

	jobs := make([]string, 0)
	for rows.Next() {
		var jobName string
		if err := rows.Scan(&jobName); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "mysql: scan orphan job name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err := rows.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "mysql: iterate orphan jobs failed.")
	}
	return jobs, nil
}

func (s *MysqlDB) getOrphanJobs(txn *sql.Tx, syncers []string) ([]string, error) {
	orphanJobs := make([]string, 0)
	err := forEachStringBatch(syncers, rebalanceSQLBatchSize, func(batch []string) error {
		jobs, err := s.queryOrphanJobsBatch(txn, batch)
		if err != nil {
			return err
		}
		orphanJobs = append(orphanJobs, jobs...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return orphanJobs, nil
}

func (s *MysqlDB) deleteDeadSyncers(txn *sql.Tx, syncers []string) error {
	return forEachStringBatch(syncers, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("DELETE FROM syncers WHERE host_info IN (%s)", buildQuestionPlaceholders(len(batch)))
		if _, err := txn.Exec(query, stringsToAny(batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: delete dead syncers failed, count: %d", len(batch))
		}
		return nil
	})
}

func (s *MysqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	rows, err := txn.Query("SELECT s.host_info, COUNT(j.belong_to) FROM syncers s LEFT JOIN jobs j ON j.belong_to = s.host_info GROUP BY s.host_info")
	if err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: get syncers load failed.")
	}
	defer rows.Close()

	for rows.Next() {
		loadInfo := LoadInfo{AddedLoad: 0}
		if err := rows.Scan(&loadInfo.HostInfo, &loadInfo.NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: scan load info failed.")
		}
		sumLoad += loadInfo.NowLoad
		load = append(load, loadInfo)
	}
	if err := rows.Err(); err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "mysql: iterate syncers load failed.")
	}

	return load, sumLoad, nil
}

func (s *MysqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	return forEachStringBatch(additionalJobs, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("UPDATE jobs SET belong_to = ? WHERE job_name IN (%s)", buildQuestionPlaceholders(len(batch)))
		if _, err := txn.Exec(query, prependArgAndStrings(hostInfo, batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: update jobs belong_to failed, host: %s, count: %d", hostInfo, len(batch))
		}
		return nil
	})
}

func (s *MysqlDB) updateSyncersTimestamp(txn *sql.Tx, syncers []string, timestamp int64) error {
	return forEachStringBatch(syncers, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("UPDATE syncers SET timestamp = ? WHERE host_info IN (%s)", buildQuestionPlaceholders(len(batch)))
		if _, err := txn.Exec(query, prependArgAndStrings(timestamp, batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "mysql: update syncers timestamp failed, count: %d", len(batch))
		}
		return nil
	})
}

func (s *MysqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	deadSyncers := dedupStrings(syncers)
	if len(deadSyncers) == 0 {
		return nil
	}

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
	orphanJobs, err = s.getOrphanJobs(txn, deadSyncers)
	if err != nil {
		return err
	}

	if err = s.deleteDeadSyncers(txn, deadSyncers); err != nil {
		return err
	}

	if len(orphanJobs) == 0 {
		if err = txn.Commit(); err != nil {
			return xerror.Wrap(err, xerror.DB, "mysql: rebalance txn commit failed.")
		}
		committed = true
		return nil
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

	updatedSyncers := make([]string, 0, len(loadList))
	for i := range loadList {
		if loadList[i].AddedLoad <= 0 {
			continue
		}
		beginIdx := additionalLoad - loadList[i].AddedLoad
		if err = s.dispatchJobs(txn, loadList[i].HostInfo, orphanJobs[beginIdx:additionalLoad]); err != nil {
			return err
		}
		updatedSyncers = append(updatedSyncers, loadList[i].HostInfo)
		additionalLoad = beginIdx
	}

	if err = s.updateSyncersTimestamp(txn, updatedSyncers, time.Now().UnixNano()); err != nil {
		return err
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
			return nil, xerror.Wrap(err, xerror.DB, "mysql: scan jobs row failed.")
		}
		jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
	}
	ans["jobs"] = jobData
	jobRows.Close()

	syncerRows, err := s.db.Query("SELECT * FROM syncers")
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "mysql: get jobs data failed.")
	}

	syncerData := make([]string, 0)
	for syncerRows.Next() {
		var hostInfo string
		var timestamp int64
		if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
			return nil, xerror.Wrap(err, xerror.DB, "mysql: scan syncers row failed.")
		}
		syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
	}
	ans["syncers"] = syncerData
	syncerRows.Close()

	return ans, nil
}
