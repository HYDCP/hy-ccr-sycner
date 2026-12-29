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

	_ "github.com/lib/pq"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
)

type PostgresqlDB struct {
	db     *sql.DB
	dbName string
}

func NewPostgresqlDB(host string, port int, user string, password string, remoteDBName string) (DB, error) {
	url := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable", user, password, host, port, "postgres")
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: open %s:%d failed", host, port)
	}

	SetDBOptions(db)

	if err = initPostgresqlSchema(db, remoteDBName); err != nil {
		_ = db.Close()
		return nil, err
	}

	return &PostgresqlDB{db: db, dbName: remoteDBName}, nil
}

func initPostgresqlSchema(db *sql.DB, remoteDBName string) error {
	if _, err := db.Exec(fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", remoteDBName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: create schema %s failed", remoteDBName)
	}

	if _, err := db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.jobs (job_name VARCHAR(512) PRIMARY KEY, job_info TEXT, belong_to VARCHAR(96))", remoteDBName)); err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: create table jobs failed")
	}

	if _, err := db.Exec(fmt.Sprintf("CREATE INDEX IF NOT EXISTS idx_jobs_belong_to ON %s.jobs (belong_to)", remoteDBName)); err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: create index idx_jobs_belong_to failed")
	}

	if _, err := db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.progresses (job_name VARCHAR(512) PRIMARY KEY, progress TEXT)", remoteDBName)); err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: create table progresses failed")
	}

	if _, err := db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.syncers (host_info VARCHAR(96) PRIMARY KEY, timestamp BIGINT)", remoteDBName)); err != nil {
		return xerror.Wrap(err, xerror.DB, "postgresql: create table syncers failed")
	}

	return nil
}

func (s *PostgresqlDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info
	insertSql := fmt.Sprintf("INSERT INTO %s.jobs (job_name, job_info, belong_to) VALUES ('%s', '%s', '%s')", s.dbName, jobName, jobInfo, hostInfo)
	if _, err := s.db.Exec(insertSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

// Update Job
func (s *PostgresqlDB) UpdateJob(jobName string, jobInfo string) error {
	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.jobs WHERE job_name = '%s'", s.dbName, jobName)).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec(fmt.Sprintf("UPDATE %s.jobs SET job_info = '%s' WHERE job_name = '%s'", s.dbName, jobInfo, jobName)); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update job name %s failed", jobName)
	} else {
		return nil
	}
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
	// quoteProgress := strings.ReplaceAll(progress, "\"", "\\\"")
	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	updateSql := fmt.Sprintf("INSERT INTO %s.progresses (job_name, progress) VALUES ('%s', '%s') ON CONFLICT (job_name) DO UPDATE SET progress = EXCLUDED.progress", s.dbName, jobName, encodeProgress)
	if result, err := s.db.Exec(updateSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *PostgresqlDB) IsProgressExist(jobName string) (bool, error) {
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s.progresses WHERE job_name = '%s'", s.dbName, jobName)).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	return count > 0, nil
}

func (s *PostgresqlDB) GetProgress(jobName string) (string, error) {
	var progress string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT progress FROM %s.progresses WHERE job_name = '%s'", s.dbName, jobName)).Scan(&progress); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: query progress failed")
	}
	decodeProgress, err := base64.StdEncoding.DecodeString(progress)
	if err != nil {
		return "", xerror.Errorf(xerror.DB, "postgresql: base64 decode error")
	}

	return string(decodeProgress), nil
}

func (s *PostgresqlDB) AddSyncer(hostInfo string) error {
	timestamp := time.Now().UnixNano()
	addSql := fmt.Sprintf("INSERT INTO %s.syncers (host_info, timestamp) VALUES ('%s', %d) ON CONFLICT (host_info) DO UPDATE SET timestamp = EXCLUDED.timestamp", s.dbName, hostInfo, timestamp)
	if result, err := s.db.Exec(addSql); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *PostgresqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	nowTime := time.Now().UnixNano()
	refreshSql := fmt.Sprintf("UPDATE %s.syncers SET timestamp = %d WHERE host_info = '%s' AND timestamp = %d", s.dbName, nowTime, hostInfo, lastStamp)
	result, err := s.db.Exec(refreshSql)
	if err != nil {
		return -1, xerror.Wrapf(err, xerror.DB, "postgresql: refresh syncer failed.")
	}

	if rowNum, err := result.RowsAffected(); err != nil {
		return -1, xerror.Wrapf(err, xerror.DB, "postgresql: get RowsAffected failed.")
	} else if rowNum != 1 {
		return -1, nil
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
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: begin IMMEDIATE transaction failed.")
	}

	defer func() {
		if err != nil {
			log.Errorf("rebalance load failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow(fmt.Sprintf("SELECT timestamp FROM %s.syncers WHERE host_info = '%s'", s.dbName, hostInfo)).Scan(&timestamp); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = s.db.Query(fmt.Sprintf("SELECT job_name FROM %s.jobs WHERE belong_to = '%s'", s.dbName, hostInfo))
	if err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get job_nums failed.")
	}
	defer rows.Close()

	for rows.Next() {
		var jobName string
		if err = rows.Scan(&jobName); err != nil {
			return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan job_name failed.")
		}
		jobs = append(jobs, jobName)
	}

	if err = txn.Commit(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get jobs & stamp txn commit failed.")
	}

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

func (s *PostgresqlDB) queryOrphanJobsBatch(txn *sql.Tx, deadSyncers []string) ([]string, error) {
	query := fmt.Sprintf("SELECT job_name FROM %s.jobs WHERE belong_to IN (%s)", s.dbName, buildDollarPlaceholders(1, len(deadSyncers)))
	rows, err := txn.Query(query, stringsToAny(deadSyncers)...)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: get orphan jobs failed.")
	}
	defer rows.Close()

	jobs := make([]string, 0)
	for rows.Next() {
		var jobName string
		if err := rows.Scan(&jobName); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: scan orphan job name failed.")
		}
		jobs = append(jobs, jobName)
	}
	if err := rows.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate orphan jobs failed.")
	}
	return jobs, nil
}

func (s *PostgresqlDB) getOrphanJobs(txn *sql.Tx, syncers []string) ([]string, error) {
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

func (s *PostgresqlDB) deleteDeadSyncers(txn *sql.Tx, syncers []string) error {
	return forEachStringBatch(syncers, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("DELETE FROM %s.syncers WHERE host_info IN (%s)", s.dbName, buildDollarPlaceholders(1, len(batch)))
		if _, err := txn.Exec(query, stringsToAny(batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: delete dead syncers failed, count: %d", len(batch))
		}
		return nil
	})
}

func (s *PostgresqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	load := make(LoadSlice, 0)
	sumLoad := 0
	query := fmt.Sprintf("SELECT s.host_info, COUNT(j.belong_to) FROM %s.syncers s LEFT JOIN %s.jobs j ON j.belong_to = s.host_info GROUP BY s.host_info", s.dbName, s.dbName)
	rows, err := txn.Query(query)
	if err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: get syncers load failed.")
	}
	defer rows.Close()

	for rows.Next() {
		loadInfo := LoadInfo{AddedLoad: 0}
		if err := rows.Scan(&loadInfo.HostInfo, &loadInfo.NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: scan load info failed.")
		}
		sumLoad += loadInfo.NowLoad
		load = append(load, loadInfo)
	}
	if err := rows.Err(); err != nil {
		return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: iterate syncers load failed.")
	}

	return load, sumLoad, nil
}

func (s *PostgresqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	return forEachStringBatch(additionalJobs, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("UPDATE %s.jobs SET belong_to = $1 WHERE job_name IN (%s)", s.dbName, buildDollarPlaceholders(2, len(batch)))
		if _, err := txn.Exec(query, prependArgAndStrings(hostInfo, batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: update jobs belong_to failed, host: %s, count: %d", hostInfo, len(batch))
		}
		return nil
	})
}

func (s *PostgresqlDB) updateSyncersTimestamp(txn *sql.Tx, syncers []string, timestamp int64) error {
	return forEachStringBatch(syncers, rebalanceSQLBatchSize, func(batch []string) error {
		query := fmt.Sprintf("UPDATE %s.syncers SET timestamp = $1 WHERE host_info IN (%s)", s.dbName, buildDollarPlaceholders(2, len(batch)))
		if _, err := txn.Exec(query, prependArgAndStrings(timestamp, batch)...); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: update syncers timestamp failed, count: %d", len(batch))
		}
		return nil
	})
}

func (s *PostgresqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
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
		return xerror.Wrap(err, xerror.DB, "postgresql: rebalance load begin txn failed")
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
			return xerror.Wrap(err, xerror.DB, "postgresql: rebalance txn commit failed.")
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
			return nil, xerror.Wrap(err, xerror.DB, "postgresql: scan jobs row failed.")
		}
		jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
	}
	ans["jobs"] = jobData
	jobRows.Close()

	syncerRows, err := s.db.Query(fmt.Sprintf("SELECT * FROM %s.syncers", s.dbName))
	if err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: get jobs data failed.")
	}

	syncerData := make([]string, 0)
	for syncerRows.Next() {
		var hostInfo string
		var timestamp int64
		if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
			return nil, xerror.Wrap(err, xerror.DB, "postgresql: scan syncers row failed.")
		}
		syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
	}
	ans["syncers"] = syncerData
	syncerRows.Close()

	return ans, nil
}
