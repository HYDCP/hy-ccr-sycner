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
	return newPostgresqlDBWithDriver("postgres", url, host, port, remoteDBName)
}

func newPostgresqlDBWithDriver(driverName string, dsn string, host string, port int, remoteDBName string) (DB, error) {
	if err := validateSQLIdentifier(remoteDBName); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: invalid schema name %q", remoteDBName)
	}

	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: open %s:%d failed", host, port)
	}

	SetDBOptions(db)

	initSuccess := false
	defer func() {
		if !initSuccess {
			_ = db.Close()
		}
	}()

	if _, err := db.Exec(fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", remoteDBName)); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: create schema %s failed", remoteDBName)
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.jobs (job_name VARCHAR(512) PRIMARY KEY, job_info TEXT, belong_to VARCHAR(96))", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table jobs failed")
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.progresses (job_name VARCHAR(512) PRIMARY KEY, progress TEXT)", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table progresses failed")
	}

	if _, err = db.Exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.syncers (host_info VARCHAR(96) PRIMARY KEY, timestamp BIGINT)", remoteDBName)); err != nil {
		return nil, xerror.Wrap(err, xerror.DB, "postgresql: create table syncers failed")
	}

	initSuccess = true
	return &PostgresqlDB{db: db, dbName: remoteDBName}, nil
}

func (s *PostgresqlDB) qualifiedTable(table string) (string, error) {
	if err := validateSQLIdentifier(s.dbName); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: invalid schema name %q", s.dbName)
	}
	return fmt.Sprintf("%s.%s", s.dbName, table), nil
}

func (s *PostgresqlDB) AddJob(jobName string, jobInfo string, hostInfo string) error {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return err
	}

	// check job name exists, if exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE job_name = $1", jobsTable), jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count > 0 {
		return ErrJobExists
	}

	// insert job info
	if _, err := s.db.Exec(fmt.Sprintf("INSERT INTO %s (job_name, job_info, belong_to) VALUES ($1, $2, $3)", jobsTable), jobName, jobInfo, hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: insert job name %s failed", jobName)
	} else {
		return nil
	}
}

// Update Job
func (s *PostgresqlDB) UpdateJob(jobName string, jobInfo string) error {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return err
	}

	// check job name exists, if not exists, return error
	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE job_name = $1", jobsTable), jobName).Scan(&count); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	if count == 0 {
		return ErrJobNotExists
	}

	// update job info
	if _, err := s.db.Exec(fmt.Sprintf("UPDATE %s SET job_info = $1 WHERE job_name = $2", jobsTable), jobInfo, jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update job name %s failed", jobName)
	} else {
		return nil
	}
}

func (s *PostgresqlDB) RemoveJob(jobName string) error {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return err
	}
	progressesTable, err := s.qualifiedTable("progresses")
	if err != nil {
		return err
	}

	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  false,
	})
	if err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job begin transaction failed, name: %s", jobName)
	}

	committed := false
	defer func() {
		if !committed {
			log.Errorf("postgresql: remove job failed and rollback, name: %s, err: %v", jobName, err)
			_ = txn.Rollback()
		}
	}()

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM %s WHERE job_name = $1", jobsTable), jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job failed, name: %s", jobName)
	}

	if _, err = txn.Exec(fmt.Sprintf("DELETE FROM %s WHERE job_name = $1", progressesTable), jobName); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove progresses failed, name: %s", jobName)
	}

	if err = txn.Commit(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: remove job txn commit failed.")
	}
	committed = true

	return nil
}

func (s *PostgresqlDB) IsJobExist(jobName string) (bool, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return false, err
	}

	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE job_name = $1", jobsTable), jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	} else {
		return count > 0, nil
	}
}

func (s *PostgresqlDB) GetJobInfo(jobName string) (string, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return "", err
	}

	var jobInfo string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT job_info FROM %s WHERE job_name = $1", jobsTable), jobName).Scan(&jobInfo); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: get job failed, name: %s", jobName)
	}
	return jobInfo, nil
}

func (s *PostgresqlDB) GetJobBelong(jobName string) (string, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return "", err
	}

	var belong string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT belong_to FROM %s WHERE job_name = $1", jobsTable), jobName).Scan(&belong); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: get job belong failed, name: %s", jobName)
	}
	return belong, nil
}

func (s *PostgresqlDB) UpdateProgress(jobName string, progress string) error {
	progressesTable, err := s.qualifiedTable("progresses")
	if err != nil {
		return err
	}

	encodeProgress := base64.StdEncoding.EncodeToString([]byte(progress))
	updateSQL := fmt.Sprintf("INSERT INTO %s (job_name, progress) VALUES ($1, $2) ON CONFLICT (job_name) DO UPDATE SET progress = EXCLUDED.progress", progressesTable)
	if result, err := s.db.Exec(updateSQL, jobName, encodeProgress); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update progress get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Errorf(xerror.DB, "postgresql: update progress affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *PostgresqlDB) IsProgressExist(jobName string) (bool, error) {
	progressesTable, err := s.qualifiedTable("progresses")
	if err != nil {
		return false, err
	}

	var count int
	if err := s.db.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE job_name = $1", progressesTable), jobName).Scan(&count); err != nil {
		return false, xerror.Wrapf(err, xerror.DB, "postgresql: query job name %s failed", jobName)
	}

	return count > 0, nil
}

func (s *PostgresqlDB) GetProgress(jobName string) (string, error) {
	progressesTable, err := s.qualifiedTable("progresses")
	if err != nil {
		return "", err
	}

	var progress string
	if err := s.db.QueryRow(fmt.Sprintf("SELECT progress FROM %s WHERE job_name = $1", progressesTable), jobName).Scan(&progress); err != nil {
		return "", xerror.Wrapf(err, xerror.DB, "postgresql: query progress failed")
	}
	decodeProgress, err := base64.StdEncoding.DecodeString(progress)
	if err != nil {
		return "", xerror.Errorf(xerror.DB, "postgresql: base64 decode error")
	}

	return string(decodeProgress), nil
}

func (s *PostgresqlDB) AddSyncer(hostInfo string) error {
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return err
	}

	timestamp := time.Now().UnixNano()
	addSQL := fmt.Sprintf("INSERT INTO %s (host_info, timestamp) VALUES ($1, $2) ON CONFLICT (host_info) DO UPDATE SET timestamp = EXCLUDED.timestamp", syncersTable)
	if result, err := s.db.Exec(addSQL, hostInfo, timestamp); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer failed")
	} else if rowNum, err := result.RowsAffected(); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: add syncer get affected rows failed")
	} else if rowNum != 1 {
		return xerror.Errorf(xerror.DB, "postgresql: add syncer affected rows error, rows: %d", rowNum)
	}

	return nil
}

func (s *PostgresqlDB) RefreshSyncer(hostInfo string, lastStamp int64) (int64, error) {
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return -1, err
	}

	nowTime := time.Now().UnixNano()
	refreshSQL := fmt.Sprintf("UPDATE %s SET timestamp = $1 WHERE host_info = $2 AND timestamp = $3", syncersTable)
	result, err := s.db.Exec(refreshSQL, nowTime, hostInfo, lastStamp)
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
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return -1, nil, err
	}
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return -1, nil, err
	}

	var txn *sql.Tx
	txn, err = s.db.BeginTx(context.Background(), &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: begin IMMEDIATE transaction failed.")
	}

	committed := false
	defer func() {
		if !committed {
			log.Errorf("postgresql: get stamp and jobs failed and rollback, err: %v", err)
			_ = txn.Rollback()
		}
	}()

	var timestamp int64
	if err = txn.QueryRow(fmt.Sprintf("SELECT timestamp FROM %s WHERE host_info = $1", syncersTable), hostInfo).Scan(&timestamp); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get stamp failed.")
	}

	jobs := make([]string, 0)
	var rows *sql.Rows
	rows, err = txn.Query(fmt.Sprintf("SELECT job_name FROM %s WHERE belong_to = $1", jobsTable), hostInfo)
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
	if err = rows.Err(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate job_name rows failed.")
	}
	if err = rows.Close(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: close job_name rows failed.")
	}

	if err = txn.Commit(); err != nil {
		return -1, nil, xerror.Wrapf(err, xerror.DB, "postgresql: get jobs & stamp txn commit failed.")
	}
	committed = true

	return timestamp, jobs, nil
}

func (s *PostgresqlDB) GetJobs() ([]string, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return nil, err
	}

	jobs := make([]string, 0)
	rows, err := s.db.Query(fmt.Sprintf("SELECT job_name FROM %s", jobsTable))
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
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return nil, err
	}

	row, err := s.db.Query(fmt.Sprintf("SELECT host_info FROM %s WHERE timestamp < $1", syncersTable), expiredTime)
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
	if err := row.Err(); err != nil {
		return nil, xerror.Wrapf(err, xerror.DB, "postgresql: iterate dead syncers failed.")
	}

	return deadSyncers, nil
}

func (s *PostgresqlDB) getOrphanJobs(txn *sql.Tx, syncers []string) ([]string, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return nil, err
	}
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return nil, err
	}

	orphanJobs := make([]string, 0)
	for _, deadSyncer := range syncers {
		if err := func() error {
			rows, err := txn.Query(fmt.Sprintf("SELECT job_name FROM %s WHERE belong_to = $1", jobsTable), deadSyncer)
			if err != nil {
				return xerror.Wrapf(err, xerror.DB, "postgresql: get orphan jobs failed.")
			}
			defer rows.Close()

			for rows.Next() {
				var jobName string
				if err := rows.Scan(&jobName); err != nil {
					return xerror.Wrapf(err, xerror.DB, "postgresql: scan orphan job name failed.")
				}
				orphanJobs = append(orphanJobs, jobName)
			}
			if err := rows.Err(); err != nil {
				return xerror.Wrapf(err, xerror.DB, "postgresql: iterate orphan jobs failed.")
			}
			return nil
		}(); err != nil {
			return nil, err
		}

		if _, err := txn.Exec(fmt.Sprintf("DELETE FROM %s WHERE host_info = $1", syncersTable), deadSyncer); err != nil {
			return nil, xerror.Wrapf(err, xerror.DB, "postgresql: delete dead syncer failed, name: %s", deadSyncer)
		}
	}

	return orphanJobs, nil
}

func (s *PostgresqlDB) getLoadInfo(txn *sql.Tx) (LoadSlice, int, error) {
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return nil, -1, err
	}
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return nil, -1, err
	}

	load := make(LoadSlice, 0)
	sumLoad := 0
	if err := func() error {
		hostRows, err := txn.Query(fmt.Sprintf("SELECT host_info FROM %s", syncersTable))
		if err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: get all syncers failed.")
		}
		defer hostRows.Close()

		for hostRows.Next() {
			loadInfo := LoadInfo{AddedLoad: 0}
			if err := hostRows.Scan(&loadInfo.HostInfo); err != nil {
				return xerror.Wrapf(err, xerror.DB, "postgresql: scan load info failed.")
			}
			load = append(load, loadInfo)
		}
		if err := hostRows.Err(); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: iterate all syncers failed.")
		}
		return nil
	}(); err != nil {
		return nil, -1, err
	}

	for i := range load {
		if err := txn.QueryRow(fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE belong_to = $1", jobsTable), load[i].HostInfo).Scan(&load[i].NowLoad); err != nil {
			return nil, -1, xerror.Wrapf(err, xerror.DB, "postgresql: get syncer %s load failed.", load[i].HostInfo)
		}
		sumLoad += load[i].NowLoad
	}

	return load, sumLoad, nil
}

func (s *PostgresqlDB) dispatchJobs(txn *sql.Tx, hostInfo string, additionalJobs []string) error {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return err
	}
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return err
	}

	for _, jobName := range additionalJobs {
		if _, err := txn.Exec(fmt.Sprintf("UPDATE %s SET belong_to = $1 WHERE job_name = $2", jobsTable), hostInfo, jobName); err != nil {
			return xerror.Wrapf(err, xerror.DB, "postgresql: update job belong_to failed, name: %s", jobName)
		}
	}
	if _, err := txn.Exec(fmt.Sprintf("UPDATE %s SET timestamp = $1 WHERE host_info = $2", syncersTable), time.Now().UnixNano(), hostInfo); err != nil {
		return xerror.Wrapf(err, xerror.DB, "postgresql: update syncer timestamp failed, host: %s", hostInfo)
	}

	return nil
}

func (s *PostgresqlDB) RebalanceLoadFromDeadSyncers(syncers []string) error {
	if _, err := s.qualifiedTable("jobs"); err != nil {
		return err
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
		return xerror.Wrap(err, xerror.DB, "postgresql: rebalance txn commit failed.")
	}
	committed = true

	return nil
}

func (s *PostgresqlDB) GetAllData() (map[string][]string, error) {
	jobsTable, err := s.qualifiedTable("jobs")
	if err != nil {
		return nil, err
	}
	syncersTable, err := s.qualifiedTable("syncers")
	if err != nil {
		return nil, err
	}

	ans := make(map[string][]string)

	jobData := make([]string, 0)
	if err := func() error {
		jobRows, err := s.db.Query(fmt.Sprintf("SELECT job_name, belong_to FROM %s", jobsTable))
		if err != nil {
			return xerror.Wrap(err, xerror.DB, "postgresql: get jobs data failed.")
		}
		defer jobRows.Close()

		for jobRows.Next() {
			var jobName string
			var belongTo string
			if err := jobRows.Scan(&jobName, &belongTo); err != nil {
				return xerror.Wrap(err, xerror.DB, "postgresql: scan jobs row failed.")
			}
			jobData = append(jobData, fmt.Sprintf("%s, %s", jobName, belongTo))
		}
		if err := jobRows.Err(); err != nil {
			return xerror.Wrap(err, xerror.DB, "postgresql: iterate jobs rows failed.")
		}
		return nil
	}(); err != nil {
		return nil, err
	}
	ans["jobs"] = jobData

	syncerData := make([]string, 0)
	if err := func() error {
		syncerRows, err := s.db.Query(fmt.Sprintf("SELECT host_info, timestamp FROM %s", syncersTable))
		if err != nil {
			return xerror.Wrap(err, xerror.DB, "postgresql: get syncers data failed.")
		}
		defer syncerRows.Close()

		for syncerRows.Next() {
			var hostInfo string
			var timestamp int64
			if err := syncerRows.Scan(&hostInfo, &timestamp); err != nil {
				return xerror.Wrap(err, xerror.DB, "postgresql: scan syncers row failed.")
			}
			syncerData = append(syncerData, fmt.Sprintf("%s, %d", hostInfo, timestamp))
		}
		if err := syncerRows.Err(); err != nil {
			return xerror.Wrap(err, xerror.DB, "postgresql: iterate syncers rows failed.")
		}
		return nil
	}(); err != nil {
		return nil, err
	}
	ans["syncers"] = syncerData

	return ans, nil
}
