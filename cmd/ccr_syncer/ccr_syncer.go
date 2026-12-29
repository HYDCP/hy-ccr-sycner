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
package main

import (
	"bufio"
	"flag"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/avast/retry-go"
	"github.com/hashicorp/go-metrics"
	"github.com/hashicorp/go-metrics/prometheus"
	"github.com/selectdb/ccr_syncer/pkg/ccr"
	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	_ "github.com/selectdb/ccr_syncer/pkg/ccr/handle"
	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/selectdb/ccr_syncer/pkg/service"
	"github.com/selectdb/ccr_syncer/pkg/storage"
	"github.com/selectdb/ccr_syncer/pkg/utils"
	"github.com/selectdb/ccr_syncer/pkg/version"
	"github.com/selectdb/ccr_syncer/pkg/xerror"
	log "github.com/sirupsen/logrus"
)

type Syncer struct {
	Host string
	Port int

	Db_type     string
	Db_host     string
	Db_port     int
	Db_user     string
	Db_password string
	Db_name     string
	Pprof       bool
	Ppof_port   int
	Config_file string

	Backends_cache_ttl time.Duration
}

var (
	dbPath       string
	syncer       Syncer
	printVersion bool
)

const maxRetries = 5

func init() {
	flag.BoolVar(&printVersion, "version", false, "The program's version")
	flag.StringVar(&dbPath, "db_dir", "ccr.db", "sqlite3 db file")
	flag.StringVar(&syncer.Db_type, "db_type", "sqlite3", "meta db type")
	flag.StringVar(&syncer.Db_host, "db_host", "127.0.0.1", "meta db host")
	flag.IntVar(&syncer.Db_port, "db_port", 3306, "meta db port")
	flag.StringVar(&syncer.Db_user, "db_user", "root", "meta db user")
	flag.StringVar(&syncer.Db_password, "db_password", "", "meta db password")
	flag.StringVar(&syncer.Db_name, "db_name", "ccr", "meta db name")
	// default value of config_file is empty
	flag.StringVar(&syncer.Config_file, "config_file", "", "meta data configuration")

	flag.StringVar(&syncer.Host, "host", "127.0.0.1", "syncer host")
	flag.IntVar(&syncer.Port, "port", 9190, "syncer port")
	flag.IntVar(&syncer.Ppof_port, "pprof_port", 6060, "pprof port used for memory analyze")
	flag.BoolVar(&syncer.Pprof, "pprof", false, "use pprof or not")
	flag.DurationVar(&syncer.Backends_cache_ttl, "backends_cache_ttl", 0,
		"backends cache ttl, 0 means manual mode: the BE list is loaded on first use and only refreshed by "+
			"POST /invalidate_backends_cache or a restart; > 0 refreshes it from FE after this duration (e.g. 60s); negative is rejected")
}

// applyBackendsCacheTTL validates the -backends_cache_ttl flag and applies it.
func applyBackendsCacheTTL(ttl time.Duration) error {
	if err := ccr.SetBackendsCacheTTL(ttl); err != nil {
		return err
	}
	log.Infof("backends cache ttl: %v, mode: %s", ttl, ccr.DescribeBackendsCacheTTL(ttl))
	return nil
}

func parseConfigFile() error {
	file, err := os.Open(syncer.Config_file)
	if err != nil {
		return fmt.Errorf("open config file %s: %v", syncer.Config_file, err)
	}
	defer file.Close()

	// read file by line
	scanner := bufio.NewScanner(file)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if len(line) == 0 || strings.HasPrefix(line, "#") { // skip empty or comment lines
			continue
		}

		// split the line by '='
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			// Do not quote the line, it may hold a password.
			return fmt.Errorf("invalid line %d, it must be key=value", lineNo)
		}

		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if key == "config_file" { // skip config_file itself
			continue
		}

		if err := flag.Set(key, value); err != nil {
			return fmt.Errorf("set flag %s (line %d): %v", key, lineNo, err)
		}

		// Log only after the flag is set: a misspelled password key does not
		// contain "password" and would be logged in clear text.
		logValue := value
		if strings.Contains(key, "password") {
			logValue = "******"
		}
		log.Infof("force set config %s=%s", key, logValue)
	}

	return nil
}

func retryWithAttempts(fn func() error, attempts uint, delay time.Duration) error {
	return retry.Do(
		fn,
		retry.Delay(delay),
		retry.Attempts(attempts),
		retry.DelayType(retry.FixedDelay),
	)
}

type coreServices struct {
	startJobManager func() error
	initChecker     func() error
	runChecker      func() error
	startHTTP       func() error
}

// startCoreServices starts core services in deterministic order:
// 1) jobManager loop ready,
// 2) checker registers this syncer and finishes initial job recovery (synchronously with retries),
// 3) checker periodic heartbeat loop and HTTP server start serving.
// Starting HTTP after initial recovery avoids handling create/control requests before
// the syncer is registered and its existing jobs are recovered.
func startCoreServices(wg *sync.WaitGroup, services coreServices, attempts uint, delay time.Duration, onAsyncErr func(name string, err error)) error {
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := retryWithAttempts(services.startJobManager, attempts, delay); err != nil {
			onAsyncErr("job manager", err)
		}
	}()

	if err := retryWithAttempts(services.initChecker, attempts, delay); err != nil {
		return fmt.Errorf("checker init error: %w", err)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := services.runChecker(); err != nil {
			onAsyncErr("checker", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := retryWithAttempts(services.startHTTP, attempts, delay); err != nil {
			onAsyncErr("http service", err)
		}
	}()

	return nil
}

func main() {
	flag.Parse()
	if printVersion {
		fmt.Println(version.GetVersion())
		os.Exit(0)
	}

	utils.InitLog()

	// print version
	log.Infof("ccr start, version: %s", version.GetVersion())

	// Step 0: parse config file if exists
	if syncer.Config_file != "" {
		log.Infof("parse config file: %s", syncer.Config_file)
		if err := parseConfigFile(); err != nil {
			fmt.Printf("parse config file error: %v\n", err)
			fmt.Printf("Usage of: %s\n", os.Args[0])
			flag.PrintDefaults()
			log.Fatalf("parse config file error: %+v", err)
		}
	}

	if err := applyBackendsCacheTTL(syncer.Backends_cache_ttl); err != nil {
		fmt.Printf("invalid backends_cache_ttl: %v\n", err)
		log.Fatalf("invalid backends_cache_ttl: %+v", err)
	}

	// Step 1: Check db
	var db storage.DB
	var err error
	switch syncer.Db_type {
	case "sqlite3":
		if dbPath == "" {
			log.Fatal("the db_dir is empty when db_type is sqlite3")
		}
		db, err = storage.NewSQLiteDB(dbPath)
	case "mysql":
		db, err = storage.NewMysqlDB(syncer.Db_host, syncer.Db_port, syncer.Db_user, syncer.Db_password, syncer.Db_name)
	case "postgresql":
		db, err = storage.NewPostgresqlDB(syncer.Db_host, syncer.Db_port, syncer.Db_user, syncer.Db_password, syncer.Db_name)
	default:
		err = xerror.Wrap(err, xerror.Normal, "new meta db failed.")
	}
	if err != nil {
		log.Fatalf("new meta db error: %+v", err)
	}

	// Step 2: init factory
	factory := ccr.NewFactory(rpc.NewRpcFactory(), ccr.NewMetaFactory(), base.NewSpecerFactory(), ccr.DefaultThriftMetaFactory)

	// Step 3: init metrics before starting services
	sink, err := prometheus.NewPrometheusSink()
	if err != nil {
		log.Fatalf("new prometheus sink failed: %+v", err)
	}
	metrics.NewGlobal(metrics.DefaultConfig("ccr-metrics"), sink)

	// Step 4: create job manager && http service && checker
	hostInfo := fmt.Sprintf("%s:%d", syncer.Host, syncer.Port)
	jobManager := ccr.NewJobManager(db, factory, hostInfo)
	httpService := service.NewHttpServer(syncer.Host, syncer.Port, db, jobManager)
	checker := ccr.NewChecker(hostInfo, db, jobManager)

	// Step 5: start core services (jobManager -> checker init/run -> httpService)
	var wg sync.WaitGroup
	if err := startCoreServices(&wg, coreServices{
		startJobManager: jobManager.Start,
		initChecker:     checker.Init,
		runChecker:      checker.Run,
		startHTTP:       httpService.Start,
	}, maxRetries, time.Second, func(name string, err error) {
		log.Fatalf("%s start error: %+v, try %v times", name, err, maxRetries)
	}); err != nil {
		log.Fatalf("%+v, try %v times", err, maxRetries)
	}

	// Step 6: start monitor
	monitor := NewMonitor(jobManager)
	wg.Add(1)
	go func() {
		defer wg.Done()
		monitor.Start()
	}()

	// Step 7: start job collector
	jobCollector := NewJobCollector(db, hostInfo, factory, jobManager.PublishJobLagSnapshot)
	wg.Add(1)
	go func() {
		defer wg.Done()
		jobCollector.Collect()
	}()

	// Step 8: start signal mux
	// use closure to capture httpService, checker, jobManager
	signalHandler := func(signal os.Signal) bool {
		switch signal {
		case syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT:
			log.Infof("handle signal: %s", signal.String())
			// stop httpService first, denied new request
			httpService.Stop()
			checker.Stop()
			jobManager.Stop()
			monitor.Stop()
			jobCollector.Stop()
			log.Info("all service stop")
			return true
		case syscall.SIGHUP:
			log.Infof("receive signal: %s", signal.String())
			return false
		default:
			log.Infof("receive signal: %s", signal.String())
			return false
		}
	}
	signalMux := NewSignalMux(signalHandler)
	wg.Add(1)
	go func() {
		defer wg.Done()
		signalMux.Serve()
	}()

	// Step 11: start pprof
	if syncer.Pprof {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var pprof_info string = fmt.Sprintf("%s:%d", syncer.Host, syncer.Ppof_port)
			if err := http.ListenAndServe(pprof_info, nil); err != nil {
				log.Infof("start pprof failed on: %s, error : %+v", pprof_info, err)
			}
		}()
	}

	// Step 12: wait for all task done
	wg.Wait()
	log.Infof("ccr-syncer exit, host: %v, port: %v, version: %v", syncer.Port, syncer.Host, version.GetVersion())
}
