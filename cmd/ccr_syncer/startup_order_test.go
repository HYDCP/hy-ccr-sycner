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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStartCoreServicesWaitsForCheckerInitBeforeHTTP(t *testing.T) {
	var checkerInitDone atomic.Bool
	var checkerRunAfterInit atomic.Bool
	var httpStartAfterInit atomic.Bool
	var jmStarted atomic.Bool

	stopCh := make(chan struct{})
	httpStarted := make(chan struct{})
	checkerRunning := make(chan struct{})

	var wg sync.WaitGroup
	err := startCoreServices(&wg, coreServices{
		startJobManager: func() error {
			jmStarted.Store(true)
			<-stopCh
			return nil
		},
		initChecker: func() error {
			time.Sleep(20 * time.Millisecond)
			checkerInitDone.Store(true)
			return nil
		},
		runChecker: func() error {
			checkerRunAfterInit.Store(checkerInitDone.Load())
			close(checkerRunning)
			<-stopCh
			return nil
		},
		startHTTP: func() error {
			httpStartAfterInit.Store(checkerInitDone.Load())
			close(httpStarted)
			<-stopCh
			return nil
		},
	}, 2, time.Millisecond, func(name string, err error) {
		t.Errorf("unexpected async error in %s: %v", name, err)
	})
	require.NoError(t, err)

	select {
	case <-checkerRunning:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for checker.Run")
	}
	select {
	case <-httpStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for httpService.Start")
	}

	require.True(t, checkerInitDone.Load())
	require.True(t, checkerRunAfterInit.Load(), "checker.Run must start after checker.Init finishes")
	require.True(t, httpStartAfterInit.Load(), "httpService.Start must start after checker.Init finishes")

	close(stopCh)
	wg.Wait()
	require.True(t, jmStarted.Load())
}

func TestStartCoreServicesCheckerInitFailurePreventsHTTPStart(t *testing.T) {
	var initAttempts atomic.Int32
	var runCheckerCalled atomic.Bool
	var startHTTPCalled atomic.Bool

	stopCh := make(chan struct{})
	var wg sync.WaitGroup

	err := startCoreServices(&wg, coreServices{
		startJobManager: func() error {
			<-stopCh
			return nil
		},
		initChecker: func() error {
			initAttempts.Add(1)
			return errors.New("meta db unavailable")
		},
		runChecker: func() error {
			runCheckerCalled.Store(true)
			return nil
		},
		startHTTP: func() error {
			startHTTPCalled.Store(true)
			return nil
		},
	}, 3, time.Millisecond, func(name string, err error) {
		t.Errorf("unexpected async error in %s: %v", name, err)
	})

	require.Error(t, err)
	require.Contains(t, err.Error(), "checker init error")
	require.Equal(t, int32(3), initAttempts.Load())
	require.False(t, runCheckerCalled.Load(), "checker.Run must not start if checker.Init fails")
	require.False(t, startHTTPCalled.Load(), "httpService.Start must not start if checker.Init fails")

	close(stopCh)
	wg.Wait()
}
