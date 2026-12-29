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
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/rpc"
	"github.com/stretchr/testify/require"
)

func TestMaxIngestConcurrencyFlagDefault(t *testing.T) {
	f := flag.Lookup("max_ingest_concurrency_per_backend")
	require.NotNil(t, f, "the -max_ingest_concurrency_per_backend flag must be registered")
	require.Equal(t, strconv.FormatInt(rpc.DefaultMaxIngestConcurrencyPerBackend, 10), f.DefValue)
}

func TestApplyMaxIngestConcurrencyPerBackend(t *testing.T) {
	require.Error(t, applyMaxIngestConcurrencyPerBackend(0))
	require.Error(t, applyMaxIngestConcurrencyPerBackend(-1))
	require.Error(t, applyMaxIngestConcurrencyPerBackend(-48))
	require.NoError(t, applyMaxIngestConcurrencyPerBackend(1))
	require.NoError(t, applyMaxIngestConcurrencyPerBackend(rpc.DefaultMaxIngestConcurrencyPerBackend))
}

func TestMaxIngestConcurrencyFromCLIAndConfigFile(t *testing.T) {
	savedSyncer := syncer
	savedLimit := rpc.FlagMaxIngestConcurrencyPerBackend
	t.Cleanup(func() {
		syncer = savedSyncer
		rpc.FlagMaxIngestConcurrencyPerBackend = savedLimit
	})

	cases := []struct {
		name      string
		cliVal    string
		configVal string // empty means no config file override
		wantErr   bool
		wantLimit int64
	}{
		{name: "cli zero rejected", cliVal: "0", wantErr: true, wantLimit: 0},
		{name: "cli negative rejected", cliVal: "-5", wantErr: true, wantLimit: -5},
		{name: "cli one accepted", cliVal: "1", wantErr: false, wantLimit: 1},
		{name: "cli default accepted", cliVal: "48", wantErr: false, wantLimit: 48},
		{name: "config zero overrides valid cli and rejected", cliVal: "48", configVal: "0", wantErr: true, wantLimit: 0},
		{name: "config negative overrides valid cli and rejected", cliVal: "48", configVal: "-10", wantErr: true, wantLimit: -10},
		{name: "config one overrides invalid cli and accepted", cliVal: "0", configVal: "1", wantErr: false, wantLimit: 1},
		{name: "config default accepted", cliVal: "1", configVal: "48", wantErr: false, wantLimit: 48},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, flag.Set("max_ingest_concurrency_per_backend", tc.cliVal))

			if tc.configVal != "" {
				syncer.Config_file = filepath.Join(t.TempDir(), "ccr.conf")
				content := "max_ingest_concurrency_per_backend=" + tc.configVal + "\n"
				require.NoError(t, os.WriteFile(syncer.Config_file, []byte(content), 0o600))
				require.NoError(t, parseConfigFile())
			}

			require.Equal(t, tc.wantLimit, rpc.FlagMaxIngestConcurrencyPerBackend)
			err := applyMaxIngestConcurrencyPerBackend(rpc.FlagMaxIngestConcurrencyPerBackend)
			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), "max_ingest_concurrency_per_backend")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
