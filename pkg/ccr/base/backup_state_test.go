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
package base

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseBackupStateActiveStates(t *testing.T) {
	activeStates := []string{
		"SNAPSHOTING",
		"UPLOAD_SNAPSHOT",
		"UPLOADING",
		"SAVE_META",
		"UPLOAD_INFO",
		"snapshoting",
		" UPLOADING ",
	}
	for _, st := range activeStates {
		parsed := ParseBackupState(st)
		require.Equal(t, BackupStateRunning, parsed, "active Doris backup state %q must parse as BackupStateRunning", st)
		require.NotEqual(t, BackupStateUnknown, parsed)
		require.Equal(t, "running", parsed.String())
	}

	require.Equal(t, BackupStatePending, ParseBackupState("PENDING"))
	require.Equal(t, BackupStateFinished, ParseBackupState("FINISHED"))
	require.Equal(t, BackupStateCancelled, ParseBackupState("CANCELLED"))
	require.Equal(t, BackupStateUnknown, ParseBackupState(""))
	require.Equal(t, BackupStateUnknown, ParseBackupState("NON_EXISTENT_STATE"))
}

func TestParseRestoreStateActiveStates(t *testing.T) {
	activeStates := []string{
		"SNAPSHOTING",
		"DOWNLOAD",
		"DOWNLOADING",
		"COMMIT",
		"COMMITING",
		"downloading",
		" COMMIT ",
	}
	for _, st := range activeStates {
		parsed := _parseRestoreState(st)
		require.Equal(t, RestoreStateRunning, parsed, "active Doris restore state %q must parse as RestoreStateRunning", st)
		require.Equal(t, "running", parsed.String())
	}

	require.Equal(t, RestoreStatePending, _parseRestoreState("PENDING"))
	require.Equal(t, RestoreStateFinished, _parseRestoreState("FINISHED"))
	require.Equal(t, RestoreStateCancelled, _parseRestoreState("CANCELLED"))
	require.Equal(t, RestoreStateUnknown, _parseRestoreState(""))
}
