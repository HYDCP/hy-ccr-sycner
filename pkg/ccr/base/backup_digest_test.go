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
	"fmt"
	"testing"
)

// The property is appended inside PROPERTIES ("type" = "full"...) of the BACKUP of a full or partial sync.
func TestBackupDigestProperty(t *testing.T) {
	old := *backupLogicalDigest
	defer func() { *backupLogicalDigest = old }()

	*backupLogicalDigest = false
	if got := backupDigestProperty(); got != "" {
		t.Fatalf("flag off: got %q, want an empty string so the backup sql is unchanged", got)
	}
	if got := fmt.Sprintf("PROPERTIES (\"type\" = \"full\"%s)", backupDigestProperty()); got != `PROPERTIES ("type" = "full")` {
		t.Fatalf("flag off: got %s", got)
	}

	*backupLogicalDigest = true
	want := `PROPERTIES ("type" = "full", "logical_digest" = "true")`
	if got := fmt.Sprintf("PROPERTIES (\"type\" = \"full\"%s)", backupDigestProperty()); got != want {
		t.Fatalf("flag on: got %s, want %s", got, want)
	}
}
