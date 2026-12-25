// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package ccr

import (
	"fmt"
	"strings"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/storage"
)

// The job json stored in the meta db carries the src/dest passwords. When it
// can not be decoded, the error is logged by the checker on every round, so it
// must not contain the json itself.
func TestNewJobFromJsonErrorDoesNotLeakJson(t *testing.T) {
	const secret = "s3cret-pass-do-not-log"

	cases := map[string]string{
		"truncated json": `{"name":"j1","src":{"user":"root","password":"` + secret + `"}`,
		"type mismatch":  `{"name":1,"src":{"user":"root","password":"` + secret + `"}}`,
	}

	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			job, err := NewJobFromJson(data, nil, nil)
			if err == nil {
				t.Fatalf("expected an error, got job %v", job)
			}
			for _, msg := range []string{err.Error(), fmt.Sprintf("%+v", err)} {
				if strings.Contains(msg, secret) {
					t.Fatalf("error leaks the job json: %s", msg)
				}
			}
			if !strings.Contains(err.Error(), "unmarshal job json failed") {
				t.Fatalf("error lost its context: %s", err.Error())
			}
		})
	}
}

type brokenJobDB struct {
	storage.DB
	data string
}

func (db brokenJobDB) GetJobInfo(string) (string, error) { return db.data, nil }

func TestRecoverJobJSONDiagnostics(t *testing.T) {
	const prefix = `{"name":"订单","src":{"password":"source-secret"},"dest":{"password":"dest-secret"}`
	const nested = `{"src":{"password":"source-secret","port":9030`
	for _, tc := range []struct {
		name, data string
		offset     int
		want       []string
	}{
		{"truncated", prefix, len(prefix), []string{"unexpected end of JSON input"}},
		{"invalid character", prefix + ",}", len(prefix) + 2, []string{"invalid character"}},
		{"nested type mismatch", nested + `},"dest":{"password":"dest-secret"}}`, len(nested), []string{"field=src.port", "cannot unmarshal number", "type string"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jm := NewJobManager(brokenJobDB{data: tc.data}, nil, "")
			err := jm.Recover([]string{"sync_order"})
			if err == nil {
				t.Fatal("expected recovery to fail")
			}
			for _, msg := range []string{err.Error(), fmt.Sprintf("%+v", err)} {
				for _, s := range append(tc.want, `job_name="sync_order"`, fmt.Sprintf("json_length=%d, error_offset=%d", len(tc.data), tc.offset)) {
					if !strings.Contains(msg, s) {
						t.Errorf("missing %q in %s", s, msg)
					}
				}
				for _, secret := range []string{"source-secret", "dest-secret", `"password":`} {
					if strings.Contains(msg, secret) {
						t.Fatal("job data leaked in diagnostic")
					}
				}
			}
		})
	}
}
