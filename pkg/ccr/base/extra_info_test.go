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
package base_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/selectdb/ccr_syncer/pkg/ccr/base"
	"github.com/stretchr/testify/require"
)

func TestExtraInfoFormatMasksTokenAndPreservesJSON(t *testing.T) {
	const secretToken = "MASTER_SECRET_TOKEN_XYZ"
	info := base.ExtraInfo{
		BeNetworkMap: map[int64]base.NetworkAddr{
			1001: {Ip: "10.0.0.10", Port: 8040},
		},
		Token: secretToken,
	}

	args := map[string]any{
		"value":   info,
		"pointer": &info,
		"struct":  struct{ Extra base.ExtraInfo }{Extra: info},
		"map":     map[string]any{"extra_info": &info},
	}
	for name, arg := range args {
		for _, verb := range []string{"%s", "%v", "%+v"} {
			out := fmt.Sprintf(verb, arg)
			require.NotContains(t, out, secretToken, "%s of ExtraInfo %s: %s", verb, name, out)
			require.Contains(t, out, "Token:******", "%s of ExtraInfo %s: %s", verb, name, out)
			require.Contains(t, out, "10.0.0.10", "%s of ExtraInfo %s: %s", verb, name, out)
		}
	}

	// Empty token stays empty rather than masked.
	empty := base.ExtraInfo{BeNetworkMap: map[int64]base.NetworkAddr{}}
	require.Equal(t, "{BeNetworkMap:map[] Token:}", fmt.Sprintf("%v", empty))

	// Typed nil pointer must format safely without panicking.
	var nilInfo *base.ExtraInfo
	require.NotPanics(t, func() {
		require.Equal(t, "<nil>", fmt.Sprintf("%v", nilInfo))
	})

	// JSON serialization must preserve the actual token for RPC payload.
	raw, err := json.Marshal(&info)
	require.NoError(t, err)
	var decoded base.ExtraInfo
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, secretToken, decoded.Token)
	require.Equal(t, info.BeNetworkMap, decoded.BeNetworkMap)
}
