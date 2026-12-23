// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package endpoint

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAzureAccountName(t *testing.T) {
	for _, scheme := range []string{"azure", "azblob"} {
		t.Run(scheme, func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				query   string
				allowed bool
			}{
				{"missing account", "", true},
				{"empty account", "account-name=", true},
				{"valid account", "account-name=account123", true},
				{"minimum length", "account-name=abc", true},
				{"numeric account", "account-name=123", true},
				{"maximum length", "account-name=" + strings.Repeat("a", 24), true},
				{"short account", "account-name=ab", false},
				{"long account", "account-name=" + strings.Repeat("a", 25), false},
				{"uppercase account", "account-name=Account", false},
				{"non ASCII account", "account-name=" + url.QueryEscape("账户名"), false},
				{"whitespace", "account-name=account%20name", false},
				{"punctuation", "account-name=invalid_name", false},
				{"empty endpoint", "endpoint=&account-name=invalid_name", false},
				{"valid account with empty endpoint", "endpoint=&account-name=account123", true},
				{"normalized key", "ACCOUNT_NAME=invalid_name", false},
				{"encoded key", "%61ccount-name=invalid_name", false},
				{"duplicate account", "account-name=account123&account-name=invalid_name", false},
				{"account aliases", "account-name=account123&ACCOUNT_NAME=invalid_name", false},
				{"explicit endpoint", "account-name=custom_account&endpoint=https://account.blob.core.windows.net", true},
				{"custom endpoint", "account-name=custom_account&endpoint=https://storage.example.com", true},
				{"empty endpoint alias", "account-name=invalid_name&endpoint=https://account.blob.core.windows.net&ENDPOINT=", false},
				{"empty duplicate endpoint", "account-name=invalid_name&endpoint=https://account.blob.core.windows.net&endpoint=", false},
				{"empty first endpoint", "account-name=invalid_name&endpoint=&endpoint=https://account.blob.core.windows.net", false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					storage := &url.URL{Scheme: scheme, Host: "container", Path: "/data.csv", RawQuery: tc.query}
					allowed, err := Allowed(storage, []string{"*.example.com"})
					require.NoError(t, err)
					require.Equal(t, tc.allowed, allowed)
					require.Equal(t, tc.query, storage.RawQuery)
				})
			}
		})
	}
	t.Run("other providers", func(t *testing.T) {
		storage := &url.URL{Scheme: "s3", Host: "bucket", RawQuery: "account-name=invalid_name"}
		allowed, err := Allowed(storage, nil)
		require.NoError(t, err)
		require.True(t, allowed)
	})
}
