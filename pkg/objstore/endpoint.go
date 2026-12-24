// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objstore

import (
	"net/url"
	"regexp"

	"github.com/pingcap/tidb/pkg/objstore/endpoint"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

var azureAccountName = regexp.MustCompile(`^[a-z0-9]{3,24}$`)

// IsAllowedEndpoint uses the current global setting of the calling
// session's keyspace, including for sessions opened before SET GLOBAL.
func IsAllowedEndpoint(storage *url.URL, vars variable.GlobalVarAccessor) (bool, error) {
	additional, err := vars.GetGlobalSysVar(vardef.TiDBCloudStorageAllowedEndpoints)
	if err != nil {
		return false, err
	}
	return isAllowedEndpoint(storage, additional)
}

// An s3:// URL can select a native SDK instead of the S3 client. Check all
// provider aliases before the backend parser picks one.
func usesS3API(scheme string, values url.Values) bool {
	if scheme != "s3" {
		return false
	}
	for key, providers := range values {
		if NormalizeQueryParameterKey(key) != "provider" {
			continue
		}
		for _, provider := range providers {
			switch provider {
			case s3like.KS3SDKProvider, s3like.OSSProvider, s3like.TOSProvider:
				return false
			}
		}
	}
	return true
}

// isAllowedEndpoint checks every spelling and occurrence of endpoint before the storage
// parser selects a value. An empty endpoint selects the provider default.
// For Azure's default endpoint, it also validates supplied account names.
func isAllowedEndpoint(storage *url.URL, additional string) (bool, error) {
	values, err := ParseQuery(storage)
	if err != nil {
		return false, err
	}
	s3API := usesS3API(storage.Scheme, values)
	var hasEndpoint, hasEmptyEndpoint bool
	for key, endpoints := range values {
		if NormalizeQueryParameterKey(key) != "endpoint" {
			continue
		}
		hasEndpoint = true
		for _, raw := range endpoints {
			if raw == "" {
				hasEmptyEndpoint = true
			} else if !endpoint.IsAllowed(raw, additional, s3API) {
				return false, nil
			}
		}
	}
	if (storage.Scheme == "azure" || storage.Scheme == "azblob") && (!hasEndpoint || hasEmptyEndpoint) {
		// objstore.getAzureServiceClientBuilder (pkg/objstore/azblob.go) builds
		// https://<account-name>.blob.core.windows.net when endpoint is empty,
		// then passes that URL to the Azure SDK. Merely containing the domain
		// text is insufficient: https://example.org/docs/blob.core.windows.net
		// has that text in its path, but its hostname is example.org. Validate
		// account-name before URL construction so it cannot alter the host.
		// Check every occurrence before the backend selects a value or normalized alias.
		for key, accounts := range values {
			if NormalizeQueryParameterKey(key) != "account-name" {
				continue
			}
			for _, account := range accounts {
				if account != "" && !azureAccountName.MatchString(account) {
					return false, nil
				}
			}
		}
	}
	return true, nil
}
