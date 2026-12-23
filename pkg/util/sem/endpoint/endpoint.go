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

// Package endpoint defines the SEM policy for cloud storage endpoints.
package endpoint

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/pingcap/tidb/pkg/objstore"
)

// Keep the leading dot to require a subdomain and match at a DNS label boundary.
var cloudSuffixes = []string{
	".amazonaws.com", ".amazonaws.com.cn",
	".storage.googleapis.com",
	".blob.core.windows.net", ".blob.core.chinacloudapi.cn", ".blob.core.usgovcloudapi.net",
	".ksyuncs.com",
	".volces.com", ".volces.cn", ".ivolces.com", ".ivolces.cn",
	".aliyuncs.com",
	".myqcloud.com", ".tencentcos.cn",
	".myhuaweicloud.com", ".myhwclouds.com",
	".bcebos.com",
	".bytepluses.com", ".bytepluses.com.cn", ".ibytepluses.com", ".ibytepluses.com.cn",
}

var domainLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)
var azureAccountName = regexp.MustCompile(`^[a-z0-9]{3,24}$`)

func validDomain(domain string) bool {
	if len(domain) > 253 || !strings.Contains(domain, ".") {
		return false
	}
	for label := range strings.SplitSeq(domain, ".") {
		if !domainLabel.MatchString(label) {
			return false
		}
	}
	// The final label cannot be all numeric (in particular, reject IPv4).
	last := domain[strings.LastIndexByte(domain, '.')+1:]
	return strings.Trim(last, "0123456789") != ""
}

// ValidPattern accepts a leading wildcard followed by at least two DNS labels.
func ValidPattern(pattern string) bool {
	domain, ok := strings.CutPrefix(pattern, "*.")
	return ok && validDomain(domain)
}

// Allowed checks every spelling and occurrence of endpoint before the storage
// parser selects a value. An empty endpoint selects the provider default.
// For Azure's default endpoint, it also validates supplied account names.
func Allowed(storage *url.URL, additionalPatterns []string) (bool, error) {
	values, err := objstore.ParseQuery(storage)
	if err != nil {
		return false, err
	}
	var hasEndpoint, hasEmptyEndpoint bool
	for key, endpoints := range values {
		if objstore.NormalizeQueryParameterKey(key) != "endpoint" {
			continue
		}
		hasEndpoint = true
		for _, raw := range endpoints {
			if raw == "" {
				hasEmptyEndpoint = true
			} else if !allowedEndpoint(raw, additionalPatterns) {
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
			if objstore.NormalizeQueryParameterKey(key) != "account-name" {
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

func allowedEndpoint(raw string, additionalPatterns []string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || strings.HasPrefix(u.Host, "[") {
		return false
	}
	host := u.Hostname()
	if !validDomain(host) {
		return false
	}
	host = strings.ToLower(host)
	if host == "storage.googleapis.com" {
		return true
	}
	for _, suffix := range cloudSuffixes {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	for _, pattern := range additionalPatterns {
		if strings.HasSuffix(host, strings.TrimPrefix(pattern, "*")) {
			return true
		}
	}
	return false
}
