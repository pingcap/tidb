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

// Package endpoint matches cloud storage endpoints for IMPORT INTO and LOAD DATA.
package endpoint

import (
	"net/netip"
	"net/url"
	"regexp"
	"strings"
)

// S3 clients need explicit endpoints for GCS and OSS. Match the service
// label at a DNS boundary, including bucket-prefixed hosts. OSS uses
// oss-<region>.aliyuncs.com and <region>.oss.aliyuncs.com (dual stack).
var s3CompatibleHost = regexp.MustCompile(`(^|\.)(storage\.googleapis\.com|oss(-[a-z0-9-]+)?\.aliyuncs\.com)$`)

var domainLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

func validHostname(domain string) bool {
	if len(domain) > 253 {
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

// Normalize validates every entry, even when "*" already matches all hosts.
// An empty list adds no hosts to the S3 interoperability exceptions.
func Normalize(value string) (string, bool) {
	if value == "" {
		return "", true
	}
	patterns := strings.Split(value, ",")
	for i, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "*" {
			patterns[i] = pattern
			continue
		}
		if ip, err := netip.ParseAddr(pattern); err == nil && ip.Zone() == "" {
			patterns[i] = ip.String()
			continue
		}
		// Exact hosts can be single-label service names. Wildcards need a dotted suffix.
		domain, wildcard := strings.CutPrefix(pattern, "*.")
		if (wildcard && !strings.Contains(domain, ".")) || !validHostname(domain) {
			return "", false
		}
		patterns[i] = strings.ToLower(pattern)
	}
	return strings.Join(patterns, ","), true
}

// IsAllowed checks an explicit endpoint against the normalized global setting.
// Only S3 clients can also use GCS and OSS storage hosts by default.
// "*" matches all valid hosts. "*.example.com" excludes the apex.
func IsAllowed(raw, additional string, s3API bool) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil {
		return false
	}
	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" || ip.Is6() != strings.HasPrefix(u.Host, "[") {
			return false
		}
		host = ip.String()
	} else {
		if strings.HasPrefix(u.Host, "[") || !validHostname(host) {
			return false
		}
		host = strings.ToLower(host)
		if s3API && s3CompatibleHost.MatchString(host) {
			return true
		}
	}
	for pattern := range strings.SplitSeq(additional, ",") {
		if pattern == "*" || host == pattern || strings.HasPrefix(pattern, "*.") && strings.HasSuffix(host, pattern[1:]) {
			return true
		}
	}
	return false
}
