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
// An empty list selects just the built-in endpoints.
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
		domain := strings.TrimPrefix(pattern, "*.")
		if !strings.Contains(domain, ".") || !validHostname(domain) {
			return "", false
		}
		patterns[i] = strings.ToLower(pattern)
	}
	return strings.Join(patterns, ","), true
}

// IsAllowed matches the endpoint hostname against the built-ins and normalized
// additional hosts. "*" matches all valid hosts, including IPs and single-label
// names. "*.example.com" matches subdomains at any depth, never the apex.
func IsAllowed(raw, additional string) bool {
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
		if host == "storage.googleapis.com" {
			return true
		}
		for _, suffix := range cloudSuffixes {
			if strings.HasSuffix(host, suffix) {
				return true
			}
		}
	}
	for pattern := range strings.SplitSeq(additional, ",") {
		if pattern == "*" || host == pattern || strings.HasPrefix(pattern, "*.") && strings.HasSuffix(host, pattern[1:]) {
			return true
		}
	}
	return false
}
