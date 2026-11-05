// Copyright 2026 PingCAP, Inc.

//go:build tidbx_testkit

package main

import "github.com/pingcap/tidb/pkg/server"

// TestKit uses TCP for setup and the protected UDS for Rust session forwards.
func init() {
	server.EnableSQLDispatcherFDHandoff()
}
