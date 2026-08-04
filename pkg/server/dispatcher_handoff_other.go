// Copyright 2026 PingCAP, Inc.

//go:build !linux

package server

import "fmt"

func (cc *clientConn) adoptDispatcherFD() error {
	return fmt.Errorf("SQL Dispatcher fd handoff is only supported on Linux")
}
