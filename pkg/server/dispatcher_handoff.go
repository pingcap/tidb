// Copyright 2026 PingCAP, Inc.

package server

import (
	"os"
	"sync/atomic"
)

const (
	dispatcherTransportAttr = "tidbx_transport"
	dispatcherFDHandoffV1   = "fd_handoff_v1"
	dispatcherEngineAttr    = "tidbx_execution_engine"
	dispatcherEngineV1      = "v1"
)

var dispatcherFDHandoffEnabled atomic.Bool

// EnableSQLDispatcherFDHandoff enables command-phase TCP descriptor adoption
// for trusted SQL Dispatcher UDS connections.
func EnableSQLDispatcherFDHandoff() {
	dispatcherFDHandoffEnabled.Store(true)
}

func secureSQLDispatcherSocket(path string) error {
	if !dispatcherFDHandoffEnabled.Load() {
		return nil
	}
	return os.Chmod(path, 0o600)
}

func (cc *clientConn) wantsDispatcherFDHandoff() bool {
	return dispatcherFDHandoffEnabled.Load() &&
		cc.isUnixSocket &&
		cc.attrs[dispatcherTransportAttr] == dispatcherFDHandoffV1
}

func (cc *clientConn) isDispatcherV1Session() bool {
	return dispatcherFDHandoffEnabled.Load() &&
		(cc.isUnixSocket || cc.dispatcherControlConn != nil) &&
		cc.attrs[dispatcherTransportAttr] == dispatcherFDHandoffV1 &&
		cc.attrs[dispatcherEngineAttr] == dispatcherEngineV1
}
