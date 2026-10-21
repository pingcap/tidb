// Copyright 2026 PingCAP, Inc.

package server

import (
	"context"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

// errDispatcherReadiness transfers a parsed probe to its session-free command loop.
var errDispatcherReadiness = errors.New("dispatcher readiness probe")

func (cc *clientConn) runDispatcherReadiness(ctx context.Context) error {
	// The dispatcher probe uses uncompressed packets. Do not initialize session
	// compression state for a connection that has no authenticated session.
	if cc.capability&(mysql.ClientCompress|mysql.ClientZstdCompressionAlgorithm) != 0 {
		return errors.New("compressed dispatcher readiness is unsupported")
	}
	if err := cc.writeHandshakeOK(ctx); err != nil {
		return err
	}
	for {
		data, err := cc.readPacket()
		if err != nil {
			return err
		}
		if len(data) != 1 {
			return mysql.ErrMalformPacket
		}
		switch data[0] {
		case mysql.ComPing:
			// PacketIO reserves the first four bytes for its packet header.
			if err := cc.writeHandshakeOK(ctx); err != nil {
				return err
			}
		case mysql.ComQuit:
			return nil
		default:
			return errors.Errorf("unsupported dispatcher readiness command %d", data[0])
		}
	}
}
