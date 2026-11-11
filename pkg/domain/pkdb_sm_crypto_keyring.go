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

package domain

import (
	"context"
	"fmt"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const smCryptoIdentifierKey = "/tidb/sm-crypto/kek-id/v1"

// smCryptoKeyringStore implements smcrypto.Store. The identifier lives in PD
// meta storage, the salt lives in TiKV meta KV and encrypted keys live in
// mysql.tidb_keyring.
type smCryptoKeyringStore struct {
	do *Domain
}

var _ smcrypto.Store = (*smCryptoKeyringStore)(nil)

func (s *smCryptoKeyringStore) Identifier(ctx context.Context) ([]byte, error) {
	cli := s.do.unprefixedEtcdCli
	if cli == nil {
		return nil, errors.New("unprefixed etcd client is unavailable")
	}
	resp, err := cli.Get(ctx, smCryptoIdentifierKey)
	if err != nil {
		return nil, err
	}
	kvs := resp.Kvs
	if len(kvs) == 0 {
		return nil, nil
	}
	if len(kvs[0].Value) == 0 {
		return nil, errors.New("sm crypto identifier is empty")
	}
	return kvs[0].Value, nil
}

func (s *smCryptoKeyringStore) PutIdentifier(ctx context.Context, value []byte) ([]byte, error) {
	if len(value) == 0 {
		return nil, errors.New("sm crypto identifier must not be empty")
	}
	// PD MetaStorage.Put is unconditional (WithPrevKV does not compare).
	// Its server uses the raw etcd key, so do not use the keyspace-prefixed
	// Domain client: that would create a different, PD-invisible identifier.
	cli := s.do.unprefixedEtcdCli
	if cli == nil {
		return nil, errors.New("unprefixed etcd client is unavailable for atomic keyring identifier creation")
	}
	key := smCryptoIdentifierKey
	resp, err := cli.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(value))).Else(clientv3.OpGet(key)).Commit()
	if err != nil {
		return nil, err
	}
	if resp.Succeeded {
		return slices.Clone(value), nil
	}
	kvs := resp.Responses[0].GetResponseRange().Kvs
	if len(kvs) == 0 {
		return nil, errors.New("sm crypto identifier disappeared after insert")
	}
	if len(kvs[0].Value) == 0 {
		return nil, errors.New("sm crypto identifier is empty")
	}
	return kvs[0].Value, nil
}

func (s *smCryptoKeyringStore) Salt(ctx context.Context) ([]byte, error) {
	var value []byte
	err := kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnMeta), s.do.Store(), true, func(_ context.Context, txn kv.Transaction) error {
		var err2 error
		value, err2 = meta.NewMutator(txn).GetSMKekSalt()
		return err2
	})
	return value, err
}

func (s *smCryptoKeyringStore) PutSalt(ctx context.Context, value []byte) ([]byte, error) {
	if len(value) == 0 {
		return nil, errors.New("sm crypto salt must not be empty")
	}
	// Conflicting optimistic writes retry the absence check, so the losing
	// writer returns the committed salt. See TestSMKeyringConcurrentSaltCreation.
	err := kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnMeta), s.do.Store(), true, func(_ context.Context, txn kv.Transaction) error {
		var err2 error
		value, err2 = meta.NewMutator(txn).PutSMKekSaltIfAbsent(value)
		return err2
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(value), nil
}

func (s *smCryptoKeyringStore) Key(ctx context.Context, version uint32) (*smcrypto.Record, error) {
	rows, err := s.execSQL(ctx,
		"SELECT version, kek_version, kek_fingerprint, iv, ciphertext, digest FROM mysql.tidb_keyring WHERE version = %?",
		version)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	row := rows[0]
	return &smcrypto.Record{
		Version:        uint32(row.GetUint64(0)),
		KEKVersion:     uint32(row.GetUint64(1)),
		KEKFingerprint: slices.Clone(row.GetBytes(2)),
		IV:             slices.Clone(row.GetBytes(3)),
		Ciphertext:     slices.Clone(row.GetBytes(4)),
		Digest:         slices.Clone(row.GetBytes(5)),
	}, nil
}

func (s *smCryptoKeyringStore) PutKeyIfAbsent(ctx context.Context, rec *smcrypto.Record) (*smcrypto.Record, error) {
	_, err := s.execSQL(ctx,
		"INSERT IGNORE INTO mysql.tidb_keyring (version, kek_version, kek_fingerprint, iv, ciphertext, digest) VALUES (%?, %?, %?, %?, %?, %?)",
		rec.Version, rec.KEKVersion, rec.KEKFingerprint, rec.IV, rec.Ciphertext, rec.Digest)
	if err != nil {
		return nil, err
	}
	stored, err := s.Key(ctx, rec.Version)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, errors.New("sm crypto keyring row disappeared after insert")
	}
	return stored, nil
}

func (s *smCryptoKeyringStore) execSQL(ctx context.Context, sql string, args ...any) ([]chunk.Row, error) {
	res, err := s.do.SysSessionPool().Get()
	if err != nil {
		return nil, err
	}
	defer s.do.SysSessionPool().Put(res)
	se, ok := res.(sessionctx.Context)
	if !ok {
		return nil, fmt.Errorf("unexpected session type %T", res)
	}
	return sqlexec.ExecSQL(kv.WithInternalSourceType(ctx, kv.InternalTxnMeta), se.GetSQLExecutor(), sql, args...)
}
