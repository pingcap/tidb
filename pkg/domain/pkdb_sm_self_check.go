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
	"errors"

	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
)

// smCryptoSelfCheckStore implements smcrypto.SelfCheckStore on top of
// mysql.tidb_code_integrity. It embeds the keyring store to reuse its SQL
// session helper.
type smCryptoSelfCheckStore struct {
	smCryptoKeyringStore
}

var _ smcrypto.SelfCheckStore = (*smCryptoSelfCheckStore)(nil)

func (s *smCryptoSelfCheckStore) SelfCheckBaseline(ctx context.Context, version string) (*smcrypto.SelfCheckRecord, error) {
	rows, err := s.execSQL(ctx,
		"SELECT digest, key_version, file_size FROM mysql.tidb_code_integrity WHERE version = %?",
		version)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	row := rows[0]
	return &smcrypto.SelfCheckRecord{
		Version:    version,
		Digest:     row.GetBytes(0),
		KeyVersion: uint32(row.GetUint64(1)),
		FileSize:   row.GetInt64(2),
	}, nil
}

func (s *smCryptoSelfCheckStore) PutSelfCheckBaselineIfAbsent(ctx context.Context, rec *smcrypto.SelfCheckRecord) (*smcrypto.SelfCheckRecord, error) {
	_, err := s.execSQL(ctx,
		"INSERT IGNORE INTO mysql.tidb_code_integrity (version, digest, key_version, file_size) VALUES (%?, %?, %?, %?)",
		rec.Version, rec.Digest, rec.KeyVersion, rec.FileSize)
	if err != nil {
		return nil, err
	}
	stored, err := s.SelfCheckBaseline(ctx, rec.Version)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, errors.New("sm crypto self check baseline disappeared after insert")
	}
	return stored, nil
}

// SMCryptoSelfCheck verifies the integrity of the tidb-server image at path
// against its first-run baseline in mysql.tidb_code_integrity. It is called
// during server startup before the server starts listening.
func (do *Domain) SMCryptoSelfCheck(ctx context.Context, version, path string) error {
	return smcrypto.VerifySelfIntegrity(ctx, &smCryptoSelfCheckStore{smCryptoKeyringStore{do: do}}, version, path)
}
