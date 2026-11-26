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

package meta

import (
	"bytes"
	"crypto/rand"
	"fmt"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/codec"
)

var mSMKekSalt = []byte("SMKekSaltV1")

const mColumnEncryptionKeyPrefix = "ColumnEncryptionKey:"

// columnEncryptionKey returns a logical key; TxStructure adds mMetaPrefix and the type flag.
func columnEncryptionKey(tableID int64) []byte {
	return []byte(fmt.Sprintf("%s%d", mColumnEncryptionKeyPrefix, tableID))
}

// createColumnEncryptionKey creates a key only when the table has encrypted columns.
// Existing keys are retained across schema changes and DDL retries.
func (m *Mutator) createColumnEncryptionKey(tableInfo *model.TableInfo) error {
	if !tableInfo.HasEncryption() {
		return nil
	}
	key, err := m.txn.Get(columnEncryptionKey(tableInfo.ID))
	if err != nil || key != nil {
		return errors.Trace(err)
	}
	key = make([]byte, 32)
	if _, err = rand.Read(key); err != nil {
		return errors.Trace(err)
	}
	return m.txn.Set(columnEncryptionKey(tableInfo.ID), key)
}

// GetColumnEncryptionKey reads a table's key from its separate metadata KV.
func (m *Mutator) GetColumnEncryptionKey(tableID int64) ([]byte, error) {
	key, err := m.txn.Get(columnEncryptionKey(tableID))
	if err != nil {
		return nil, errors.Trace(err)
	}
	if len(key) != 32 {
		return nil, errors.Errorf("column encryption key for table %d is missing or invalid", tableID)
	}
	return key, nil
}

// DropColumnEncryptionKey removes the key of a dropped table.
func (m *Mutator) DropColumnEncryptionKey(tableID int64) error {
	return m.txn.Clear(columnEncryptionKey(tableID))
}

// MoveColumnEncryptionKey moves an existing key when a DDL changes the table ID.
func (m *Mutator) MoveColumnEncryptionKey(oldTableID, newTableID int64) error {
	key, err := m.txn.Get(columnEncryptionKey(oldTableID))
	if err != nil || key == nil {
		return err
	}
	if err = m.DropColumnEncryptionKey(oldTableID); err != nil {
		return err
	}
	return m.txn.Set(columnEncryptionKey(newTableID), key)
}

// IsColumnEncryptionKey identifies metadata that raw KV diagnostics must not expose.
func IsColumnEncryptionKey(encodedKey []byte) bool {
	if !bytes.HasPrefix(encodedKey, mMetaPrefix) {
		return false
	}
	_, key, err := codec.DecodeBytes(encodedKey[len(mMetaPrefix):], nil)
	return err == nil && bytes.HasPrefix(key, []byte(mColumnEncryptionKeyPrefix))
}

// GetSMKekSalt returns the salt used to derive the SM crypto key encryption
// key. A nil value means the salt has not been created yet.
func (m *Mutator) GetSMKekSalt() ([]byte, error) {
	return m.txn.Get(mSMKekSalt)
}

// SetSMKekSalt persists the SM crypto key encryption key salt. Callers must
// only write a nonempty salt when it does not exist yet.
func (m *Mutator) SetSMKekSalt(salt []byte) error {
	if len(salt) == 0 {
		return errors.New("sm crypto salt must not be empty")
	}
	return m.txn.Set(mSMKekSalt, salt)
}

// PutSMKekSaltIfAbsent stores salt when none exists and returns the value that
// is persisted afterwards.
func (m *Mutator) PutSMKekSaltIfAbsent(salt []byte) ([]byte, error) {
	existing, err := m.GetSMKekSalt()
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}
	if err = m.SetSMKekSalt(salt); err != nil {
		return nil, err
	}
	return salt, nil
}
