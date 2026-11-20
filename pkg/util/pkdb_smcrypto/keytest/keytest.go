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

// Package keytest provides an in-memory keyring Store for tests that exercise
// real key derivation and signing without PD, TiKV or a hardware card.
package keytest

import (
	"context"
	"sync"

	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto"
)

// Store is an in-memory smcrypto.Store. The zero value starts empty; the first
// PutIdentifier/PutSalt/PutKeyIfAbsent call persists a value and later calls
// return that first value, like the concurrent-create semantics of the real
// stores. Embed it to inject failures.
type Store struct {
	mu         sync.Mutex
	identifier []byte
	salt       []byte
	key        *smcrypto.Record
}

var _ smcrypto.Store = (*Store)(nil)

// Identifier returns the persisted identifier, or nil before the first PutIdentifier.
func (s *Store) Identifier(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.identifier, nil
}

// PutIdentifier persists value on the first call and returns the stored value.
func (s *Store) PutIdentifier(_ context.Context, value []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.identifier == nil {
		s.identifier = value
	}
	return s.identifier, nil
}

// Salt returns the persisted salt, or nil before the first PutSalt.
func (s *Store) Salt(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.salt, nil
}

// PutSalt persists value on the first call and returns the stored value.
func (s *Store) PutSalt(_ context.Context, value []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.salt == nil {
		s.salt = value
	}
	return s.salt, nil
}

// Key returns the persisted record, or nil before the first PutKeyIfAbsent.
func (s *Store) Key(context.Context, uint32) (*smcrypto.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.key, nil
}

// PutKeyIfAbsent persists rec on the first call and returns the stored record.
func (s *Store) PutKeyIfAbsent(_ context.Context, rec *smcrypto.Record) (*smcrypto.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.key == nil {
		s.key = rec
	}
	return s.key, nil
}
