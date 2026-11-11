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

import "github.com/pingcap/errors"

var mSMKekSalt = []byte("SMKekSaltV1")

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
