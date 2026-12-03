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

package sdfapi

import (
	stderrors "errors"
	"fmt"
)

// SM4BlockSize is the block size of SM4 in bytes. It is defined here so every
// build, supported or not, can reason about block aligned card calls.
const SM4BlockSize = 16

// Card error encoding. The low 11 bits carry the vendor error code defined in
// fm_def.h; the upper bits carry per-call context.
const (
	cardErrorCodeMask  = 0x7ff
	cardErrKeyNotExist = 0x0a0
)

// CardError reports a nonzero return value from a vendor card API.
type CardError struct {
	Operation string
	Code      uint32
}

func (e *CardError) Error() string {
	return fmt.Sprintf("%s error, rv = %x", e.Operation, e.Code)
}

// IsKeyNotExist reports whether the card rejected the operation because no key
// is stored at the requested index.
func (e *CardError) IsKeyNotExist() bool {
	return e.Code&cardErrorCodeMask == cardErrKeyNotExist
}

// IsKeyNotExist reports whether err is a card error caused by a missing key.
func IsKeyNotExist(err error) bool {
	var cardErr *CardError
	return stderrors.As(err, &cardErr) && cardErr.IsKeyNotExist()
}
