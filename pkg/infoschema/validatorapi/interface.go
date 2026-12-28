// Copyright 2025 PingCAP, Inc.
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

package validatorapi

import (
	"time"

	"github.com/tikv/client-go/v2/txnkv/transaction"
)

// Result represents the result of info schema validation.
type Result int

const (
	// ResultSucc means schemaValidator's check is passing.
	ResultSucc Result = iota
	// ResultFail means schemaValidator's check is fail.
	ResultFail
	// ResultUnknown means schemaValidator doesn't know the check would be success or fail.
	ResultUnknown
)

// MembershipProvider reports the local server's /tidb/server/info etcd
// membership lease snapshot. When enforced is false (e.g. mockstore without
// etcd or diagnostic mode), membership gating is skipped.
type MembershipProvider interface {
	CurrentMembership() (leaseID int64, validUntil time.Time, enforced bool)
}

// Validator is the interface for checking the validity of schema version.
type Validator interface {
	// Update the schema validator, add a new item, delete the expired deltaSchemaInfos.
	// The latest schemaVer is valid within leaseGrantTime plus lease duration.
	// Add the changed table IDs to the new schema information,
	// which is produced when the oldSchemaVer is updated to the newSchemaVer.
	Update(leaseGrantTime uint64, oldSchemaVer, newSchemaVer int64, change *transaction.RelatedSchemaChange)
	// UpdateWithMembership atomically performs an optional restart, syncs the
	// membershipLeaseID epoch (monotonically advancing the restart fence on lease
	// change), and renews the schema lease under a single lock acquisition.
	UpdateWithMembership(leaseGrantTime uint64, oldSchemaVer, newSchemaVer int64, change *transaction.RelatedSchemaChange, membershipLeaseID int64, restart bool)
	// Check is it valid for a transaction to use schemaVer and related tables, at timestamp txnTS.
	Check(txnTS uint64, schemaVer int64, relatedPhysicalTableIDs []int64, needCheckSchema bool) (*transaction.RelatedSchemaChange, Result)
	// Stop stops checking the valid of transaction.
	Stop()
	// Restart restarts the schema validator after it is stopped and monotonically advances the restart fence.
	Restart(currSchemaVer int64)
	// Reset clears cached schema deltas after a full schema reload without resuming a stopped validator,
	// lowering the restart schema fence, or clearing the synced membership lease.
	Reset()
	// IsStarted indicates whether Validator is started.
	IsStarted() bool
	// IsLeaseExpired checks whether the current lease has expired
	IsLeaseExpired() bool
	// SetMembershipProvider attaches the MDL membership lease provider (/tidb/server/info).
	SetMembershipProvider(provider MembershipProvider)
}
