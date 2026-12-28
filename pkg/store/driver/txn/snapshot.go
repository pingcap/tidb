// Copyright 2021 PingCAP, Inc.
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

package txn

import (
	"context"
	"time"
	"unsafe"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/pkg/kv"
	derr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/store/driver/options"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/txnkv/txnutil"
)

type tikvSnapshot struct {
	*txnsnapshot.KVSnapshot
	// customRetrievers stores all custom retrievers, it is sorted
	interceptor kv.SnapshotInterceptor
}

// NewSnapshot creates a kv.Snapshot with txnsnapshot.KVSnapshot.
func NewSnapshot(snapshot *txnsnapshot.KVSnapshot) kv.Snapshot {
	return &tikvSnapshot{snapshot, nil}
}

// BatchGet gets all the keys' value from kv-server and returns a map contains key/value pairs.
// The map will not contain nonexistent keys.
func (s *tikvSnapshot) BatchGet(ctx context.Context, keys []kv.Key, options ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	if s.interceptor != nil {
		return s.interceptor.OnBatchGet(ctx, NewSnapshot(s.KVSnapshot), keys, options...)
	}
	data, err := s.KVSnapshot.BatchGet(ctx, toTiKVKeys(keys), options...)
	return data, extractKeyErr(err)
}

// Get gets the value for key k from snapshot.
func (s *tikvSnapshot) Get(ctx context.Context, k kv.Key, options ...kv.GetOption) (kv.ValueEntry, error) {
	if s.interceptor != nil {
		return s.interceptor.OnGet(ctx, NewSnapshot(s.KVSnapshot), k, options...)
	}

	data, err := s.KVSnapshot.Get(ctx, k, options...)
	return data, extractKeyErr(err)
}

// Iter return a list of key-value pair after `k`.
func (s *tikvSnapshot) Iter(k kv.Key, upperBound kv.Key) (kv.Iterator, error) {
	if s.interceptor != nil {
		return s.interceptor.OnIter(NewSnapshot(s.KVSnapshot), k, upperBound)
	}

	scanner, err := s.KVSnapshot.Iter(k, upperBound)
	if err != nil {
		return nil, derr.ToTiDBErr(err)
	}
	return &tikvScanner{scanner.(*txnsnapshot.Scanner)}, err
}

// IterReverse creates a reversed Iterator positioned on the first entry which key is less than k.
func (s *tikvSnapshot) IterReverse(k kv.Key, lowerBound kv.Key) (kv.Iterator, error) {
	if s.interceptor != nil {
		return s.interceptor.OnIterReverse(NewSnapshot(s.KVSnapshot), k, lowerBound)
	}

	scanner, err := s.KVSnapshot.IterReverse(k, lowerBound)
	if err != nil {
		return nil, derr.ToTiDBErr(err)
	}
	return &tikvScanner{scanner.(*txnsnapshot.Scanner)}, err
}

// SetSessionOptions applies common session-derived options in one typed call without interface boxing.
func (s *tikvSnapshot) SetSessionOptions(readReplicaScope string, taskID uint64, readTimeoutMS uint64, resourceGroupName, explicitReqSourceType string) {
	s.KVSnapshot.SetReadReplicaScope(readReplicaScope)
	s.KVSnapshot.SetTaskID(taskID)
	s.KVSnapshot.SetKVReadTimeout(time.Duration(readTimeoutMS * uint64(time.Millisecond)))
	s.KVSnapshot.SetResourceGroupName(resourceGroupName)
	s.KVSnapshot.SetExplicitRequestSourceType(explicitReqSourceType)
}

func (s *tikvSnapshot) SetOption(opt int, val any) {
	switch opt {
	case kv.IsolationLevel:
		level := getTiKVIsolationLevel(val.(kv.IsoLevel))
		s.KVSnapshot.SetIsolationLevel(level)
	case kv.Priority:
		s.KVSnapshot.SetPriority(getTiKVPriority(val.(int)))
	case kv.NotFillCache:
		s.KVSnapshot.SetNotFillCache(val.(bool))
	case kv.SnapshotTS:
		s.KVSnapshot.SetSnapshotTS(val.(uint64))
	case kv.ReplicaRead:
		t := options.GetTiKVReplicaReadType(val.(kv.ReplicaReadType))
		s.KVSnapshot.SetReplicaRead(t)
	case kv.SampleStep:
		s.KVSnapshot.SetSampleStep(val.(uint32))
	case kv.TaskID:
		s.KVSnapshot.SetTaskID(val.(uint64))
	case kv.CollectRuntimeStats:
		if val == nil {
			s.KVSnapshot.SetRuntimeStats(nil)
		} else {
			s.KVSnapshot.SetRuntimeStats(val.(*txnsnapshot.SnapshotRuntimeStats))
		}
	case kv.IsStalenessReadOnly:
		s.KVSnapshot.SetIsStalenessReadOnly(val.(bool))
	case kv.MatchStoreLabels:
		s.KVSnapshot.SetMatchStoreLabels(val.([]*metapb.StoreLabel))
	case kv.ResourceGroupTag:
		s.KVSnapshot.SetResourceGroupTag(val.([]byte))
	case kv.ResourceGroupTagger:
		switch tagger := val.(type) {
		case tikvrpc.ResourceGroupTagger:
			s.KVSnapshot.SetResourceGroupTagger(tagger)
		case *kv.ResourceGroupTagBuilder:
			s.KVSnapshot.SetResourceGroupTagger(tagger.BuildProtoTagger())
		}
	case kv.ReadReplicaScope:
		s.KVSnapshot.SetReadReplicaScope(val.(string))
	case kv.SnapInterceptor:
		s.interceptor = val.(kv.SnapshotInterceptor)
	case kv.RPCInterceptor:
		s.KVSnapshot.AddRPCInterceptor(val.(interceptor.RPCInterceptor))
	case kv.RequestSourceInternal:
		s.KVSnapshot.SetRequestSourceInternal(val.(bool))
	case kv.RequestSourceType:
		s.KVSnapshot.SetRequestSourceType(val.(string))
	case kv.ExplicitRequestSourceType:
		s.KVSnapshot.SetExplicitRequestSourceType(val.(string))
	case kv.ReplicaReadAdjuster:
		s.KVSnapshot.SetReplicaReadAdjuster(val.(txnkv.ReplicaReadAdjuster))
	case kv.ScanBatchSize:
		size := val.(int)
		if size > 0 {
			s.KVSnapshot.SetScanBatchSize(size)
		}
	case kv.WriteResourceContext:
		options := val.(kv.WriteResourceOptions)
		s.KVSnapshot.SetResourceControlContextProvider(options.Provider)
		s.KVSnapshot.SetScanContext(options.ScanContext)
	case kv.ResourceGroupName:
		s.KVSnapshot.SetResourceGroupName(val.(string))
	case kv.LoadBasedReplicaReadThreshold:
		s.KVSnapshot.SetLoadBasedReplicaReadThreshold(val.(time.Duration))
	case kv.TiKVClientReadTimeout:
		s.KVSnapshot.SetKVReadTimeout(time.Duration(val.(uint64) * uint64(time.Millisecond)))
	}
}

func toTiKVKeys(keys []kv.Key) [][]byte {
	bytesKeys := *(*[][]byte)(unsafe.Pointer(&keys))
	return bytesKeys
}

func getTiKVIsolationLevel(level kv.IsoLevel) txnsnapshot.IsoLevel {
	switch level {
	case kv.SI:
		return txnsnapshot.SI
	case kv.RC:
		return txnsnapshot.RC
	case kv.RCCheckTS:
		return txnsnapshot.RCCheckTS
	default:
		return txnsnapshot.SI
	}
}

func getTiKVPriority(pri int) txnutil.Priority {
	switch pri {
	case kv.PriorityHigh:
		return txnutil.PriorityHigh
	case kv.PriorityLow:
		return txnutil.PriorityLow
	default:
		return txnutil.PriorityNormal
	}
}
