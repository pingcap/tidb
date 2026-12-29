// Copyright 2022 PingCAP, Inc.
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

package infosync

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/golang/protobuf/proto"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	pd "github.com/tikv/pd/client"
	metastorage "github.com/tikv/pd/client/clients/metastorage"
	"github.com/tikv/pd/client/opt"
)

type mockResourceManagerClient struct {
	sync.RWMutex
	keyspaceID uint32
	groups     map[string]*rmpb.ResourceGroup
	eventCh    chan *metastorage.WatchResponse
}

// MockResourceManagerClient exposes the same groups through the RM and MetaStorage APIs.
type MockResourceManagerClient interface {
	pd.ResourceManagerClient
	metastorage.Client
}

// NewMockResourceManagerClient returns a mock resource manager for the given keyspace.
func NewMockResourceManagerClient(keyspaceID uint32) MockResourceManagerClient {
	mockMgr := &mockResourceManagerClient{
		keyspaceID: keyspaceID,
		groups:     make(map[string]*rmpb.ResourceGroup),
		eventCh:    make(chan *metastorage.WatchResponse, 100),
	}
	mockMgr.groups[resourcegroup.DefaultResourceGroupName] = &rmpb.ResourceGroup{
		Name: resourcegroup.DefaultResourceGroupName,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   math.MaxInt32,
					BurstLimit: -1,
				},
			},
		},
		Priority: 8,
	}
	return mockMgr
}

var _ pd.ResourceManagerClient = (*mockResourceManagerClient)(nil)

func (m *mockResourceManagerClient) ListResourceGroups(context.Context, ...pd.GetResourceGroupOption) ([]*rmpb.ResourceGroup, error) {
	m.RLock()
	defer m.RUnlock()
	groups := make([]*rmpb.ResourceGroup, 0, len(m.groups))
	for _, group := range m.groups {
		groups = append(groups, group)
	}
	return groups, nil
}

func (m *mockResourceManagerClient) GetResourceGroup(_ context.Context, name string, _ ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	m.RLock()
	defer m.RUnlock()
	group, ok := m.groups[name]
	if !ok {
		return nil, fmt.Errorf("the group %s does not exist", name)
	}
	return group, nil
}

func (m *mockResourceManagerClient) AddResourceGroup(_ context.Context, group *rmpb.ResourceGroup) (string, error) {
	m.Lock()
	defer m.Unlock()
	if _, ok := m.groups[group.Name]; ok {
		return "", fmt.Errorf("the group %s already exists", group.Name)
	}
	m.groups[group.Name] = group
	value, err := proto.Marshal(group)
	if err != nil {
		return "", err
	}
	m.eventCh <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
		Type: meta_storagepb.Event_PUT,
		Kv: &meta_storagepb.KeyValue{
			Value: value,
		}}}}

	return "Success!", nil
}

func (m *mockResourceManagerClient) ModifyResourceGroup(_ context.Context, group *rmpb.ResourceGroup) (string, error) {
	m.Lock()
	defer m.Unlock()

	m.groups[group.Name] = group
	value, err := proto.Marshal(group)
	if err != nil {
		return "", err
	}
	m.eventCh <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
		Type: meta_storagepb.Event_PUT,
		Kv: &meta_storagepb.KeyValue{
			Value: value,
		}}}}
	return "Success!", nil
}

func (m *mockResourceManagerClient) DeleteResourceGroup(_ context.Context, name string) (string, error) {
	m.Lock()
	defer m.Unlock()
	group := m.groups[name]
	delete(m.groups, name)
	value, err := proto.Marshal(group)
	if err != nil {
		return "", err
	}
	m.eventCh <- &metastorage.WatchResponse{Events: []*meta_storagepb.Event{{
		Type: meta_storagepb.Event_DELETE,
		Kv: &meta_storagepb.KeyValue{
			Value: value,
		}}}}
	return "Success!", nil
}

func (*mockResourceManagerClient) AcquireTokenBuckets(context.Context, *rmpb.TokenBucketsRequest) ([]*rmpb.TokenBucketResponse, error) {
	return nil, nil
}

func (*mockResourceManagerClient) WatchResourceGroup(context.Context, int64) (chan []*rmpb.ResourceGroup, error) {
	return nil, nil
}

func (*mockResourceManagerClient) LoadResourceGroups(context.Context) ([]*rmpb.ResourceGroup, int64, error) {
	return nil, 0, nil
}

func (m *mockResourceManagerClient) Get(_ context.Context, key []byte, _ ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	resp := &meta_storagepb.GetResponse{Header: &meta_storagepb.ResponseHeader{}}
	// Only the keyspace-specific prefix includes a trailing slash.
	prefix := strings.TrimSuffix(string(pd.GroupSettingsPathPrefixBytes(m.keyspaceID)), "/") + "/"
	name, ok := strings.CutPrefix(string(key), prefix)
	if !ok || name == "" {
		return resp, nil
	}
	m.RLock()
	defer m.RUnlock()
	group := m.groups[name]
	if group == nil {
		return resp, nil
	}
	value, err := proto.Marshal(group)
	if err != nil {
		return nil, err
	}
	resp.Kvs = []*meta_storagepb.KeyValue{{Key: key, Value: value}}
	resp.Count = 1
	return resp, nil
}

func (*mockResourceManagerClient) Put(context.Context, []byte, []byte, ...opt.MetaStorageOption) (*meta_storagepb.PutResponse, error) {
	return &meta_storagepb.PutResponse{Header: &meta_storagepb.ResponseHeader{}}, nil
}

func (m *mockResourceManagerClient) Watch(_ context.Context, key []byte, _ ...opt.MetaStorageOption) (chan *metastorage.WatchResponse, error) {
	if bytes.Equal(pd.GroupSettingsPathPrefixBytes(m.keyspaceID), key) {
		return m.eventCh, nil
	}
	return nil, nil
}
