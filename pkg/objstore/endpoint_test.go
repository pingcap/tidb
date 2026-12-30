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

package objstore

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/pkg/objstore/ossstore"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/s3store"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/objstore/tosstore"
	"github.com/stretchr/testify/require"
)

type rejectEndpointTransport struct {
	t *testing.T
}

func (r rejectEndpointTransport) RoundTrip(*http.Request) (*http.Response, error) {
	r.t.Error("malformed endpoints must be rejected before HTTP requests")
	return nil, errors.New("unexpected HTTP request")
}

func TestMalformedEndpointDoesNotLeakCredentials(t *testing.T) {
	for _, tc := range []struct {
		scheme            string
		rejectDuringParse bool
	}{
		{"azure", false},
		{"gcs", false},
		{"s3", true},
		{"ks3", true},
		{"oss", true},
		{"tos", true},
	} {
		for _, endpoint := range []string{
			"https://FAKE_USER:FAKE_PASS@host/path%zz?sig=FAKE_SIGNATURE",
			"https://FAKE_USER:FAKE_PASS@host:badport/path?sig=FAKE_SIGNATURE",
			"https://FAKE_USER:FAKE_PASS@host/path\n?sig=FAKE_SIGNATURE",
		} {
			t.Run(tc.scheme+"/"+url.QueryEscape(endpoint), func(t *testing.T) {
				// Given a valid storage URL with an escaped, malformed endpoint.
				backend, err := ParseBackend(tc.scheme+"://bucket/prefix?account-name=fake&sas-token=FAKE_SAS&endpoint="+url.QueryEscape(endpoint), nil)
				if tc.rejectDuringParse {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()

					// When the parser accepts the backend, construct the real SDK-backed storage.
					_, err = New(ctx, backend, &storeapi.Options{
						NoCredentials: true,
						HTTPClient:    &http.Client{Transport: rejectEndpointTransport{t: t}},
					})
				}

				// Then no error representation can recover the endpoint credentials.
				require.Error(t, err)
				for _, output := range []string{err.Error(), fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err)} {
					for _, secret := range []string{"FAKE_USER", "FAKE_PASS", "FAKE_SIGNATURE", "FAKE_SAS"} {
						require.NotContains(t, output, secret)
					}
				}
				require.ErrorIs(t, err, berrors.ErrStorageInvalidConfig)
			})
		}
	}
}

func TestMalformedS3BackendDoesNotLeakCredentials(t *testing.T) {
	for _, provider := range []string{"", "aws", "minio", s3like.KS3SDKProvider, s3like.OSSProvider, s3like.TOSProvider} {
		for _, entry := range []string{"dispatcher", "constructor"} {
			for _, endpoint := range []string{
				"https://FAKE_USER:FAKE_PASS@host/path%zz?sig=FAKE_SIGNATURE",
				"https://FAKE_USER:FAKE_PASS@host:badport/path?sig=FAKE_SIGNATURE",
				"https://FAKE_USER:FAKE_PASS@host/path\n?sig=FAKE_SIGNATURE",
			} {
				t.Run(provider+"/"+entry+"/"+url.QueryEscape(endpoint), func(t *testing.T) {
					// Given a backend that bypasses ParseBackend's endpoint validation.
					backend := &backuppb.S3{
						Provider: provider, Endpoint: endpoint, Bucket: "bucket", Region: "us-east-1",
						AccessKey: "FAKE_ACCESS_KEY", SecretAccessKey: "FAKE_SECRET_KEY", ForcePathStyle: true,
					}
					original, err := backend.Marshal()
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					opts := &storeapi.Options{HTTPClient: &http.Client{Transport: rejectEndpointTransport{t: t}}}

					// When constructing through either public entry point.
					if entry == "dispatcher" {
						_, err = New(ctx, &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_S3{S3: backend}}, opts)
					} else if provider == s3like.KS3SDKProvider {
						_, err = s3store.NewKS3Storage(ctx, backend, opts)
					} else if provider == s3like.TOSProvider {
						_, err = tosstore.NewTOSStorage(ctx, backend, opts)
					} else if provider == s3like.OSSProvider {
						_, err = ossstore.NewOSSStorage(ctx, backend, opts)
					} else {
						_, err = s3store.NewS3Storage(ctx, backend, opts)
					}

					// Then rejection occurs before SDK errors, logs or credential mutation.
					require.Error(t, err)
					for _, output := range []string{err.Error(), fmt.Sprintf("%v", err), fmt.Sprintf("%+v", err)} {
						for _, secret := range []string{"FAKE_USER", "FAKE_PASS", "FAKE_SIGNATURE", "FAKE_ACCESS_KEY", "FAKE_SECRET_KEY"} {
							require.NotContains(t, output, secret)
						}
					}
					require.ErrorIs(t, err, berrors.ErrStorageInvalidConfig)
					after, marshalErr := backend.Marshal()
					require.NoError(t, marshalErr)
					require.Equal(t, original, after, "invalid configuration must not mutate the backend")
				})
			}
		}
	}
}

func TestKS3RequiresExplicitEndpoint(t *testing.T) {
	for _, uri := range []string{
		"ks3://bucket/prefix?region=cn-beijing-6",
		"ks3://bucket/prefix?region=cn-beijing-6&endpoint=",
		"s3://bucket/prefix?provider=ks3-sdk&region=cn-beijing-6",
		"s3://bucket/prefix?provider=ks3-sdk&region=cn-beijing-6&endpoint=",
	} {
		for _, entry := range []string{"dispatcher", "constructor"} {
			t.Run(uri+"/"+entry, func(t *testing.T) {
				backend, err := ParseBackend(uri, nil)
				require.NoError(t, err)
				require.Equal(t, s3like.KS3SDKProvider, backend.GetS3().Provider)
				original, err := backend.Marshal()
				require.NoError(t, err)
				opts := &storeapi.Options{HTTPClient: &http.Client{Transport: rejectEndpointTransport{t: t}}}
				if entry == "dispatcher" {
					_, err = New(context.Background(), backend, opts)
				} else {
					_, err = s3store.NewKS3Storage(context.Background(), backend.GetS3(), opts)
				}
				require.ErrorIs(t, err, berrors.ErrStorageInvalidConfig)
				require.ErrorContains(t, err, "KS3 endpoint is required")
				after, err := backend.Marshal()
				require.NoError(t, err)
				require.Equal(t, original, after, "invalid configuration must not mutate the backend")
			})
		}
	}
}

func TestExplicitStorageEndpoints(t *testing.T) {
	const gcs = "https://storage.googleapis.com"
	const oss = "https://oss-cn-hangzhou.aliyuncs.com"
	for _, tc := range []struct {
		uri     string
		allowed bool
	}{
		{"s3://bucket", true},
		{"s3://bucket?endpoint=", true},
		{"s3://bucket?endpoint=" + gcs, true},
		{"s3://bucket?provider=gcs&endpoint=https://bucket.storage.googleapis.com", true},
		{"s3://bucket?provider=alibaba&endpoint=" + oss, true},
		{"s3://bucket?endpoint=https://bucket.oss-cn-hangzhou-internal.aliyuncs.com", true},
		{"s3://bucket?endpoint=https://cn-hangzhou.oss.aliyuncs.com", true},
		{"s3://bucket?endpoint=https://s3.amazonaws.com", false},
		{"s3://bucket?endpoint=https://ecs.cn-hangzhou.aliyuncs.com", false},
		{"s3://bucket?endpoint=https://notoss-cn-hangzhou.aliyuncs.com", false},
		{"s3://bucket?endpoint=https://oss-cn-hangzhou.other.aliyuncs.com", false},
		{"s3://bucket?endpoint=https://notstorage.googleapis.com", false},
		{"s3://bucket?provider=gcs&endpoint=https://example.com", false},
		{"gs://bucket?endpoint=" + gcs, false},
		{"gcs://bucket?endpoint=" + gcs, false},
		{"oss://bucket?endpoint=" + oss, false},
		{"ks3://bucket?endpoint=" + gcs, false},
		{"s3://bucket?provider=oss-sdk", true},
		{"s3://bucket?provider=oss-sdk&endpoint=" + oss, false},
		{"s3://bucket?provider=gcs&PROVIDER=ks3-sdk&endpoint=" + gcs, false},
		{"s3://bucket?provider=tos-sdk&endpoint=" + gcs, false},
	} {
		t.Run(tc.uri, func(t *testing.T) {
			storage, err := url.Parse(tc.uri)
			require.NoError(t, err)
			allowed, err := isAllowedEndpoint(storage, "")
			require.NoError(t, err)
			require.Equal(t, tc.allowed, allowed)
		})
	}
}

func TestAzureAccountName(t *testing.T) {
	for _, scheme := range []string{"azure", "azblob"} {
		t.Run(scheme, func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				query   string
				allowed bool
			}{
				{"missing account", "", true},
				{"empty account", "account-name=", true},
				{"valid account", "account-name=account123", true},
				{"minimum length", "account-name=abc", true},
				{"numeric account", "account-name=123", true},
				{"maximum length", "account-name=" + strings.Repeat("a", 24), true},
				{"short account", "account-name=ab", false},
				{"long account", "account-name=" + strings.Repeat("a", 25), false},
				{"uppercase account", "account-name=Account", false},
				{"non ASCII account", "account-name=" + url.QueryEscape("账户名"), false},
				{"whitespace", "account-name=account%20name", false},
				{"punctuation", "account-name=invalid_name", false},
				{"empty endpoint", "endpoint=&account-name=invalid_name", false},
				{"valid account with empty endpoint", "endpoint=&account-name=account123", true},
				{"normalized key", "ACCOUNT_NAME=invalid_name", false},
				{"encoded key", "%61ccount-name=invalid_name", false},
				{"duplicate account", "account-name=account123&account-name=invalid_name", false},
				{"account aliases", "account-name=account123&ACCOUNT_NAME=invalid_name", false},
				{"explicit endpoint", "account-name=custom_account&endpoint=https://account.blob.core.windows.net", true},
				{"custom endpoint", "account-name=custom_account&endpoint=https://storage.example.com", true},
				{"empty endpoint alias", "account-name=invalid_name&endpoint=https://account.blob.core.windows.net&ENDPOINT=", false},
				{"empty duplicate endpoint", "account-name=invalid_name&endpoint=https://account.blob.core.windows.net&endpoint=", false},
				{"empty first endpoint", "account-name=invalid_name&endpoint=&endpoint=https://account.blob.core.windows.net", false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					storage := &url.URL{Scheme: scheme, Host: "container", Path: "/data.csv", RawQuery: tc.query}
					allowed, err := isAllowedEndpoint(storage, "account.blob.core.windows.net,*.example.com")
					require.NoError(t, err)
					require.Equal(t, tc.allowed, allowed)
					require.Equal(t, tc.query, storage.RawQuery)
				})
			}
		})
	}
	t.Run("other providers", func(t *testing.T) {
		storage := &url.URL{Scheme: "s3", Host: "bucket", RawQuery: "account-name=invalid_name"}
		allowed, err := isAllowedEndpoint(storage, "")
		require.NoError(t, err)
		require.True(t, allowed)
	})
}
