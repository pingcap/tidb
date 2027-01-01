// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package s3store

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	ks3aws "github.com/ks3sdklib/aws-sdk-go/aws"
	"github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/objstore/ossstore/ecsmeta"
	"github.com/pingcap/tidb/pkg/objstore/recording"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/s3store/mock"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestAliyunEndpointPrefersAWSCredentialChain(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "aws-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "aws-session-token")

	backend := &backup.S3{
		Bucket:   "bucket",
		Endpoint: "https://oss-cn-hangzhou.aliyuncs.com",
		Provider: "alibaba",
	}
	storage, err := NewS3Storage(context.Background(), backend, &storeapi.Options{SendCredentials: true})
	require.NoError(t, err)
	t.Cleanup(storage.Close)
	require.Equal(t, "aws-access-key", backend.AccessKey)
	require.Equal(t, "aws-secret-key", backend.SecretAccessKey)
	require.Equal(t, "aws-session-token", backend.SessionToken)
}

func TestOssRAMCredentialsProvider(t *testing.T) {
	t.Run("warn on failure without logging credentials", func(t *testing.T) {
		core, logs := observer.New(zap.WarnLevel)
		t.Cleanup(log.ReplaceGlobals(zap.New(core), &log.ZapProperties{}))

		for _, tc := range []struct {
			err    error
			reason string
		}{
			{fmt.Errorf("test-secret: %w", context.DeadlineExceeded), "timeout"},
			{fmt.Errorf("test-secret: %w", context.Canceled), "canceled"},
			{fmt.Errorf("metadata failure: test-secret"), "metadata request failed"},
		} {
			provider := &ossRAMCredentialsProvider{fetch: func(context.Context) (ecsmeta.Credentials, error) {
				return ecsmeta.Credentials{}, tc.err
			}}
			_, err := provider.Retrieve(t.Context())
			require.ErrorIs(t, err, tc.err)
			entries := logs.TakeAll()
			require.Len(t, entries, 1)
			require.Equal(t, zap.WarnLevel, entries[0].Level)
			require.Equal(t, "failed to get aliyun ram credential", entries[0].Message)
			require.Equal(t, tc.reason, entries[0].ContextMap()["reason"])
			require.NotContains(t, fmt.Sprint(entries[0].ContextMap()), "test-secret")
		}
	})

	var fetches atomic.Int32
	fetch := func(context.Context) (ecsmeta.Credentials, error) {
		n := fetches.Add(1)
		expiry := time.Date(2099, time.January, 2, 3, 4, 5, 0, time.UTC)
		if n == 1 {
			expiry = time.Unix(1, 0)
		}
		return ecsmeta.Credentials{
			AccessKeyID:     fmt.Sprintf("ram-key-%d", n),
			AccessKeySecret: "ram-secret-key",
			SecurityToken:   "ram-session-token",
			Expiration:      expiry,
		}, nil
	}
	var awsUnavailable atomic.Bool
	cache := aws.NewCredentialsCache(&fallbackCredentialsProvider{
		primary: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			if !awsUnavailable.Load() {
				return aws.Credentials{AccessKeyID: "aws-key", SecretAccessKey: "aws-secret"}, nil
			}
			return aws.Credentials{}, fmt.Errorf("no AWS credentials")
		}),
		fallback: &ossRAMCredentialsProvider{fetch: fetch},
	})
	primary, err := cache.Retrieve(t.Context())
	require.NoError(t, err)
	require.Equal(t, "aws-key", primary.AccessKeyID)
	require.Zero(t, fetches.Load())

	awsUnavailable.Store(true)
	cache.Invalidate()
	first, err := cache.Retrieve(t.Context())
	require.NoError(t, err)
	require.Equal(t, "ram-key-1", first.AccessKeyID)
	require.True(t, first.Expired())

	refreshed, err := cache.Retrieve(t.Context())
	require.NoError(t, err)
	require.Equal(t, "ram-key-2", refreshed.AccessKeyID)
	require.Equal(t, "ram-secret-key", refreshed.SecretAccessKey)
	require.Equal(t, "ram-session-token", refreshed.SessionToken)
	require.True(t, refreshed.CanExpire)
	require.Equal(t, time.Date(2099, time.January, 2, 3, 4, 5, 0, time.UTC), refreshed.Expires)
	cached, err := cache.Retrieve(t.Context())
	require.NoError(t, err)
	require.Equal(t, refreshed, cached)
	require.EqualValues(t, 2, fetches.Load())
}

func TestFallbackCredentialsProvider(t *testing.T) {
	t.Run("real AWS default chain fails without credential sources", func(t *testing.T) {
		for _, name := range []string{
			"AWS_ACCESS_KEY_ID",
			"AWS_ACCESS_KEY",
			"AWS_SECRET_ACCESS_KEY",
			"AWS_SECRET_KEY",
			"AWS_SESSION_TOKEN",
			"AWS_PROFILE",
			"AWS_DEFAULT_PROFILE",
			"AWS_WEB_IDENTITY_TOKEN_FILE",
			"AWS_ROLE_ARN",
			"AWS_ROLE_SESSION_NAME",
			"AWS_CONTAINER_CREDENTIALS_FULL_URI",
			"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
			"AWS_CONTAINER_AUTHORIZATION_TOKEN",
			"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
		} {
			t.Setenv(name, "")
		}
		emptyConfigDir := t.TempDir()
		t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(emptyConfigDir, "credentials"))
		t.Setenv("AWS_CONFIG_FILE", filepath.Join(emptyConfigDir, "config"))
		t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

		cfg, err := awsconfig.LoadDefaultConfig(context.Background())
		require.NoError(t, err)
		_, err = cfg.Credentials.Retrieve(context.Background())
		require.Error(t, err)
	})

	primaryErr := fmt.Errorf("primary credentials unavailable")
	for _, test := range []struct {
		name                  string
		primaryErr            error
		expectedAccessKey     string
		expectedFallbackCalls int
	}{
		{
			name:                  "primary credentials take priority",
			expectedAccessKey:     "primary-access-key",
			expectedFallbackCalls: 0,
		},
		{
			name:                  "fallback after primary failure",
			primaryErr:            primaryErr,
			expectedAccessKey:     "fallback-access-key",
			expectedFallbackCalls: 1,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			fallbackCalls := 0
			provider := &fallbackCredentialsProvider{
				primary: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
					return aws.Credentials{AccessKeyID: "primary-access-key", SecretAccessKey: "primary-secret-key"}, test.primaryErr
				}),
				fallback: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
					fallbackCalls++
					return aws.Credentials{AccessKeyID: "fallback-access-key", SecretAccessKey: "fallback-secret-key"}, nil
				}),
			}
			cred, err := provider.Retrieve(context.Background())
			require.NoError(t, err)
			require.Equal(t, test.expectedAccessKey, cred.AccessKeyID)
			require.Equal(t, test.expectedFallbackCalls, fallbackCalls)
		})
	}
}

type Suite struct {
	Controller *gomock.Controller
	MockS3     *mock.MockS3API
	Storage    *s3like.Storage
}

func CreateS3Suite(t *testing.T) *Suite {
	return CreateS3SuiteWithRec(t, nil)
}

func CreateS3SuiteWithRec(t *testing.T, accessRec *recording.AccessStats) *Suite {
	s := new(Suite)
	s.Controller = gomock.NewController(t)
	s.MockS3 = mock.NewMockS3API(s.Controller)
	s.Storage = NewS3StorageForTest(
		s.MockS3,
		&backup.S3{
			Region:       "us-west-2",
			Bucket:       "bucket",
			Prefix:       "prefix/",
			Acl:          "acl",
			Sse:          "sse",
			StorageClass: "sc",
		},
		accessRec,
	)

	t.Cleanup(func() {
		s.Controller.Finish()
	})

	return s
}

func (s *Suite) ExpectedCalls(t *testing.T, data []byte, startOffsets []int, newReader func(data []byte, offset int) io.ReadCloser) {
	var lastCall *gomock.Call
	for _, offset := range startOffsets {
		thisOffset := offset
		thisCall := s.MockS3.EXPECT().
			GetObject(gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
				if thisOffset > 0 {
					require.Equal(t, fmt.Sprintf("bytes=%d-", thisOffset), aws.ToString(input.Range))
				} else {
					require.Equal(t, (*string)(nil), input.Range)
				}
				var response *s3.GetObjectOutput
				if thisOffset > 0 {
					response = &s3.GetObjectOutput{
						Body:         newReader(data, thisOffset),
						ContentRange: aws.String(fmt.Sprintf("bytes %d-%d/%d", thisOffset, len(data)-1, len(data))),
					}
				} else {
					response = &s3.GetObjectOutput{
						Body:          newReader(data, thisOffset),
						ContentLength: aws.Int64(int64(len(data))),
					}
				}
				return response, nil
			})
		if lastCall != nil {
			thisCall = thisCall.After(lastCall)
		}
		lastCall = thisCall
	}
}

type closeTrackingReader struct {
	io.Reader
	closeCount int
	closeErr   error
}

func (r *closeTrackingReader) Close() error {
	r.closeCount++
	return r.closeErr
}

func TestOpenResponseBodyOwnership(t *testing.T) {
	originalKS3HTTPClient := ks3aws.DefaultConfig.HTTPClient
	rangeOption := &storeapi.ReaderOption{StartOffset: aws.Int64(1), EndOffset: aws.Int64(4)}
	for _, provider := range []string{"s3", "ks3"} {
		t.Run(provider, func(t *testing.T) {
			for _, tc := range []struct {
				name          string
				contentLength *int64
				contentRange  *string
				option        *storeapi.ReaderOption
				data          string
				errMsg        string
			}{
				{
					name:   "missing content length",
					errMsg: "The S3 object has no content length",
				},
				{
					name:   "missing content range",
					option: rangeOption,
					errMsg: "ContentRange is empty",
				},
				{
					name:         "empty content range",
					contentRange: aws.String(""),
					option:       rangeOption,
					errMsg:       "ContentRange is empty",
				},
				{
					name:         "malformed content range",
					contentRange: aws.String("invalid"),
					option:       rangeOption,
					errMsg:       "invalid content range",
				},
				{
					name:         "content range overflow",
					contentRange: aws.String("bytes 1-3/9223372036854775808"),
					option:       rangeOption,
					errMsg:       "value out of range",
				},
				{
					name:         "range start mismatch",
					contentRange: aws.String("bytes 0-3/5"),
					option:       rangeOption,
					errMsg:       "expected range:",
				},
				{
					name:         "range end mismatch",
					contentRange: aws.String("bytes 1-2/5"),
					option:       rangeOption,
					errMsg:       "expected range:",
				},
				{
					name:          "full object",
					contentLength: aws.Int64(5),
					data:          "abcde",
				},
				{
					name:          "empty object",
					contentLength: aws.Int64(0),
				},
				{
					name:         "bounded range",
					contentRange: aws.String("bytes 1-3/5"),
					option:       rangeOption,
					data:         "bcd",
				},
				{
					name:         "open ended range",
					contentRange: aws.String("bytes 1-4/5"),
					option:       &storeapi.ReaderOption{StartOffset: aws.Int64(1)},
					data:         "bcde",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					body := &closeTrackingReader{Reader: strings.NewReader(tc.data)}
					if tc.errMsg != "" {
						// A cleanup error must not replace the validation error.
						body.closeErr = fmt.Errorf("close failed")
					}
					var storage storeapi.Storage
					switch provider {
					case "s3":
						suite := CreateS3Suite(t)
						suite.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any(), gomock.Any()).
							Return(&s3.GetObjectOutput{
								Body:          body,
								ContentLength: tc.contentLength,
								ContentRange:  tc.contentRange,
							}, nil)
						storage = suite.Storage
					case "ks3":
						// NewKS3Storage mutates SDK defaults, including the test transport.
						originalConfig := *ks3aws.DefaultConfig
						t.Cleanup(func() {
							*ks3aws.DefaultConfig = originalConfig
						})
						transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
							header := make(http.Header)
							if tc.contentLength != nil {
								header.Set("Content-Length", fmt.Sprint(*tc.contentLength))
							}
							if tc.contentRange != nil {
								header.Set("Content-Range", *tc.contentRange)
							}
							return &http.Response{
								StatusCode: http.StatusOK,
								Header:     header,
								Body:       body,
								Request:    req,
							}, nil
						})
						var err error
						storage, err = NewKS3Storage(ctx, &backup.S3{
							Region:          "test-region",
							Endpoint:        "http://ks3.example.com",
							Bucket:          "bucket",
							AccessKey:       "access-key",
							SecretAccessKey: "secret-access-key",
							ForcePathStyle:  true,
						}, &storeapi.Options{HTTPClient: &http.Client{Transport: transport}})
						require.NoError(t, err)
					}
					reader, err := storage.Open(ctx, "file", tc.option)
					if tc.errMsg != "" {
						require.ErrorContains(t, err, tc.errMsg)
						require.Nil(t, reader)
						require.Equal(t, 1, body.closeCount)
						return
					}
					require.NoError(t, err)
					require.Zero(t, body.closeCount)
					data, err := io.ReadAll(reader)
					require.NoError(t, err)
					require.Equal(t, tc.data, string(data))
					require.NoError(t, reader.Close())
					require.Equal(t, 1, body.closeCount)
				})
			}
		})
		require.Same(t, originalKS3HTTPClient, ks3aws.DefaultConfig.HTTPClient,
			"response body ownership tests must not change the KS3 HTTP client")
	}
}
