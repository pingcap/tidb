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
	"bytes"
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestClientEncryptionContextRequests(t *testing.T) {
	for _, tc := range []struct {
		name    string
		context string
	}{
		{name: "unset"},
		{name: "configured", context: "eyJ0ZW5hbnQiOiJ0ZW5hbnQtYSJ9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := CreateS3Suite(t)
			cli := &s3Client{
				svc:          s.MockS3,
				BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
				options: &backuppb.S3{
					Bucket:                  "bucket",
					Sse:                     "aws:kms",
					SseKmsKeyId:             "key-id",
					Acl:                     "private",
					StorageClass:            "STANDARD_IA",
					SseKmsEncryptionContext: tc.context,
				},
			}
			var expected *string
			if tc.context != "" {
				expected = aws.String(tc.context)
			}
			ctx := context.Background()
			s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
					require.Equal(t, expected, input.SSEKMSEncryptionContext)
					require.Equal(t, types.ServerSideEncryptionAwsKms, input.ServerSideEncryption)
					require.Equal(t, "key-id", aws.ToString(input.SSEKMSKeyId))
					require.Equal(t, types.ObjectCannedACLPrivate, input.ACL)
					require.Equal(t, types.StorageClassStandardIa, input.StorageClass)
					return &s3.PutObjectOutput{}, nil
				})
			require.NoError(t, cli.PutObject(ctx, "object", []byte("data")))

			s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
					require.Equal(t, expected, input.SSEKMSEncryptionContext)
					require.Equal(t, types.ServerSideEncryptionAwsKms, input.ServerSideEncryption)
					require.Equal(t, "key-id", aws.ToString(input.SSEKMSKeyId))
					require.Empty(t, input.ACL)
					return &s3.PutObjectOutput{}, nil
				})
			s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any()).Return(&s3.DeleteObjectOutput{}, nil)
			require.NoError(t, cli.CheckPutAndDeleteObject(ctx))

			s.MockS3.EXPECT().CreateMultipartUpload(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, input *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
					require.Equal(t, expected, input.SSEKMSEncryptionContext)
					require.Equal(t, types.ServerSideEncryptionAwsKms, input.ServerSideEncryption)
					require.Equal(t, "key-id", aws.ToString(input.SSEKMSKeyId))
					require.Equal(t, types.ObjectCannedACLPrivate, input.ACL)
					require.Equal(t, types.StorageClassStandardIa, input.StorageClass)
					return &s3.CreateMultipartUploadOutput{}, nil
				})
			_, err := cli.MultipartWriter(ctx, "object")
			require.NoError(t, err)

			s.MockS3.EXPECT().CopyObject(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, input *s3.CopyObjectInput, _ ...func(*s3.Options)) (*s3.CopyObjectOutput, error) {
					require.Equal(t, expected, input.SSEKMSEncryptionContext)
					require.Equal(t, "source/source-prefix/object", aws.ToString(input.CopySource))
					require.Equal(t, "bucket", aws.ToString(input.Bucket))
					require.Equal(t, types.ServerSideEncryptionAwsKms, input.ServerSideEncryption)
					require.Equal(t, "key-id", aws.ToString(input.SSEKMSKeyId))
					require.Empty(t, input.ACL)
					return &s3.CopyObjectOutput{}, nil
				})
			require.NoError(t, cli.CopyObject(ctx, &s3like.CopyInput{
				FromLoc: storeapi.NewBucketPrefix("source", "source-prefix/"),
				FromKey: "object",
				ToKey:   "copy",
			}))
		})
	}
}

func TestCopyObjectEncryptionContextHeader(t *testing.T) {
	for _, encryptionContext := range []string{"", "eyJ0ZW5hbnQiOiJ0ZW5hbnQtYSJ9"} {
		t.Run(encryptionContext, func(t *testing.T) {
			var request *http.Request
			client := s3.New(s3.Options{
				Region:      "us-east-1",
				Credentials: aws.AnonymousCredentials{},
				HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					request = req
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`<CopyObjectResult><ETag>etag</ETag></CopyObjectResult>`)),
						Request:    req,
					}, nil
				})},
			})
			cli := &s3Client{
				svc:          client,
				BucketPrefix: storeapi.NewBucketPrefix("destination", "prefix/"),
				options: &backuppb.S3{
					Sse:                     "aws:kms",
					SseKmsKeyId:             "destination-key-id",
					SseKmsEncryptionContext: encryptionContext,
				},
			}
			require.NoError(t, cli.CopyObject(context.Background(), &s3like.CopyInput{
				FromLoc: storeapi.NewBucketPrefix("source", "source-prefix/"),
				FromKey: "object",
				ToKey:   "copy",
			}))
			require.NotNil(t, request)
			header := request.Header.Values("X-Amz-Server-Side-Encryption-Context")
			if encryptionContext == "" {
				require.Empty(t, header)
			} else {
				require.Equal(t, []string{encryptionContext}, header)
			}
			// The destination must use the configured key, not the bucket default.
			require.Equal(t, "aws:kms", request.Header.Get("X-Amz-Server-Side-Encryption"))
			require.Equal(t, "destination-key-id", request.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"))
			require.Equal(t, "source/source-prefix/object", request.Header.Get("X-Amz-Copy-Source"))
		})
	}
}

func TestMultipartUploaderEncryptionContext(t *testing.T) {
	for _, encryptionContext := range []string{"", "eyJ0ZW5hbnQiOiJ0ZW5hbnQtYSJ9"} {
		for _, tc := range []struct {
			name string
			size int64
		}{
			{name: "single", size: 32},
			{name: "multipart", size: manager.MinUploadPartSize + 1},
		} {
			t.Run(tc.name+"/"+encryptionContext, func(t *testing.T) {
				requests := make(chan *http.Request, 8)
				client := s3.New(s3.Options{
					Region:      "us-east-1",
					Credentials: aws.AnonymousCredentials{},
					HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
						requests <- req
						if req.Body != nil {
							if _, err := io.Copy(io.Discard, req.Body); err != nil {
								return nil, err
							}
						}
						body := ""
						if req.URL.Query().Has("uploads") {
							body = `<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>prefix/object</Key><UploadId>upload-id</UploadId></InitiateMultipartUploadResult>`
						} else if req.Method == http.MethodPost {
							body = `<CompleteMultipartUploadResult><ETag>etag</ETag></CompleteMultipartUploadResult>`
						}
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"Etag": []string{"etag"}},
							Body:       io.NopCloser(strings.NewReader(body)),
							Request:    req,
						}, nil
					})},
				})
				cli := &s3Client{
					svc:          client,
					BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
					options: &backuppb.S3{
						Sse:                     "aws:kms",
						SseKmsKeyId:             "key-id",
						SseKmsEncryptionContext: encryptionContext,
					},
				}
				uploader := cli.MultipartUploader("object", manager.MinUploadPartSize, 2)
				require.NoError(t, uploader.Upload(context.Background(), bytes.NewReader(make([]byte, tc.size))))
				close(requests)
				counts := make(map[string]int)
				for req := range requests {
					operation := "put"
					writesObject := true
					switch {
					case req.URL.Query().Has("uploads"):
						operation = "create"
					case req.URL.Query().Has("partNumber"):
						operation, writesObject = "part", false
					case req.Method == http.MethodPost:
						operation, writesObject = "complete", false
					}
					counts[operation]++
					header := req.Header.Values("X-Amz-Server-Side-Encryption-Context")
					if !writesObject {
						require.Empty(t, header, operation)
						require.Empty(t, req.Header.Get("X-Amz-Server-Side-Encryption"), operation)
						require.Empty(t, req.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"), operation)
						continue
					}
					if encryptionContext == "" {
						require.Empty(t, header, operation)
					} else {
						require.Equal(t, []string{encryptionContext}, header, operation)
					}
					require.Equal(t, "aws:kms", req.Header.Get("X-Amz-Server-Side-Encryption"), operation)
					require.Equal(t, "key-id", req.Header.Get("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"), operation)
				}
				if tc.name == "single" {
					require.Equal(t, map[string]int{"put": 1}, counts)
				} else {
					require.Equal(t, map[string]int{"create": 1, "part": 2, "complete": 1}, counts)
				}
			})
		}
	}
}

func TestClientPermission(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}

	t.Run("test access buckets", func(t *testing.T) {
		s.MockS3.EXPECT().HeadBucket(gomock.Any(), gomock.Any()).Return(nil, nil)
		require.NoError(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.AccessBuckets}))
		s.MockS3.EXPECT().HeadBucket(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock head bucket error"))
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.AccessBuckets}), "mock head bucket error")
		require.True(t, s.Controller.Satisfied())
	})

	t.Run("test list objects", func(t *testing.T) {
		s.MockS3.EXPECT().ListObjectsV2(gomock.Any(), gomock.Any()).Return(&s3.ListObjectsV2Output{}, nil)
		require.NoError(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.ListObjects}))

		s.MockS3.EXPECT().ListObjectsV2(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock list error"))
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.ListObjects}), "mock list error")
		require.True(t, s.Controller.Satisfied())
	})

	t.Run("test get objects", func(t *testing.T) {
		s.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(&s3.GetObjectOutput{}, nil)
		require.NoError(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.GetObject}))
		s.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(nil, &types.NoSuchKey{})
		require.NoError(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.GetObject}))

		s.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock get error"))
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.GetObject}), "mock get error")
		require.True(t, s.Controller.Satisfied())
	})

	t.Run("test put-and-delete object", func(t *testing.T) {
		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		require.NoError(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.PutAndDeleteObject}))

		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("mock put error"))
		s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.PutAndDeleteObject}), "mock put error")

		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("mock del error"))
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.PutAndDeleteObject}), "mock del error")

		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, &smithy.GenericAPIError{Code: "AccessDenied", Message: "AccessDenied", Fault: smithy.FaultUnknown})
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.PutAndDeleteObject}), "AccessDenied")

		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("mock put error"))
		s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("mock del error"))
		require.ErrorContains(t, s3like.CheckPermissions(ctx, cli, []storeapi.Permission{storeapi.PutAndDeleteObject}), "mock put error")
		require.True(t, s.Controller.Satisfied())
	})
}

func TestClientGetObject(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}

	s.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, input *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
			require.Equal(t, "prefix/object", *input.Key)
			require.Equal(t, "bytes=0-9", *input.Range)
			return &s3.GetObjectOutput{
				ContentLength: aws.Int64(10),
				ContentRange:  aws.String("bytes 0-9/100"),
			}, nil
		},
	)
	resp, err := cli.GetObject(ctx, "object", 0, 10)
	require.NoError(t, err)
	require.False(t, resp.IsFullRange)
	require.Equal(t, int64(10), *resp.ContentLength)
	require.Equal(t, "bytes 0-9/100", *resp.ContentRange)
	require.True(t, s.Controller.Satisfied())

	s.MockS3.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock get error"))
	_, err = cli.GetObject(ctx, "object", 0, 10)
	require.ErrorContains(t, err, "mock get error")
	require.True(t, s.Controller.Satisfied())
}

func TestClientDeleteObjects(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}

	s.MockS3.EXPECT().DeleteObjects(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, input *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
			require.Len(t, input.Delete.Objects, 3)
			require.Equal(t, "prefix/sub/object1", *input.Delete.Objects[0].Key)
			require.Equal(t, "prefix/object2", *input.Delete.Objects[1].Key)
			require.Equal(t, "prefix/sub/sub2/object3", *input.Delete.Objects[2].Key)
			return &s3.DeleteObjectsOutput{}, nil
		},
	)
	err := cli.DeleteObjects(ctx, []string{"sub/object1", "object2", "sub/sub2/object3"})
	require.NoError(t, err)
	require.True(t, s.Controller.Satisfied())

	s.MockS3.EXPECT().DeleteObjects(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock delete error"))
	err = cli.DeleteObjects(ctx, []string{"sub/object1", "object2"})
	require.ErrorContains(t, err, "mock delete error")
	require.True(t, s.Controller.Satisfied())
}

func TestClientIsObjectExists(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}
	metricBefore := promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
		s3like.BackendS3,
		s3like.APICallHeadObjects,
	))
	for _, mockErr := range []error{
		&types.NotFound{},
		&types.NoSuchKey{},
		&types.NoSuchBucket{},
	} {
		s.MockS3.EXPECT().HeadObject(gomock.Any(), gomock.Any()).Return(nil, mockErr)
		exists, err := cli.IsObjectExists(ctx, "object")
		require.NoError(t, err)
		require.False(t, exists)
		require.True(t, s.Controller.Satisfied())
	}

	s.MockS3.EXPECT().HeadObject(gomock.Any(), gomock.Any()).Return(nil, errors.New("some error"))
	exists, err := cli.IsObjectExists(ctx, "object")
	require.ErrorContains(t, err, "some error")
	require.False(t, exists)
	require.True(t, s.Controller.Satisfied())

	s.MockS3.EXPECT().HeadObject(gomock.Any(), gomock.Any()).Return(nil, nil)
	exists, err = cli.IsObjectExists(ctx, "object")
	require.NoError(t, err)
	require.True(t, exists)
	require.True(t, s.Controller.Satisfied())
	require.Equal(t, metricBefore+5, promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
		s3like.BackendS3,
		s3like.APICallHeadObjects,
	)))
}

func TestClientListObjects(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}
	metricBefore := promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
		s3like.BackendS3,
		s3like.APICallListObjects,
	))

	s.MockS3.EXPECT().ListObjectsV2(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, input *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
			require.Equal(t, "prefix/target", *input.Prefix)
			require.Nil(t, input.ContinuationToken)
			require.Equal(t, int32(100), aws.ToInt32(input.MaxKeys))
			return &s3.ListObjectsV2Output{
				IsTruncated: aws.Bool(true),
				Contents: []types.Object{
					{Key: aws.String("prefix/target/object1"), Size: aws.Int64(10)},
					{Key: aws.String("prefix/target/sub/"), Size: aws.Int64(0)},
					{Key: aws.String("prefix/target/sub/object2"), Size: aws.Int64(20)},
				},
				NextContinuationToken: aws.String("prefix/target/sub/object2"),
			}, nil
		},
	)
	resp, err := cli.ListObjects(ctx, "target", "", nil, 100)
	require.NoError(t, err)
	require.True(t, resp.IsTruncated)
	require.EqualValues(t, "prefix/target/sub/object2", *resp.NextContinuationToken)
	require.Equal(t, []s3like.Object{
		{Key: "prefix/target/object1", Size: 10},
		{Key: "prefix/target/sub/", Size: 0},
		{Key: "prefix/target/sub/object2", Size: 20},
	}, resp.Objects)
	require.True(t, s.Controller.Satisfied())

	s.MockS3.EXPECT().ListObjectsV2(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock list error"))
	_, err = cli.ListObjects(ctx, "target", "", nil, 100)
	require.ErrorContains(t, err, "mock list error")
	require.True(t, s.Controller.Satisfied())
	require.Equal(t, metricBefore+2, promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
		s3like.BackendS3,
		s3like.APICallListObjects,
	)))
}

func assertContentMD5Option(t *testing.T, optFns []func(*s3.Options), expect bool) {
	t.Helper()
	if !expect {
		require.Len(t, optFns, 0)
		return
	}
	require.Len(t, optFns, 1)
	require.Equal(t, reflect.ValueOf(withContentMD5).Pointer(), reflect.ValueOf(optFns[0]).Pointer())
}

func TestContentMD5OptionForS3Compatible(t *testing.T) {
	ctx := context.Background()

	t.Run("PutObject", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			s3Compatible bool
		}{
			{name: "official_s3", s3Compatible: false},
			{name: "s3_compatible", s3Compatible: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := CreateS3Suite(t)
				cli := &s3Client{
					svc:          s.MockS3,
					BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
					options:      &backuppb.S3{Bucket: "bucket"},
					s3Compatible: tc.s3Compatible,
				}
				metricBefore := promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
					s3like.BackendS3,
					s3like.APICallPutObject,
				))

				s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, input *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
						require.Equal(t, "bucket", aws.ToString(input.Bucket))
						require.Equal(t, "prefix/object", aws.ToString(input.Key))
						assertContentMD5Option(t, optFns, tc.s3Compatible)
						return &s3.PutObjectOutput{}, nil
					})

				require.NoError(t, cli.PutObject(ctx, "object", []byte("data")))
				require.True(t, s.Controller.Satisfied())
				require.Equal(t, metricBefore+1, promtest.ToFloat64(s3like.S3APICallCounter.WithLabelValues(
					s3like.BackendS3,
					s3like.APICallPutObject,
				)))
			})
		}
	})

	t.Run("CheckPutAndDeleteObject", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			s3Compatible bool
		}{
			{name: "official_s3", s3Compatible: false},
			{name: "s3_compatible", s3Compatible: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := CreateS3Suite(t)
				cli := &s3Client{
					svc:          s.MockS3,
					BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
					s3Compatible: tc.s3Compatible,
				}

				s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, input *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
						require.Equal(t, "bucket", aws.ToString(input.Bucket))
						require.True(t, strings.HasPrefix(aws.ToString(input.Key), "prefix/perm-check/"))
						assertContentMD5Option(t, optFns, tc.s3Compatible)
						return &s3.PutObjectOutput{}, nil
					})
				s.MockS3.EXPECT().DeleteObject(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, input *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
						require.Equal(t, "bucket", aws.ToString(input.Bucket))
						require.True(t, strings.HasPrefix(aws.ToString(input.Key), "prefix/perm-check/"))
						return &s3.DeleteObjectOutput{}, nil
					})

				require.NoError(t, cli.CheckPutAndDeleteObject(ctx))
				require.True(t, s.Controller.Satisfied())
			})
		}
	})

	t.Run("MultipartWriterUploadPart", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			s3Compatible bool
		}{
			{name: "official_s3", s3Compatible: false},
			{name: "s3_compatible", s3Compatible: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := CreateS3Suite(t)
				cli := &s3Client{
					svc:          s.MockS3,
					BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
					options:      &backuppb.S3{Bucket: "bucket"},
					s3Compatible: tc.s3Compatible,
				}

				s.MockS3.EXPECT().CreateMultipartUpload(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, input *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
						require.Equal(t, "bucket", aws.ToString(input.Bucket))
						require.Equal(t, "prefix/object", aws.ToString(input.Key))
						return &s3.CreateMultipartUploadOutput{
							Bucket:   input.Bucket,
							Key:      input.Key,
							UploadId: aws.String("upload-id"),
						}, nil
					})
				s.MockS3.EXPECT().UploadPart(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, input *s3.UploadPartInput, optFns ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
						require.Equal(t, "bucket", aws.ToString(input.Bucket))
						require.Equal(t, "prefix/object", aws.ToString(input.Key))
						assertContentMD5Option(t, optFns, tc.s3Compatible)
						return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
					})

				w, err := cli.MultipartWriter(ctx, "object")
				require.NoError(t, err)
				_, err = w.Write(ctx, []byte("part"))
				require.NoError(t, err)
				require.True(t, s.Controller.Satisfied())
			})
		}
	})

	t.Run("MultipartUploaderClientOptions", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			s3Compatible bool
		}{
			{name: "official_s3", s3Compatible: false},
			{name: "s3_compatible", s3Compatible: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := CreateS3Suite(t)
				cli := &s3Client{
					svc:          s.MockS3,
					BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
					s3Compatible: tc.s3Compatible,
				}

				up := cli.MultipartUploader("object", 5*1024*1024, 2)
				mp, ok := up.(*multipartUploader)
				require.True(t, ok)

				assertContentMD5Option(t, mp.uploader.ClientOptions, tc.s3Compatible)
				if tc.s3Compatible {
					require.Equal(t, aws.RequestChecksumCalculationWhenRequired, mp.uploader.RequestChecksumCalculation)
				}
				require.True(t, s.Controller.Satisfied())
			})
		}
	})
}

func TestClientCopyObject(t *testing.T) {
	s := CreateS3Suite(t)
	ctx := context.Background()
	cli := &s3Client{
		svc:          s.MockS3,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
	}

	s.MockS3.EXPECT().CopyObject(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, input *s3.CopyObjectInput, optFns ...func(*s3.Options)) (*s3.CopyObjectOutput, error) {
			require.Equal(t, "source-bucket/source-prefix/source-object", *input.CopySource)
			require.Equal(t, "prefix/dir/dest-object", *input.Key)
			return &s3.CopyObjectOutput{}, nil
		},
	)
	err := cli.CopyObject(ctx, &s3like.CopyInput{
		FromLoc: storeapi.NewBucketPrefix("source-bucket", "source-prefix"),
		FromKey: "/source-object", // we purposely add a leading '/' to test the trimming behavior
		ToKey:   "dir/dest-object",
	})
	require.NoError(t, err)
	require.True(t, s.Controller.Satisfied())

	s.MockS3.EXPECT().CopyObject(gomock.Any(), gomock.Any()).Return(nil, errors.New("mock copy error"))
	err = cli.CopyObject(ctx, &s3like.CopyInput{
		FromLoc: storeapi.NewBucketPrefix("source-bucket", "source-prefix"),
		FromKey: "source-object",
		ToKey:   "dir/dest-object",
	})
	require.ErrorContains(t, err, "mock copy error")
	require.True(t, s.Controller.Satisfied())
}

// A compatible service can echo its canonical identity instead of the alias
// configured by the caller. That response must not change subsequent requests.
func TestMultipartWriterPreservesRequestIdentity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bucket *string
		key    *string
	}{
		{name: "matching", bucket: aws.String("bucket"), key: aws.String("prefix/object")},
		{name: "canonical_bucket", bucket: aws.String("canonical-bucket"), key: aws.String("prefix/object")},
		{name: "canonical_key", bucket: aws.String("bucket"), key: aws.String("canonical/key")},
		{name: "canonical_bucket_and_key", bucket: aws.String("canonical-bucket"), key: aws.String("canonical/key")},
		{name: "omitted_identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, compatible := range []bool{false, true} {
				name := "official_s3"
				if compatible {
					name = "s3_compatible"
				}
				t.Run(name, func(t *testing.T) {
					s := CreateS3Suite(t)
					cli := &s3Client{
						svc:          s.MockS3,
						BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
						options:      &backuppb.S3{},
						s3Compatible: compatible,
					}
					part := 0
					gomock.InOrder(
						s.MockS3.EXPECT().CreateMultipartUpload(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, in *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
								require.Equal(t, "bucket", aws.ToString(in.Bucket))
								require.Equal(t, "prefix/object", aws.ToString(in.Key))
								return &s3.CreateMultipartUploadOutput{Bucket: tc.bucket, Key: tc.key, UploadId: aws.String("upload-id")}, nil
							}),
						s.MockS3.EXPECT().UploadPart(gomock.Any(), gomock.Any(), gomock.Any()).Times(2).
							DoAndReturn(func(_ context.Context, in *s3.UploadPartInput, opts ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
								part++
								require.Equal(t, "bucket", aws.ToString(in.Bucket))
								require.Equal(t, "prefix/object", aws.ToString(in.Key))
								require.Equal(t, "upload-id", aws.ToString(in.UploadId))
								require.EqualValues(t, part, aws.ToInt32(in.PartNumber))
								body, err := io.ReadAll(in.Body)
								require.NoError(t, err)
								require.Equal(t, "payload", string(body))
								require.EqualValues(t, len(body), aws.ToInt64(in.ContentLength))
								assertContentMD5Option(t, opts, compatible)
								return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
							}),
						s.MockS3.EXPECT().CompleteMultipartUpload(gomock.Any(), gomock.Any()).
							DoAndReturn(func(_ context.Context, in *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
								require.Equal(t, "bucket", aws.ToString(in.Bucket))
								require.Equal(t, "prefix/object", aws.ToString(in.Key))
								require.Equal(t, "upload-id", aws.ToString(in.UploadId))
								require.Len(t, in.MultipartUpload.Parts, 2)
								for i, p := range in.MultipartUpload.Parts {
									require.EqualValues(t, i+1, aws.ToInt32(p.PartNumber))
									require.Equal(t, "etag", aws.ToString(p.ETag))
								}
								return &s3.CompleteMultipartUploadOutput{}, nil
							}),
					)
					ctx := context.Background()
					w, err := cli.MultipartWriter(ctx, "object")
					require.NoError(t, err)
					for range 2 {
						n, err := w.Write(ctx, []byte("payload"))
						require.NoError(t, err)
						require.Equal(t, len("payload"), n)
					}
					require.NoError(t, w.Close(ctx))
				})
			}
		})
	}
}

// Use the real SDK endpoint resolver and serializers without accessing the network.
func TestMultipartWriterAliasRouting(t *testing.T) {
	const host = "configured-alias.storage.example.test"
	parts := make(map[string]string)
	var initiated, completed bool
	svc := s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("https://storage.example.test"),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test-key", SecretAccessKey: "test-secret"}, nil
		}),
		Retryer: aws.NopRetryer{},
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			require.Equal(t, "https", r.URL.Scheme)
			require.Equal(t, host, r.URL.Host)
			require.Equal(t, "/prefix/object", r.URL.Path)
			body := ""
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodPost && q.Has("uploads"):
				initiated = true
				body = "<InitiateMultipartUploadResult><Bucket>canonical-bucket</Bucket><Key>prefix/object</Key><UploadId>upload-id</UploadId></InitiateMultipartUploadResult>"
			case r.Method == http.MethodPut && q.Get("uploadId") == "upload-id":
				payload, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				parts[q.Get("partNumber")] = string(payload)
			case r.Method == http.MethodPost && q.Get("uploadId") == "upload-id":
				payload, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				require.Contains(t, string(payload), "<PartNumber>1</PartNumber>")
				require.Contains(t, string(payload), "<PartNumber>2</PartNumber>")
				completed = true
				body = "<CompleteMultipartUploadResult><Bucket>canonical-bucket</Bucket><Key>prefix/object</Key><ETag>etag</ETag></CompleteMultipartUploadResult>"
			default:
				t.Fatalf("unexpected multipart request: %s %s", r.Method, r.URL)
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Etag": []string{`"etag"`}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
		})},
	})
	cli := &s3Client{
		svc:          svc,
		BucketPrefix: storeapi.NewBucketPrefix("configured-alias", "prefix/"),
		options:      &backuppb.S3{},
		s3Compatible: true,
	}
	ctx := context.Background()
	w, err := cli.MultipartWriter(ctx, "object")
	require.NoError(t, err)
	for _, payload := range []string{"first part", "second part"} {
		n, err := w.Write(ctx, []byte(payload))
		require.NoError(t, err)
		require.Equal(t, len(payload), n)
	}
	require.NoError(t, w.Close(ctx))
	require.True(t, initiated)
	require.True(t, completed)
	require.Equal(t, map[string]string{"1": "first part", "2": "second part"}, parts)
}

func TestDynamicRequestResponseLogging(t *testing.T) {
	require.True(t, s3BaseClientLogMode.IsRetries())
	require.True(t, s3BaseClientLogMode.IsDeprecatedUsage())
	require.False(t, s3BaseClientLogMode.IsRequest())
	require.False(t, s3BaseClientLogMode.IsResponse())

	type observedFlags struct {
		logRequest  bool
		logResponse bool
	}

	newTestClient := func(initLevel zapcore.Level) (*s3.Client, zap.AtomicLevel, *observer.ObservedLogs, *observedFlags) {
		atomicLevel := zap.NewAtomicLevelAt(initLevel)
		core, logs := observer.New(atomicLevel)
		logger := zap.New(core)
		var lastFlags observedFlags

		cfg := aws.Config{
			Region:        "us-east-1",
			Credentials:   aws.AnonymousCredentials{},
			Logger:        newLogger(logger),
			ClientLogMode: s3BaseClientLogMode,
			APIOptions: []func(*middleware.Stack) error{
				dynamicRequestResponseLogging(logger),
			},
			HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				_, _ = io.Copy(io.Discard, r.Body)
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Etag": []string{`"etag"`}},
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    r,
				}, nil
			})},
		}
		client := s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
				m, ok := stack.Deserialize.Get("RequestResponseLogger")
				require.True(t, ok)
				rr, ok := m.(*smithyhttp.RequestResponseLogger)
				require.True(t, ok)
				lastFlags = observedFlags{
					logRequest:  rr.LogRequest,
					logResponse: rr.LogResponse,
				}
				return nil
			})
		})
		return client, atomicLevel, logs, &lastFlags
	}

	uploadPart := func(t *testing.T, client *s3.Client) {
		t.Helper()
		_, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
			Bucket:     aws.String("bucket"),
			Key:        aws.String("prefix/object"),
			UploadId:   aws.String("upload-id"),
			PartNumber: aws.Int32(1),
			Body:       bytes.NewReader([]byte("part-payload")),
		})
		require.NoError(t, err)
	}

	hasReqRespLogs := func(entries []observer.LoggedEntry) (hasReq, hasResp bool) {
		for _, entry := range entries {
			if strings.HasPrefix(entry.Message, "Request\n") {
				hasReq = true
			}
			if strings.HasPrefix(entry.Message, "Response\n") {
				hasResp = true
			}
		}
		return hasReq, hasResp
	}

	t.Run("InfoToDebugToInfo", func(t *testing.T) {
		client, atomicLevel, logs, lastFlags := newTestClient(zapcore.InfoLevel)

		uploadPart(t, client)
		require.Equal(t, observedFlags{logRequest: false, logResponse: false}, *lastFlags)
		hasReq, hasResp := hasReqRespLogs(logs.TakeAll())
		require.False(t, hasReq)
		require.False(t, hasResp)

		atomicLevel.SetLevel(zapcore.DebugLevel)
		uploadPart(t, client)
		require.Equal(t, observedFlags{logRequest: true, logResponse: true}, *lastFlags)
		hasReq, hasResp = hasReqRespLogs(logs.TakeAll())
		require.True(t, hasReq)
		require.True(t, hasResp)

		atomicLevel.SetLevel(zapcore.InfoLevel)
		uploadPart(t, client)
		require.Equal(t, observedFlags{logRequest: false, logResponse: false}, *lastFlags)
		hasReq, hasResp = hasReqRespLogs(logs.TakeAll())
		require.False(t, hasReq)
		require.False(t, hasResp)
	})

	t.Run("DebugToInfo", func(t *testing.T) {
		client, atomicLevel, logs, lastFlags := newTestClient(zapcore.DebugLevel)

		uploadPart(t, client)
		require.Equal(t, observedFlags{logRequest: true, logResponse: true}, *lastFlags)
		hasReq, hasResp := hasReqRespLogs(logs.TakeAll())
		require.True(t, hasReq)
		require.True(t, hasResp)

		atomicLevel.SetLevel(zapcore.InfoLevel)
		uploadPart(t, client)
		require.Equal(t, observedFlags{logRequest: false, logResponse: false}, *lastFlags)
		hasReq, hasResp = hasReqRespLogs(logs.TakeAll())
		require.False(t, hasReq)
		require.False(t, hasResp)
	})
}

func TestMultipartUploaderReuse(t *testing.T) {
	var (
		mu       sync.Mutex
		uploaded = make(map[string]string)
	)
	svc := s3.New(s3.Options{
		Region:      "us-east-1",
		Credentials: aws.AnonymousCredentials{},
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			payload, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			mu.Lock()
			uploaded[r.URL.Path] = string(payload)
			mu.Unlock()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Etag": []string{`"etag"`}},
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    r,
			}, nil
		})},
	})
	cli := &s3Client{
		svc:          svc,
		BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
		options:      &backuppb.S3{},
	}

	u1 := cli.MultipartUploader("obj-1", 5*1024*1024, 2).(*multipartUploader)
	u2 := cli.MultipartUploader("obj-2", 5*1024*1024, 2).(*multipartUploader)
	uDefault1 := cli.MultipartUploader("obj-d1", 0, 0).(*multipartUploader)
	uDefault2 := cli.MultipartUploader("obj-d2", manager.DefaultUploadPartSize, manager.DefaultUploadConcurrency).(*multipartUploader)
	uOther := cli.MultipartUploader("obj-3", 10*1024*1024, 2).(*multipartUploader)

	require.Same(t, u1.uploader, u2.uploader)
	require.Same(t, uDefault1.uploader, uDefault2.uploader)
	require.NotSame(t, u1.uploader, uOther.uploader)

	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := strings.Repeat("a", idx+1)
			payload := strings.Repeat("x", (idx+1)*16)
			up := cli.MultipartUploader(name, 5*1024*1024, 2)
			require.NoError(t, up.Upload(ctx, strings.NewReader(payload)))
		}(i)
	}
	wg.Wait()

	require.Len(t, uploaded, 4)
	for i := range 4 {
		name := strings.Repeat("a", i+1)
		payload := strings.Repeat("x", (i+1)*16)
		require.Equal(t, payload, uploaded["/prefix/"+name])
	}

	t.Run("ConcurrentMultipartWriter", func(t *testing.T) {
		var (
			partsMu  sync.Mutex
			parts    = make(map[string][]byte)
			putData  = make(map[string][]byte)
			complete []string
			aborted  int
			failPart bool
		)
		s := CreateS3Suite(t)
		c := &s3Client{
			svc:          s.MockS3,
			BucketPrefix: storeapi.NewBucketPrefix("bucket", "prefix/"),
			options:      &backuppb.S3{Bucket: "bucket"},
		}
		s.MockS3.EXPECT().PutObject(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
				b, err := io.ReadAll(in.Body)
				require.NoError(t, err)
				putData[*in.Key] = b
				return &s3.PutObjectOutput{}, nil
			},
		)
		wSmall, err := c.ConcurrentMultipartWriter(ctx, "small", 16, 4)
		require.NoError(t, err)
		_, err = wSmall.Write(ctx, []byte("hello"))
		require.NoError(t, err)
		require.NoError(t, wSmall.Close(ctx))
		require.Equal(t, []byte("hello"), putData["prefix/small"])

		s.MockS3.EXPECT().CreateMultipartUpload(gomock.Any(), gomock.Any()).Return(
			&s3.CreateMultipartUploadOutput{UploadId: aws.String("u1")}, nil,
		)
		s.MockS3.EXPECT().UploadPart(gomock.Any(), gomock.Any()).Times(3).DoAndReturn(
			func(_ context.Context, in *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
				b, err := io.ReadAll(in.Body)
				require.NoError(t, err)
				etag := strings.Repeat("e", int(*in.PartNumber))
				partsMu.Lock()
				parts[etag] = b
				partsMu.Unlock()
				return &s3.UploadPartOutput{ETag: aws.String(etag)}, nil
			},
		)
		s.MockS3.EXPECT().CompleteMultipartUpload(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, in *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
				for idx, p := range in.MultipartUpload.Parts {
					require.Equal(t, int32(idx+1), *p.PartNumber)
					complete = append(complete, *p.ETag)
				}
				return &s3.CompleteMultipartUploadOutput{}, nil
			},
		)
		wBig, err := c.ConcurrentMultipartWriter(ctx, "big", 16, 4)
		require.NoError(t, err)
		payload := []byte("0123456789abcdefABCDEFGHIJKLMNOPtail")
		_, err = wBig.Write(ctx, payload)
		require.NoError(t, err)
		require.NoError(t, wBig.Close(ctx))
		require.Equal(t, []string{"e", "ee", "eee"}, complete)
		var rebuilt []byte
		for _, etag := range complete {
			rebuilt = append(rebuilt, parts[etag]...)
		}
		require.Equal(t, payload, rebuilt)

		// Error path aborts multipart upload cleanly.
		failPart = true
		s.MockS3.EXPECT().CreateMultipartUpload(gomock.Any(), gomock.Any()).Return(
			&s3.CreateMultipartUploadOutput{UploadId: aws.String("u2")}, nil,
		)
		s.MockS3.EXPECT().UploadPart(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
				if failPart {
					return nil, errors.New("injected part failure")
				}
				return &s3.UploadPartOutput{ETag: aws.String("ok")}, nil
			},
		)
		s.MockS3.EXPECT().AbortMultipartUpload(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, in *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
				require.Equal(t, "u2", *in.UploadId)
				aborted++
				return &s3.AbortMultipartUploadOutput{}, nil
			},
		)
		wFail, err := c.ConcurrentMultipartWriter(ctx, "fail", 16, 2)
		require.NoError(t, err)
		_, _ = wFail.Write(ctx, []byte("0123456789abcdef"))
		require.ErrorContains(t, wFail.Close(ctx), "injected part failure")
		require.Equal(t, 1, aborted)
	})
}
