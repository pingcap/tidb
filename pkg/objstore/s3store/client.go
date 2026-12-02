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
	"cmp"
	"context"
	goerrors "errors"
	"io"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
)

const (
	notFound     = "NotFound"
	noSuchBucket = "NoSuchBucket"
	noSuchKey    = "NoSuchKey"
)

type uploaderKey struct {
	partSize    int64
	concurrency int
}

type s3Client struct {
	svc S3API
	storeapi.BucketPrefix
	options *backuppb.S3
	// used to indicate that the S3 storage is not the official AWS S3, but a
	// S3-compatible storage, such as minio/KS3/OSS.
	// SDK v2 has some compliance issue with its doc, such as DeleteObjects, v2
	// doesn't send the Content-MD5 header while the doc says it must be sent,
	// and might report "Missing required header for this request: Content-Md5"
	s3Compatible bool

	uploadersMu sync.Mutex
	uploaders   map[uploaderKey]*manager.Uploader
	partPools   map[int64]*sync.Pool
}

var _ s3like.PrefixClient = (*s3Client)(nil)

func (c *s3Client) CheckBucketExistence(ctx context.Context) error {
	input := &s3.HeadBucketInput{
		Bucket: aws.String(c.Bucket),
	}
	_, err := c.svc.HeadBucket(ctx, input)
	return errors.Trace(err)
}

func (c *s3Client) CheckListObjects(ctx context.Context) error {
	input := &s3.ListObjectsV2Input{
		Bucket:  aws.String(c.Bucket),
		Prefix:  aws.String(c.PrefixStr()),
		MaxKeys: aws.Int32(1),
	}
	_, err := c.svc.ListObjectsV2(ctx, input)
	if err != nil {
		return errors.Trace(err)
	}
	return nil
}

// CheckGetObject checks the permission of getObject
func (c *s3Client) CheckGetObject(ctx context.Context) error {
	key := c.ObjectKey(storeapi.GenPermCheckObjectKey())
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}
	_, err := c.svc.GetObject(ctx, input)
	var aerr smithy.APIError
	if goerrors.As(err, &aerr) {
		if aerr.ErrorCode() == noSuchKey {
			// if key not exists, and we reach this error, that means we have
			// the correct permission to GetObject otherwise we will get another
			// error
			return nil
		}
	}
	return errors.Trace(err)
}

// CheckPutAndDeleteObject checks the permission of putObject
// S3 API doesn't provide a way to check the permission, we have to put an
// object to check the permission.
// exported for testing.
func (c *s3Client) CheckPutAndDeleteObject(ctx context.Context) (err error) {
	key := c.ObjectKey(storeapi.GenPermCheckObjectKey())
	defer func() {
		// we always delete the object used for permission check,
		// even on error, since the object might be created successfully even
		// when it returns an error.
		input := &s3.DeleteObjectInput{
			Bucket: aws.String(c.Bucket),
			Key:    aws.String(key),
		}
		_, err2 := c.svc.DeleteObject(ctx, input)
		var noSuchKey *types.NoSuchKey
		if !goerrors.As(err2, &noSuchKey) {
			log.Warn("failed to delete object used for permission check",
				zap.String("bucket", c.Bucket),
				zap.String("key", key), zap.Error(err2))
		}
		if err == nil {
			err = errors.Trace(err2)
		}
	}()
	// when no permission, aws returns err with code "AccessDenied"
	input := &s3.PutObjectInput{
		Body:   bytes.NewReader([]byte("check")),
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}
	// The probe must satisfy the same encryption policy as real writes.
	if sse := c.options.GetSse(); sse != "" {
		input.ServerSideEncryption = types.ServerSideEncryption(sse)
	}
	if keyID := c.options.GetSseKmsKeyId(); keyID != "" {
		input.SSEKMSKeyId = aws.String(keyID)
	}
	if encryptionContext := c.options.GetSseKmsEncryptionContext(); encryptionContext != "" {
		input.SSEKMSEncryptionContext = aws.String(encryptionContext)
	}
	var optFns []func(*s3.Options)
	if c.s3Compatible {
		optFns = []func(*s3.Options){withContentMD5}
	}
	_, err = c.svc.PutObject(ctx, input, optFns...)
	return errors.Trace(err)
}

func (c *s3Client) GetObject(ctx context.Context, name string, startOffset, endOffset int64) (*s3like.GetResp, error) {
	key := c.ObjectKey(name)
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}
	fullRange, rangeVal := storeapi.GetHTTPRange(startOffset, endOffset)
	if rangeVal != "" {
		input.Range = aws.String(rangeVal)
	}
	result, err := c.svc.GetObject(ctx, input)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return &s3like.GetResp{
		Body:          result.Body,
		IsFullRange:   fullRange,
		ContentLength: result.ContentLength,
		ContentRange:  result.ContentRange,
	}, nil
}

func (c *s3Client) PutObject(ctx context.Context, name string, data []byte) error {
	// we don't need to calculate contentMD5 if s3 object lock enabled.
	// since aws-go-sdk already did it in #computeBodyHashes
	// https://github.com/aws/aws-sdk-go/blob/bcb2cf3fc2263c8c28b3119b07d2dbb44d7c93a0/service/s3/body_hash.go#L30
	input := c.buildPutObjectInput(c.options, name, data)
	var optFns []func(*s3.Options)
	if c.s3Compatible {
		optFns = []func(*s3.Options){withContentMD5}
	}
	s3like.RecordAPICall(s3like.BackendS3, s3like.APICallPutObject)
	_, err := c.svc.PutObject(ctx, input, optFns...)
	return errors.Trace(err)
}

func (c *s3Client) buildPutObjectInput(options *backuppb.S3, file string, data []byte) *s3.PutObjectInput {
	key := c.ObjectKey(file)
	bucket := c.Bucket
	if options != nil && options.Bucket != "" {
		bucket = options.Bucket
	}
	input := &s3.PutObjectInput{
		Body:   bytes.NewReader(data),
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}
	if options == nil {
		return input
	}
	if options.Acl != "" {
		input.ACL = types.ObjectCannedACL(options.Acl)
	}
	if options.Sse != "" {
		input.ServerSideEncryption = types.ServerSideEncryption(options.Sse)
	}
	if options.SseKmsKeyId != "" {
		input.SSEKMSKeyId = aws.String(options.SseKmsKeyId)
	}
	if encryptionContext := options.GetSseKmsEncryptionContext(); encryptionContext != "" {
		input.SSEKMSEncryptionContext = aws.String(encryptionContext)
	}
	if options.StorageClass != "" {
		input.StorageClass = types.StorageClass(options.StorageClass)
	}
	return input
}

func (c *s3Client) DeleteObject(ctx context.Context, name string) error {
	key := c.ObjectKey(name)
	input := &s3.DeleteObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}

	_, err := c.svc.DeleteObject(ctx, input)
	return errors.Trace(err)
}

// PresignObject creates a presigned URL for the given object.
// It implements the presignableClient interface used by s3like.Storage.
// TODO: A URL signed with temporary credentials can expire before the requested
// duration. The shared PresignFile contract returns only the URL, so callers
// cannot report the effective lifetime. Make presigning expiration-aware by
// refreshing credentials with sufficient remaining lifetime or returning the
// effective expiration through the shared contract.
func (c *s3Client) PresignObject(ctx context.Context, name string, expire time.Duration) (string, error) {
	key := c.ObjectKey(name)
	input := &s3.GetObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}
	// PresignClient requires *s3.Client; S3API is implemented by *s3.Client in production.
	client, ok := c.svc.(*s3.Client)
	if !ok {
		return "", errors.New("PresignObject requires concrete S3 client")
	}
	presignClient := s3.NewPresignClient(client)
	result, err := presignClient.PresignGetObject(ctx, input, s3.WithPresignExpires(expire))
	if err != nil {
		return "", errors.Trace(err)
	}
	return result.URL, nil
}

func (c *s3Client) DeleteObjects(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	objects := make([]types.ObjectIdentifier, 0, len(names))
	for _, file := range names {
		key := c.ObjectKey(file)
		objects = append(objects, types.ObjectIdentifier{
			Key: aws.String(key),
		})
	}
	input := &s3.DeleteObjectsInput{
		Bucket: aws.String(c.Bucket),
		Delete: &types.Delete{
			Objects: objects,
			Quiet:   aws.Bool(false),
		},
	}
	var optFns []func(*s3.Options)
	// when using AWS SDK to access S3 compatible storage, such as KS3.
	if c.s3Compatible {
		optFns = []func(*s3.Options){withContentMD5}
	}
	_, err := c.svc.DeleteObjects(ctx, input, optFns...)
	return errors.Trace(err)
}

func (c *s3Client) IsObjectExists(ctx context.Context, name string) (bool, error) {
	key := c.ObjectKey(name)
	input := &s3.HeadObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}

	s3like.RecordAPICall(s3like.BackendS3, s3like.APICallHeadObjects)
	_, err := c.svc.HeadObject(ctx, input)
	if err != nil {
		var aerr smithy.APIError
		if goerrors.As(errors.Cause(err), &aerr) {
			switch aerr.ErrorCode() {
			case noSuchBucket, noSuchKey, notFound:
				return false, nil
			}
		}
		return false, errors.Trace(err)
	}
	return true, nil
}

func (c *s3Client) HeadObject(ctx context.Context, name string) (*s3like.HeadObjectResp, error) {
	key := c.ObjectKey(name)
	input := &s3.HeadObjectInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}

	s3like.RecordAPICall(s3like.BackendS3, s3like.APICallHeadObjects)
	output, err := c.svc.HeadObject(ctx, input)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return &s3like.HeadObjectResp{
		ReplicationStatus: string(output.ReplicationStatus),
	}, nil
}

func (c *s3Client) ListObjects(ctx context.Context, extraPrefix, startAfter string, continuationToken *string, maxKeys int) (*s3like.ListResp, error) {
	prefix := c.ObjectKey(extraPrefix)
	var startAfterKey *string
	if len(startAfter) > 0 {
		startAfterKey = aws.String(c.ObjectKey(startAfter))
	}
	req := &s3.ListObjectsV2Input{
		Bucket:            aws.String(c.Bucket),
		Prefix:            aws.String(prefix),
		MaxKeys:           aws.Int32(int32(maxKeys)),
		ContinuationToken: continuationToken,
		StartAfter:        startAfterKey,
	}
	s3like.RecordAPICall(s3like.BackendS3, s3like.APICallListObjects)
	res, err := c.svc.ListObjectsV2(ctx, req)
	if err != nil {
		return nil, errors.Trace(err)
	}
	objects := make([]s3like.Object, 0, len(res.Contents))
	for _, obj := range res.Contents {
		objects = append(objects, s3like.Object{
			Key:  aws.ToString(obj.Key),
			Size: aws.ToInt64(obj.Size),
		})
	}
	return &s3like.ListResp{
		NextContinuationToken: res.NextContinuationToken,
		IsTruncated:           aws.ToBool(res.IsTruncated),
		Objects:               objects,
	}, nil
}

func (c *s3Client) CopyObject(ctx context.Context, params *s3like.CopyInput) error {
	fromKey := params.FromLoc.ObjectKey(params.FromKey)
	toKey := c.ObjectKey(params.ToKey)
	copyInput := &s3.CopyObjectInput{
		Bucket: aws.String(c.Bucket),
		// NOTE: Perhaps we need to allow copy cross regions / accounts.
		CopySource: aws.String(path.Join(params.FromLoc.Bucket, fromKey)),
		Key:        aws.String(toKey),
	}
	// CopyObject does not keep the source encryption; without these settings
	// the destination falls back to the bucket default.
	if sse := c.options.GetSse(); sse != "" {
		copyInput.ServerSideEncryption = types.ServerSideEncryption(sse)
	}
	if keyID := c.options.GetSseKmsKeyId(); keyID != "" {
		copyInput.SSEKMSKeyId = aws.String(keyID)
	}
	if encryptionContext := c.options.GetSseKmsEncryptionContext(); encryptionContext != "" {
		copyInput.SSEKMSEncryptionContext = aws.String(encryptionContext)
	}

	// We must use the client of the target region.
	_, err := c.svc.CopyObject(ctx, copyInput)
	return errors.Trace(err)
}

func (c *s3Client) MultipartWriter(ctx context.Context, name string) (objectio.Writer, error) {
	key := c.ObjectKey(name)
	input := &s3.CreateMultipartUploadInput{
		Bucket: aws.String(c.Bucket),
		Key:    aws.String(key),
	}
	if c.options.Acl != "" {
		input.ACL = types.ObjectCannedACL(c.options.Acl)
	}
	if c.options.Sse != "" {
		input.ServerSideEncryption = types.ServerSideEncryption(c.options.Sse)
	}
	if c.options.SseKmsKeyId != "" {
		input.SSEKMSKeyId = aws.String(c.options.SseKmsKeyId)
	}
	if encryptionContext := c.options.GetSseKmsEncryptionContext(); encryptionContext != "" {
		input.SSEKMSEncryptionContext = aws.String(encryptionContext)
	}
	if c.options.StorageClass != "" {
		input.StorageClass = types.StorageClass(c.options.StorageClass)
	}

	resp, err := c.svc.CreateMultipartUpload(ctx, input)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// A compatible service can return its canonical bucket instead of the alias
	// used to route the request. Keep the request identity for all later parts.
	return &multipartWriter{
		svc:           c.svc,
		bucket:        input.Bucket,
		key:           input.Key,
		uploadID:      resp.UploadId,
		completeParts: make([]types.CompletedPart, 0, 128),
		s3Compatible:  c.s3Compatible,
	}, nil
}

func (c *s3Client) getOrCreateUploader(partSize int64, concurrency int) *manager.Uploader {
	if partSize == 0 {
		partSize = manager.DefaultUploadPartSize
	}
	if concurrency == 0 {
		concurrency = manager.DefaultUploadConcurrency
	}
	key := uploaderKey{
		partSize:    partSize,
		concurrency: concurrency,
	}
	c.uploadersMu.Lock()
	defer c.uploadersMu.Unlock()
	if c.uploaders == nil {
		c.uploaders = make(map[uploaderKey]*manager.Uploader, 2)
	}
	if up, ok := c.uploaders[key]; ok {
		return up
	}
	up := manager.NewUploader(c.svc, func(u *manager.Uploader) {
		u.PartSize = partSize
		u.Concurrency = concurrency
		u.BufferProvider = manager.NewBufferedReadSeekerWriteToPool(concurrency * s3like.HardcodedChunkSize)
		if c.s3Compatible {
			u.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			u.ClientOptions = append(u.ClientOptions, withContentMD5)
		}
	})
	c.uploaders[key] = up
	return up
}

func (c *s3Client) MultipartUploader(name string, partSize int64, concurrency int) s3like.Uploader {
	up := c.getOrCreateUploader(partSize, concurrency)
	return &multipartUploader{
		uploader:                up,
		BucketPrefix:            c.BucketPrefix,
		key:                     c.ObjectKey(name),
		sse:                     c.options.GetSse(),
		sseKmsKeyID:             c.options.GetSseKmsKeyId(),
		sseKmsEncryptionContext: c.options.GetSseKmsEncryptionContext(),
	}
}

// withContentMD5 removes flexible checksum procedures from an operation,
// instead computing an MD5 checksum for the request payload.
func withContentMD5(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		_, _ = stack.Initialize.Remove("AWSChecksum:SetupInputContext")
		_, _ = stack.Build.Remove("AWSChecksum:RequestMetricsTracking")
		_, _ = stack.Finalize.Remove("AWSChecksum:ComputeInputPayloadChecksum")
		_, _ = stack.Finalize.Remove("addInputChecksumTrailer")
		return smithyhttp.AddContentChecksumMiddleware(stack)
	})
}

// multipartWriter does multi-part upload to s3.
type multipartWriter struct {
	svc           S3API
	bucket        *string
	key           *string
	uploadID      *string
	completeParts []types.CompletedPart
	s3Compatible  bool
}

// UploadPart update partial data to s3, we should call CreateMultipartUpload to start it,
// and call CompleteMultipartUpload to finish it.
func (u *multipartWriter) Write(ctx context.Context, data []byte) (int, error) {
	if len(u.completeParts)+1 > storeapi.MaxUploadParts {
		return 0, errors.Trace(storeapi.ErrExceedMaxUploadParts)
	}
	partInput := &s3.UploadPartInput{
		Body:          bytes.NewReader(data),
		Bucket:        u.bucket,
		Key:           u.key,
		PartNumber:    aws.Int32(int32(len(u.completeParts) + 1)),
		UploadId:      u.uploadID,
		ContentLength: aws.Int64(int64(len(data))),
	}

	var optFns []func(*s3.Options)
	if u.s3Compatible {
		optFns = []func(*s3.Options){withContentMD5}
	}
	uploadResult, err := u.svc.UploadPart(ctx, partInput, optFns...)
	if err != nil {
		return 0, errors.Trace(err)
	}
	u.completeParts = append(u.completeParts, types.CompletedPart{
		ETag:       uploadResult.ETag,
		PartNumber: partInput.PartNumber,
	})
	return len(data), nil
}

// Close complete multi upload request.
func (u *multipartWriter) Close(ctx context.Context) error {
	completeInput := &s3.CompleteMultipartUploadInput{
		Bucket:   u.bucket,
		Key:      u.key,
		UploadId: u.uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: u.completeParts,
		},
	}
	_, err := u.svc.CompleteMultipartUpload(ctx, completeInput)
	return errors.Trace(err)
}

type multipartUploader struct {
	uploader *manager.Uploader
	storeapi.BucketPrefix
	key                     string
	sse                     string
	sseKmsKeyID             string
	sseKmsEncryptionContext string
}

func (u *multipartUploader) Upload(ctx context.Context, rd io.Reader) error {
	upParams := &s3.PutObjectInput{
		Bucket: aws.String(u.Bucket),
		Key:    aws.String(u.key),
		Body:   rd,
	}
	if u.sse != "" {
		upParams.ServerSideEncryption = types.ServerSideEncryption(u.sse)
	}
	if u.sseKmsKeyID != "" {
		upParams.SSEKMSKeyId = aws.String(u.sseKmsKeyID)
	}
	if u.sseKmsEncryptionContext != "" {
		upParams.SSEKMSEncryptionContext = aws.String(u.sseKmsEncryptionContext)
	}
	_, err := u.uploader.Upload(ctx, upParams)
	if err != nil && strings.Contains(err.Error(), "MaxUploadParts") {
		return errors.Trace(storeapi.ErrExceedMaxUploadParts)
	}
	return errors.Trace(err)
}

func (c *s3Client) getOrCreatePartPool(partSize int64) *sync.Pool {
	c.uploadersMu.Lock()
	defer c.uploadersMu.Unlock()
	if c.partPools == nil {
		c.partPools = make(map[int64]*sync.Pool, 2)
	}
	if pool, ok := c.partPools[partSize]; ok {
		return pool
	}
	size := int(partSize)
	pool := &sync.Pool{
		New: func() any {
			b := make([]byte, 0, size)
			return &b
		},
	}
	c.partPools[partSize] = pool
	return pool
}

// ConcurrentMultipartWriter buffers incoming writes directly into pooled part
// slices and uploads full parts concurrently without io.Pipe or per-upload
// slice pools.
func (c *s3Client) ConcurrentMultipartWriter(ctx context.Context, name string, partSize int64, concurrency int) (objectio.Writer, error) {
	if partSize <= 0 {
		partSize = manager.DefaultUploadPartSize
	}
	if concurrency <= 0 {
		concurrency = manager.DefaultUploadConcurrency
	}
	uploadCtx, uploadCancel := context.WithCancel(ctx)
	return &concurrentMultipartWriter{
		cli:          c,
		name:         name,
		bucket:       aws.String(c.Bucket),
		key:          aws.String(c.ObjectKey(name)),
		partSize:     partSize,
		pool:         c.getOrCreatePartPool(partSize),
		sem:          make(chan struct{}, concurrency),
		uploadCtx:    uploadCtx,
		uploadCancel: uploadCancel,
		nextPartNum:  1,
	}, nil
}

type concurrentMultipartWriter struct {
	cli          *s3Client
	name         string
	bucket       *string
	key          *string
	uploadID     *string
	partSize     int64
	pool         *sync.Pool
	sem          chan struct{}
	uploadCtx    context.Context
	uploadCancel context.CancelFunc

	curBuf      *[]byte
	nextPartNum int32
	closed      bool

	wg      sync.WaitGroup
	partsMu sync.Mutex
	parts   []types.CompletedPart
	hasErr  atomic.Bool
	errMu   sync.Mutex
	err     error
}

func (w *concurrentMultipartWriter) getBuf() *[]byte {
	bp := w.pool.Get().(*[]byte)
	*bp = (*bp)[:0]
	return bp
}

func (w *concurrentMultipartWriter) putBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if cap(*bp) == int(w.partSize) {
		*bp = (*bp)[:0]
		w.pool.Put(bp)
	}
}

func (w *concurrentMultipartWriter) firstErr() error {
	if !w.hasErr.Load() {
		return nil
	}
	w.errMu.Lock()
	err := w.err
	w.errMu.Unlock()
	return err
}

func (w *concurrentMultipartWriter) setErr(err error) {
	if err == nil {
		return
	}
	w.errMu.Lock()
	if w.err == nil {
		w.err = err
		w.hasErr.Store(true)
		w.uploadCancel()
	}
	w.errMu.Unlock()
}

func (w *concurrentMultipartWriter) initMultipart(ctx context.Context) error {
	input := &s3.CreateMultipartUploadInput{
		Bucket: w.bucket,
		Key:    w.key,
	}
	if w.cli.options != nil {
		if w.cli.options.Acl != "" {
			input.ACL = types.ObjectCannedACL(w.cli.options.Acl)
		}
		if w.cli.options.Sse != "" {
			input.ServerSideEncryption = types.ServerSideEncryption(w.cli.options.Sse)
		}
		if w.cli.options.SseKmsKeyId != "" {
			input.SSEKMSKeyId = aws.String(w.cli.options.SseKmsKeyId)
		}
		if encryptionContext := w.cli.options.GetSseKmsEncryptionContext(); encryptionContext != "" {
			input.SSEKMSEncryptionContext = aws.String(encryptionContext)
		}
		if w.cli.options.StorageClass != "" {
			input.StorageClass = types.StorageClass(w.cli.options.StorageClass)
		}
	}
	resp, err := w.cli.svc.CreateMultipartUpload(ctx, input)
	if err != nil {
		return errors.Trace(err)
	}
	w.uploadID = resp.UploadId
	return nil
}

func (w *concurrentMultipartWriter) dispatchPart(ctx context.Context) error {
	if w.curBuf == nil || len(*w.curBuf) == 0 {
		return nil
	}
	if w.uploadID == nil {
		if err := w.initMultipart(ctx); err != nil {
			return err
		}
	}
	if int(w.nextPartNum) > storeapi.MaxUploadParts {
		return errors.Trace(storeapi.ErrExceedMaxUploadParts)
	}
	select {
	case w.sem <- struct{}{}:
	case <-ctx.Done():
		return errors.Trace(ctx.Err())
	case <-w.uploadCtx.Done():
		if err := w.firstErr(); err != nil {
			return err
		}
		return errors.Trace(w.uploadCtx.Err())
	}
	if err := w.firstErr(); err != nil {
		<-w.sem
		return err
	}
	partNum := w.nextPartNum
	w.nextPartNum++
	bp := w.curBuf
	w.curBuf = nil

	w.wg.Add(1)
	go func(partNum int32, bp *[]byte) {
		defer func() {
			w.putBuf(bp)
			<-w.sem
			w.wg.Done()
		}()
		if w.firstErr() != nil {
			return
		}
		data := *bp
		partInput := &s3.UploadPartInput{
			Body:          bytes.NewReader(data),
			Bucket:        w.bucket,
			Key:           w.key,
			PartNumber:    aws.Int32(partNum),
			UploadId:      w.uploadID,
			ContentLength: aws.Int64(int64(len(data))),
		}
		var optFns []func(*s3.Options)
		if w.cli.s3Compatible {
			optFns = []func(*s3.Options){withContentMD5}
		}
		res, err := w.cli.svc.UploadPart(w.uploadCtx, partInput, optFns...)
		if err != nil {
			w.setErr(errors.Trace(err))
			return
		}
		w.partsMu.Lock()
		w.parts = append(w.parts, types.CompletedPart{
			ETag:       res.ETag,
			PartNumber: aws.Int32(partNum),
		})
		w.partsMu.Unlock()
	}(partNum, bp)
	return nil
}

func (w *concurrentMultipartWriter) Write(ctx context.Context, p []byte) (int, error) {
	if err := w.firstErr(); err != nil {
		return 0, err
	}
	written := 0
	for len(p) > 0 {
		if w.curBuf == nil {
			w.curBuf = w.getBuf()
		}
		avail := int(w.partSize) - len(*w.curBuf)
		n := min(len(p), avail)
		*w.curBuf = append(*w.curBuf, p[:n]...)
		p = p[n:]
		written += n
		if len(*w.curBuf) == int(w.partSize) {
			if err := w.dispatchPart(ctx); err != nil {
				w.setErr(err)
				return written, err
			}
		}
	}
	return written, nil
}

func (w *concurrentMultipartWriter) Close(ctx context.Context) error {
	if w.closed {
		return nil
	}
	w.closed = true
	defer w.uploadCancel()

	// Single-part fast path: object smaller than partSize uploads in 1 PutObject RTT.
	if w.uploadID == nil {
		var data []byte
		if w.curBuf != nil {
			bp := w.curBuf
			w.curBuf = nil
			defer w.putBuf(bp)
			data = *bp
		}
		if err := w.firstErr(); err != nil {
			return err
		}
		return w.cli.PutObject(ctx, w.name, data)
	}

	if w.curBuf != nil {
		if len(*w.curBuf) > 0 && w.firstErr() == nil {
			if err := w.dispatchPart(ctx); err != nil {
				w.setErr(err)
			}
		}
		if w.curBuf != nil {
			w.putBuf(w.curBuf)
			w.curBuf = nil
		}
	}

	w.wg.Wait()
	if err := w.firstErr(); err != nil {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_, _ = w.cli.svc.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
			Bucket:   w.bucket,
			Key:      w.key,
			UploadId: w.uploadID,
		})
		return err
	}

	slices.SortFunc(w.parts, func(a, b types.CompletedPart) int {
		return cmp.Compare(aws.ToInt32(a.PartNumber), aws.ToInt32(b.PartNumber))
	})
	completeInput := &s3.CompleteMultipartUploadInput{
		Bucket:   w.bucket,
		Key:      w.key,
		UploadId: w.uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: w.parts,
		},
	}
	_, err := w.cli.svc.CompleteMultipartUpload(ctx, completeInput)
	return errors.Trace(err)
}
