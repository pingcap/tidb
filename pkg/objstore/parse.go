// Copyright 2020 PingCAP, Inc.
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

package objstore

import (
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	"github.com/pingcap/tidb/pkg/objstore/s3like"
	"github.com/pingcap/tidb/pkg/parser/ast"
)

// BackendOptions further configures the storage backend not expressed by the
// storage URL.
type BackendOptions struct {
	S3     s3like.S3BackendOptions `json:"s3" toml:"s3"`
	GCS    GCSBackendOptions       `json:"gcs" toml:"gcs"`
	Azblob AzblobBackendOptions    `json:"azblob" toml:"azblob"`
}

// Redacted returns a copy of the options with the credentials masked, so that
// the options can be logged. The receiver is not modified.
func (o BackendOptions) Redacted() BackendOptions {
	o.S3.AccessKey = maskIfSet(o.S3.AccessKey)
	o.S3.SecretAccessKey = maskIfSet(o.S3.SecretAccessKey)
	o.S3.SessionToken = maskIfSet(o.S3.SessionToken)
	o.S3.SseKmsContext = maskIfSet(o.S3.SseKmsContext)
	o.Azblob.AccountKey = maskIfSet(o.Azblob.AccountKey)
	o.Azblob.SASToken = maskIfSet(o.Azblob.SASToken)
	o.Azblob.EncryptionKey = maskIfSet(o.Azblob.EncryptionKey)
	// A SAS token or userinfo may be written into the endpoint.
	o.S3.Endpoint = redactEndpoint(o.S3.Endpoint)
	o.GCS.Endpoint = redactEndpoint(o.GCS.Endpoint)
	o.Azblob.Endpoint = redactEndpoint(o.Azblob.Endpoint)
	return o
}

// Unlike storage URLs, endpoints cannot be local paths. Require a scheme and
// host so that RedactURL cannot return malformed credential-bearing input as-is.
func redactEndpoint(endpoint string) string {
	if endpoint == "" {
		return ""
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return InvalidURLPlaceholder
	}
	return RedactURL(endpoint)
}

// maskIfSet masks a credential, leaving an unset one empty so that the
// redacted output does not suggest that it is configured.
func maskIfSet(secret string) string {
	if secret == "" {
		return ""
	}
	return ast.RedactedValue
}

// InvalidURLPlaceholder replaces a value that cannot be parsed as a URL.
const InvalidURLPlaceholder = ast.InvalidURLPlaceholder

// RedactURL masks the credentials in a storage URL or endpoint so that it can
// be put into logs and error messages. An unparseable value is replaced by
// InvalidURLPlaceholder, userinfo and fragments are removed, and queries are
// dropped unless the scheme has a safe query allowlist in ast.RedactURL.
// A value with neither "://" nor "?" is a local path and is returned unchanged.
func RedactURL(rawURL string) string {
	return ast.RedactURL(rawURL)
}

// ParseRawURL parse raw url to url object.
func ParseRawURL(rawURL string) (*url.URL, error) {
	// https://github.com/pingcap/br/issues/603
	// In aws the secret key may contain '/+=' and '+' has a special meaning in URL.
	// Replace "+" by "%2B" here to avoid this problem.
	rawURL = strings.ReplaceAll(rawURL, "+", "%2B")
	u, err := url.Parse(rawURL)
	if err != nil {
		// Both url.Error and its inner reason may carry the whole URL or fragments of it.
		return nil, errors.Annotate(berrors.ErrStorageInvalidConfig, "parse storage URL failed: invalid format")
	}
	return u, nil
}

// ParseBackendFromURL constructs a structured backend description from the
// *url.URL.
func ParseBackendFromURL(u *url.URL, options *BackendOptions) (*backuppb.StorageBackend, error) {
	return parseBackend(u, "", options)
}

// ParseBackend constructs a structured backend description from the
// storage URL.
func ParseBackend(rawURL string, options *BackendOptions) (*backuppb.StorageBackend, error) {
	if len(rawURL) == 0 {
		return nil, errors.Annotate(berrors.ErrStorageInvalidConfig, "empty store is not allowed")
	}
	u, err := ParseRawURL(rawURL)
	if err != nil {
		return nil, errors.Trace(err)
	}
	return parseBackend(u, rawURL, options)
}

func parseBackend(u *url.URL, rawURL string, options *BackendOptions) (*backuppb.StorageBackend, error) {
	if rawURL == "" {
		// try to handle hdfs for ParseBackendFromURL caller
		rawURL = u.String()
	}
	switch u.Scheme {
	case "":
		absPath, err := filepath.Abs(rawURL)
		if err != nil {
			return nil, errors.Annotatef(berrors.ErrStorageInvalidConfig, "covert data-source-dir '%s' to absolute path failed", rawURL)
		}
		local := &backuppb.Local{Path: absPath}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_Local{Local: local}}, nil

	case "local", "file":
		local := &backuppb.Local{Path: u.Path}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_Local{Local: local}}, nil

	case "hdfs":
		hdfs := &backuppb.HDFS{Remote: rawURL}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_Hdfs{Hdfs: hdfs}}, nil

	case "noop":
		noop := &backuppb.Noop{}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_Noop{Noop: noop}}, nil

	case "s3", "ks3", "oss", "tos":
		if u.Host == "" {
			return nil, errors.Annotatef(berrors.ErrStorageInvalidConfig, "please specify the bucket for s3 in %s", RedactURL(rawURL))
		}
		prefix := strings.Trim(u.Path, "/")
		s3 := &backuppb.S3{Bucket: u.Host, Prefix: prefix}
		var s3Options s3like.S3BackendOptions = s3like.S3BackendOptions{ForcePathStyle: true}
		if options != nil {
			s3Options = options.S3
		}
		if err := ExtractQueryParameters(u, &s3Options); err != nil {
			return nil, errors.Trace(err)
		}
		if u.Scheme == "tos" {
			s3Options.Provider = s3like.TOSProvider
			s3Options.ForcePathStyle = false
		} else {
			s3Options.SetForcePathStyle(rawURL)
		}
		if err := s3Options.Apply(s3); err != nil {
			return nil, errors.Trace(err)
		}
		if u.Scheme == "ks3" {
			s3.Provider = s3like.KS3SDKProvider
		} else if u.Scheme == "oss" {
			s3.Provider = s3like.OSSProvider
		}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_S3{S3: s3}}, nil

	case "gs", "gcs":
		if u.Host == "" {
			return nil, errors.Annotatef(berrors.ErrStorageInvalidConfig, "please specify the bucket for gcs in %s", RedactURL(rawURL))
		}
		prefix := strings.Trim(u.Path, "/")
		gcs := &backuppb.GCS{Bucket: u.Host, Prefix: prefix}
		var gcsOptions GCSBackendOptions
		if options != nil {
			gcsOptions = options.GCS
		}
		if err := ExtractQueryParameters(u, &gcsOptions); err != nil {
			return nil, errors.Trace(err)
		}
		if err := gcsOptions.apply(gcs); err != nil {
			return nil, errors.Trace(err)
		}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_Gcs{Gcs: gcs}}, nil

	case "azure", "azblob":
		if u.Host == "" {
			return nil, errors.Annotatef(berrors.ErrStorageInvalidConfig, "please specify the bucket for azblob in %s", RedactURL(rawURL))
		}
		prefix := strings.Trim(u.Path, "/")
		azblob := &backuppb.AzureBlobStorage{Bucket: u.Host, Prefix: prefix}
		var azblobOptions AzblobBackendOptions
		if options != nil {
			azblobOptions = options.Azblob
		}
		if err := ExtractQueryParameters(u, &azblobOptions); err != nil {
			return nil, errors.Trace(err)
		}
		if err := azblobOptions.apply(azblob); err != nil {
			return nil, errors.Trace(err)
		}
		return &backuppb.StorageBackend{Backend: &backuppb.StorageBackend_AzureBlobStorage{AzureBlobStorage: azblob}}, nil
	default:
		return nil, errors.Annotatef(berrors.ErrStorageInvalidConfig, "storage %s not support yet", u.Scheme)
	}
}

// ParseQuery decodes all storage options without exposing query values in errors.
func ParseQuery(u *url.URL) (url.Values, error) {
	// URL.Query silently drops options it cannot decode, such as sse-kms-context.
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		// The decoder error may quote part of the query.
		return nil, errors.Annotate(berrors.ErrStorageInvalidConfig, "parse storage URL query failed: invalid format")
	}
	return values, nil
}

// ExtractQueryParameters moves the query parameters of the URL into the options
// using reflection.
//
// The options must be a pointer to a struct which contains only string or bool
// fields (more types will be supported in the future), and tagged for JSON
// serialization.
//
// All of the URL's query parameters will be removed after calling this method.
// It returns an error, leaving the options unchanged, if the query cannot be
// decoded.
func ExtractQueryParameters(u *url.URL, options any) error {
	values, err := ParseQuery(u)
	if err != nil {
		return err
	}

	type field struct {
		index int
		kind  reflect.Kind
	}

	// First, find all JSON fields in the options struct type.
	o := reflect.Indirect(reflect.ValueOf(options))
	ty := o.Type()
	numFields := ty.NumField()
	tagToField := make(map[string]field, numFields)
	for i := range numFields {
		f := ty.Field(i)
		tag := f.Tag.Get("json")
		tagToField[tag] = field{index: i, kind: f.Type.Kind()}
	}

	// Then, read content from the URL into the options.
	for key, params := range values {
		if len(params) == 0 {
			continue
		}
		param := params[0]
		normalizedKey := NormalizeQueryParameterKey(key)
		if f, ok := tagToField[normalizedKey]; ok {
			field := o.Field(f.index)
			switch f.kind {
			case reflect.Bool:
				if v, e := strconv.ParseBool(param); e == nil {
					field.SetBool(v)
				}
			case reflect.String:
				field.SetString(param)
			default:
				panic("BackendOption introduced an unsupported kind, please handle it! " + f.kind.String())
			}
		}
	}

	// Clean up the URL finally.
	u.RawQuery = ""
	return nil
}

// NormalizeQueryParameterKey normalizes object storage URL query parameter keys
// to match backend option tags.
func NormalizeQueryParameterKey(key string) string {
	return strings.ToLower(strings.ReplaceAll(key, "_", "-"))
}

// FormatBackendURL obtains the raw URL which can be used the reconstruct the
// backend. The returned URL does not contain options for further configurating
// the backend. This is to avoid exposing secret tokens.
func FormatBackendURL(backend *backuppb.StorageBackend) (u url.URL) {
	switch b := backend.Backend.(type) {
	case *backuppb.StorageBackend_Local:
		u.Scheme = "local"
		u.Path = b.Local.Path
	case *backuppb.StorageBackend_Noop:
		u.Scheme = "noop"
		u.Path = "/"
	case *backuppb.StorageBackend_S3:
		switch b.S3.Provider {
		case s3like.TOSProvider:
			u.Scheme = "tos"
		case s3like.OSSProvider:
			u.Scheme = "oss"
		case s3like.KS3SDKProvider:
			u.Scheme = "ks3"
		default:
			u.Scheme = "s3"
		}
		u.Host = b.S3.Bucket
		u.Path = b.S3.Prefix
	case *backuppb.StorageBackend_Gcs:
		u.Scheme = "gcs"
		u.Host = b.Gcs.Bucket
		u.Path = b.Gcs.Prefix
	case *backuppb.StorageBackend_AzureBlobStorage:
		u.Scheme = "azure"
		u.Host = b.AzureBlobStorage.Bucket
		u.Path = b.AzureBlobStorage.Prefix
	}
	return
}

// IsLocalPath returns true if the path is a local file path.
func IsLocalPath(p string) (bool, error) {
	u, err := url.Parse(p)
	if err != nil {
		return false, errors.Annotate(berrors.ErrStorageInvalidConfig, "invalid storage URL")
	}
	return IsLocal(u), nil
}

// IsLocal returns true if the URL is a local file path.
func IsLocal(u *url.URL) bool {
	return u.Scheme == "local" || u.Scheme == "file" || u.Scheme == ""
}

// usesCredentialsFile reports whether parsing a GCS backend can read a server
// file. Check all aliases before ExtractQueryParameters selects a value.
func usesCredentialsFile(u *url.URL) bool {
	if u.Scheme != "gs" && u.Scheme != "gcs" {
		return false
	}
	values, err := ParseQuery(u)
	if err != nil {
		// The backend rejects malformed queries before applying any options.
		return false
	}
	for key, params := range values {
		if NormalizeQueryParameterKey(key) != "credentials-file" {
			continue
		}
		for _, param := range params {
			if param != "" {
				return true
			}
		}
	}
	return false
}

// ImportUsesCredentialsFile checks the source and explicit cloud_storage_uri,
// excluding the administrator-configured default. A nil source denotes a client file.
func ImportUsesCredentialsFile(source *url.URL, options []*ast.LoadDataOpt) bool {
	if source != nil && usesCredentialsFile(source) {
		return true
	}
	// Options are literals. Leave malformed values to normal option validation.
	for _, opt := range options {
		if opt.Name != ast.CloudStorageURI {
			continue
		}
		if value, ok := opt.Value.(ast.ValueExpr); ok {
			u, err := ParseRawURL(value.GetString())
			if err == nil && usesCredentialsFile(u) {
				return true
			}
		}
	}
	return false
}

// IsS3Like returns true if the URL is an S3 like store URL.
func IsS3Like(u *url.URL) bool {
	return u.Scheme == "s3" || u.Scheme == "ks3" || u.Scheme == "oss" || u.Scheme == "tos"
}
