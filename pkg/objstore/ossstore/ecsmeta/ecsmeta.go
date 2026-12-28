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

// Package ecsmeta accesses Alibaba Cloud ECS metadata using IMDSv2 tokens when available.
// It falls back to tokenless IMDSv1 requests when the token endpoint is unsupported.
// Set ALIBABA_CLOUD_IMDSV1_DISABLED=true to require token authentication.
package ecsmeta

import (
	"bytes"
	"context"
	"encoding/json"
	goerrors "errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/pingcap/errors"
)

// IP is the instance-local ECS metadata address.
const IP = "100.100.100.200"

// Client reads Alibaba Cloud instance metadata.
type Client struct {
	endpoint string
}

// NewClient always targets the instance-local service, independent of the storage endpoint.
func NewClient() *Client {
	return &Client{endpoint: "http://" + IP}
}

const (
	requestTimeout = 10 * time.Second
	lookupTimeout  = 30 * time.Second
)

// Keep tokens and credentials on the instance even when HTTP_PROXY is set.
var httpClient = &http.Client{
	Transport: &http.Transport{
		// net/http can continue dialing after the request context is canceled.
		DialContext:     (&net.Dialer{Timeout: requestTimeout}).DialContext,
		IdleConnTimeout: 30 * time.Second,
	},
	Timeout:       requestTimeout,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// RegionID returns the region of the current ECS instance.
func (c *Client) RegionID(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	session, err := c.newSession(ctx)
	if err != nil {
		return "", errors.Trace(err)
	}
	region, err := session.get(ctx, "region", "region-id")
	return string(region), errors.Trace(err)
}

// Credentials holds temporary ECS RAM role credentials and their expiration.
type Credentials struct {
	AccessKeyID     string `json:"AccessKeyId"`
	AccessKeySecret string
	SecurityToken   string
	Expiration      time.Time
}

// RAMRoleCredentials shares one IMDSv2 token for role discovery and credential retrieval.
// If the token endpoint is unsupported, it uses IMDSv1 when permitted.
func (c *Client) RAMRoleCredentials(ctx context.Context) (Credentials, error) {
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	session, err := c.newSession(ctx)
	if err != nil {
		return Credentials{}, errors.Trace(err)
	}
	const rolePath = "ram/security-credentials/"
	role, err := session.get(ctx, "role name", rolePath)
	if err != nil {
		return Credentials{}, errors.Annotate(err, "failed to get ECS RAM role name")
	}
	body, err := session.get(ctx, "credentials", rolePath+url.PathEscape(string(role)))
	if err != nil {
		return Credentials{}, errors.Annotate(err, "failed to get ECS RAM credentials")
	}

	// Never include the response body or a parser error containing its values.
	var cred struct {
		Code string
		Credentials
	}
	if json.Unmarshal(body, &cred) != nil || !strings.EqualFold(cred.Code, "Success") ||
		cred.AccessKeyID == "" || cred.AccessKeySecret == "" || cred.SecurityToken == "" || cred.Expiration.IsZero() {
		return Credentials{}, errors.Trace(errInvalidCredentials)
	}
	return cred.Credentials, nil
}

// A session shares a short-lived IMDSv2 token across one metadata lookup.
type session struct {
	endpoint string
	token    string
}

func (c *Client) newSession(ctx context.Context) (*session, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.endpoint+"/latest/api/token", nil)
	if err != nil {
		return nil, errors.Trace(err)
	}
	req.Header.Set("X-aliyun-ecs-metadata-token-ttl-seconds", "120")
	token, err := request(req, "token")
	if err != nil {
		return nil, errors.Annotate(err, "failed to get ECS metadata token")
	}
	return &session{endpoint: c.endpoint, token: string(token)}, nil
}

func (s *session) get(ctx context.Context, operation, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.endpoint+"/latest/meta-data/"+path, nil)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if s.token != "" {
		req.Header.Set("X-aliyun-ecs-metadata-token", s.token)
	}
	return request(req, operation)
}

var errInvalidCredentials = goerrors.New("invalid ECS RAM credentials response")

type statusError struct {
	operation string
	code      int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("ECS metadata service returned HTTP %d", e.code)
}

// FailureReason returns a log-safe summary without URLs, response bodies or raw errors.
func FailureReason(err error) string {
	var status *statusError
	var netErr net.Error
	switch {
	case goerrors.As(err, &status):
		return fmt.Sprintf("%s: HTTP %d", status.operation, status.code)
	case goerrors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case goerrors.Is(err, context.Canceled):
		return "canceled"
	case goerrors.Is(err, errInvalidCredentials):
		return errInvalidCredentials.Error()
	default:
		return "metadata request failed"
	}
}

func request(req *http.Request, operation string) ([]byte, error) {
	// Preserve the OSS SDK's three attempts on transport failures.
	var resp *http.Response
	var err error
	for attempt := 1; ; attempt++ {
		resp, err = httpClient.Do(req)
		if err == nil {
			break
		}
		if attempt == 3 {
			return nil, errors.Trace(err)
		}
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	defer resp.Body.Close()
	// Allow IMDSv1 only when the token endpoint is unsupported and the
	// credentials SDK's IMDSv1 policy permits it.
	if req.Method == http.MethodPut && !strings.EqualFold(os.Getenv("ALIBABA_CLOUD_IMDSV1_DISABLED"), "true") {
		switch resp.StatusCode {
		case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return nil, nil
		}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{operation: operation, code: resp.StatusCode}
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, errors.Trace(err)
	}
	value := bytes.TrimSpace(body)
	if len(value) == 0 {
		return nil, errors.New("empty ECS metadata response")
	}
	return value, nil
}
