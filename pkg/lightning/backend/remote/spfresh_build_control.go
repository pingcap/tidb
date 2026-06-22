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

package remote

import (
	"bytes"
	"context"
	"encoding/json"
	stdErrors "errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/pingcap/errors"
	"github.com/prometheus/client_golang/prometheus"
)

type spfreshBuildControlSender func(
	context.Context,
	*http.Client,
	string,
	string,
	[]byte,
	map[string]string,
	prometheus.Counter,
) (*http.Response, error)

// SPFreshControlSendError wraps failures that happen while sending an SPFresh
// lifecycle request before any HTTP response is available.
type SPFreshControlSendError struct {
	Method string
	URL    string
	Err    error
}

func (e *SPFreshControlSendError) Error() string {
	return fmt.Sprintf("failed to send SPFresh build control request %s %s: %v", e.Method, e.URL, e.Err)
}

func (e *SPFreshControlSendError) Unwrap() error {
	return e.Err
}

func sendSPFreshBuildControlRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	taskID string,
	controlQuery string,
	body []byte,
	headers map[string]string,
	operation string,
	sendControlRequest spfreshBuildControlSender,
) ([]byte, error) {
	if httpClient == nil {
		return nil, errors.Errorf("spfresh build %s requires http client", operation)
	}
	if taskID == "" {
		return nil, errors.Errorf("spfresh build %s requires task ID", operation)
	}
	addr := strings.TrimSuffix(workerURL, "/")
	if addr == "" {
		return nil, errors.Errorf("spfresh build %s requires worker URL", operation)
	}

	values := url.Values{}
	values.Set("cluster_id", fmt.Sprintf("%d", clusterID))
	values.Set("task_id", taskID)
	if controlQuery != "" {
		controlValues, err := url.ParseQuery(controlQuery)
		if err != nil {
			return nil, err
		}
		for key, vals := range controlValues {
			for _, val := range vals {
				values.Add(key, val)
			}
		}
	}
	requestURL := fmt.Sprintf("%s/spfresh/build?%s", addr, values.Encode())
	resp, err := sendControlRequest(ctx, httpClient, method, requestURL, body, headers, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxSPFreshControlErrorBodyBytes))
		trimmed := strings.TrimSpace(string(msg))
		return nil, errors.WithStack(&SPFreshControlRequestError{
			Operation:  operation,
			Status:     resp.Status,
			StatusCode: resp.StatusCode,
			Body:       trimmed,
		})
	}
	return io.ReadAll(resp.Body)
}

func sendLongSPFreshBuildControlRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	taskID string,
	controlQuery string,
	body []byte,
	headers map[string]string,
	operation string,
) ([]byte, error) {
	return sendSPFreshBuildControlRequest(
		ctx,
		httpClient,
		method,
		workerURL,
		clusterID,
		taskID,
		controlQuery,
		body,
		headers,
		operation,
		sendLongOwnerBoundRequestWithRetryWithHeaders,
	)
}

func sendShortSPFreshBuildControlRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	taskID string,
	controlQuery string,
	body []byte,
	headers map[string]string,
	operation string,
) ([]byte, error) {
	return sendSPFreshBuildControlRequest(
		ctx,
		httpClient,
		method,
		workerURL,
		clusterID,
		taskID,
		controlQuery,
		body,
		headers,
		operation,
		sendShortOwnerBoundRequestWithRetryWithHeaders,
	)
}

func sendOneShotSPFreshBuildControlRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	url string,
	data []byte,
	headers map[string]string,
	_ prometheus.Counter,
) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	for key, val := range headers {
		req.Header.Set(key, val)
	}
	client := *httpClient
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, &SPFreshControlSendError{
			Method: method,
			URL:    url,
			Err:    err,
		}
	}
	return resp, nil
}

func sendOneShotSPFreshBuildControlRequestWithBody(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	taskID string,
	controlQuery string,
	body []byte,
	headers map[string]string,
	operation string,
) ([]byte, error) {
	return sendSPFreshBuildControlRequest(
		ctx,
		httpClient,
		method,
		workerURL,
		clusterID,
		taskID,
		controlQuery,
		body,
		headers,
		operation,
		sendOneShotSPFreshBuildControlRequest,
	)
}

func sendSPFreshBuildCommitRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	body []byte,
	headers map[string]string,
	operation string,
	sendControlRequest spfreshBuildControlSender,
) ([]byte, error) {
	if httpClient == nil {
		return nil, errors.Errorf("spfresh build %s requires http client", operation)
	}
	addr := strings.TrimSuffix(workerURL, "/")
	if addr == "" {
		return nil, errors.Errorf("spfresh build %s requires worker URL", operation)
	}

	requestURL := fmt.Sprintf("%s/spfresh/build/commit?cluster_id=%d", addr, clusterID)
	resp, err := sendControlRequest(ctx, httpClient, method, requestURL, body, headers, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxSPFreshControlErrorBodyBytes))
		trimmed := strings.TrimSpace(string(msg))
		return nil, errors.WithStack(&SPFreshControlRequestError{
			Operation:  operation,
			Status:     resp.Status,
			StatusCode: resp.StatusCode,
			Body:       trimmed,
		})
	}
	return io.ReadAll(resp.Body)
}

func sendLongSPFreshBuildCommitRequest(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	body []byte,
	headers map[string]string,
	operation string,
) ([]byte, error) {
	return sendSPFreshBuildCommitRequest(
		ctx,
		httpClient,
		method,
		workerURL,
		clusterID,
		body,
		headers,
		operation,
		sendLongOwnerBoundRequestWithRetryWithHeaders,
	)
}

func sendOneShotSPFreshBuildCommitRequestWithBody(
	ctx context.Context,
	httpClient *http.Client,
	method string,
	workerURL string,
	clusterID uint64,
	body []byte,
	headers map[string]string,
	operation string,
) ([]byte, error) {
	return sendSPFreshBuildCommitRequest(
		ctx,
		httpClient,
		method,
		workerURL,
		clusterID,
		body,
		headers,
		operation,
		sendOneShotSPFreshBuildControlRequest,
	)
}

func validateSPFreshBuildSealedResponse(body []byte, operation string) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	var states struct {
		Status   string `json:"status"`
		Finished bool   `json:"finished"`
		Error    string `json:"error"`
	}
	if err := json.Unmarshal(body, &states); err != nil {
		return err
	}
	if states.Error != "" {
		return errors.Errorf("SPFresh build %s failed: %s", operation, states.Error)
	}
	if strings.EqualFold(states.Status, "sealed") || strings.EqualFold(states.Status, "finished") {
		return nil
	}
	if states.Finished && states.Status == "" {
		return nil
	}
	return errors.Errorf("SPFresh build %s returned status %q, want sealed", operation, states.Status)
}

func validateSPFreshBuildReadyResponse(body []byte, operation string) error {
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	var states struct {
		Status string `json:"status"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(body, &states); err != nil {
		return err
	}
	if states.Error != "" {
		return errors.Errorf("SPFresh build %s failed: %s", operation, states.Error)
	}
	if strings.EqualFold(states.Status, "ready") {
		return nil
	}
	return errors.Errorf("SPFresh build %s returned status %q, want ready", operation, states.Status)
}

// IsRetryableSPFreshBuildCommitError reports whether a routed commit may be
// retried on another configured TiKV API service endpoint.
func IsRetryableSPFreshBuildCommitError(err error) bool {
	if stdErrors.Is(err, context.Canceled) || stdErrors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var sendErr *SPFreshControlSendError
	if stdErrors.As(err, &sendErr) {
		return true
	}
	var controlErr *SPFreshControlRequestError
	if stdErrors.As(err, &controlErr) {
		return retryableOwnerBoundHTTPStatusCode(controlErr.StatusCode)
	}
	return false
}
