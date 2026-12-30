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

package handler

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/soheilhy/cmux"
	"go.uber.org/zap"
)

type tlsConnCtxKey struct{}

// StatusConnContext is used as http.Server.ConnContext of the status server.
// The status listener is wrapped by cmux, so net/http cannot see the underlying
// *tls.Conn and req.TLS is always nil. Keep the TLS connection in the request
// context so that handlers can still get the verified client certificate.
func StatusConnContext(ctx context.Context, c net.Conn) context.Context {
	// Unwrap connection wrappers (cmux and the status listener) until the TLS
	// connection is found. The depth limit guards against wrapper cycles.
	for range 8 {
		switch conn := c.(type) {
		case *tls.Conn:
			return context.WithValue(ctx, tlsConnCtxKey{}, conn)
		case *cmux.MuxConn:
			c = conn.Conn
		case interface{ NetConn() net.Conn }:
			c = conn.NetConn()
		default:
			return ctx
		}
	}
	return ctx
}

// requestTLSState returns the TLS connection state of the request, falling back
// to the TLS connection recorded by StatusConnContext.
func requestTLSState(req *http.Request) *tls.ConnectionState {
	if req == nil {
		return nil
	}
	if req.TLS != nil {
		return req.TLS
	}
	if tc, ok := req.Context().Value(tlsConnCtxKey{}).(*tls.Conn); ok {
		state := tc.ConnectionState()
		if state.HandshakeComplete {
			return &state
		}
	}
	return nil
}

const (
	internalUserParam     = "username"
	defaultUserHost       = "%"
	auditRedactedPassword = "******"
	userAdminSessionAlias = "status-api"
	userAdminDeleteLock   = "tidb_status_api_user_admin_delete"

	auditCreateUserAction         = "STATUS API CREATE USER"
	auditResetPasswordAction      = "STATUS API RESET PASSWORD"
	auditDropUserAction           = "STATUS API DROP USER"
	auditGrantRoleAction          = "STATUS API GRANT ROLE"
	userAdminLockTimeoutInSeconds = 1
)

type resetPasswordRequest struct {
	NewPassword string `json:"new_password"`
}

type statusResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
}

type createUserRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type createUserResponse struct {
	Status    string `json:"status"`
	Username  string `json:"username"`
	CreatedAt string `json:"created_at"`
}

// UserResetPasswordHandler handles internal user password reset.
type UserResetPasswordHandler struct {
	store kv.Storage
	cfg   *config.Config
}

// NewUserResetPasswordHandler creates a new UserResetPasswordHandler.
func NewUserResetPasswordHandler(store kv.Storage, cfg *config.Config) *UserResetPasswordHandler {
	return &UserResetPasswordHandler{store: store, cfg: cfg}
}

// ServeHTTP implements http.Handler.
func (h UserResetPasswordHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	username := strings.TrimSpace(mux.Vars(req)[internalUserParam])
	auditStmt := buildAlterUserPasswordAuditSQL(username, defaultUserHost)
	if req.Method != http.MethodPost {
		err := errors.New("only POST is supported")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusMethodNotAllowed, err)
		return
	}
	if err := requireMTLS(req, h.cfg); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusForbidden, err)
		return
	}
	if username == "" {
		err := errors.New("missing username")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}

	var payload resetPasswordRequest
	if err := json.NewDecoder(req.Body).Decode(&payload); err != nil && err != io.EOF {
		wrapped := errors.Wrap(err, "invalid request body")
		auditUserAdminStmt(req, auditStmt, wrapped)
		WriteErrorWithCode(w, http.StatusBadRequest, wrapped)
		return
	}
	if strings.TrimSpace(payload.NewPassword) == "" {
		err := errors.New("missing new_password")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}

	ctx := kv.WithInternalSourceType(req.Context(), kv.InternalTxnOthers)
	se, err := session.CreateSession(h.store)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	defer se.Close()

	exists, err := userHostExists(ctx, se, username, defaultUserHost)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	if !exists {
		err := errors.New("user not found")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusNotFound, err)
		return
	}

	if _, err := se.ExecuteInternal(ctx, "ALTER USER %?@%? IDENTIFIED BY %?", username, defaultUserHost, payload.NewPassword); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	auditUserAdminStmt(req, auditStmt, nil)

	logutil.Logger(req.Context()).Info("internal user password reset", zap.String("user", username))

	WriteData(w, statusResponse{
		Status:  "success",
		Message: "Password reset done.",
	})
}

// UserDeleteHandler handles internal user deletion.
type UserDeleteHandler struct {
	store kv.Storage
	cfg   *config.Config
}

// NewUserDeleteHandler creates a new UserDeleteHandler.
func NewUserDeleteHandler(store kv.Storage, cfg *config.Config) *UserDeleteHandler {
	return &UserDeleteHandler{store: store, cfg: cfg}
}

// ServeHTTP implements http.Handler.
func (h UserDeleteHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	username := strings.TrimSpace(mux.Vars(req)[internalUserParam])
	auditStmt := buildDropUserAuditSQL(username)
	if req.Method != http.MethodDelete {
		err := errors.New("only DELETE is supported")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusMethodNotAllowed, err)
		return
	}
	if err := requireMTLS(req, h.cfg); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusForbidden, err)
		return
	}
	if username == "" {
		err := errors.New("missing username")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}

	ctx := kv.WithInternalSourceType(req.Context(), kv.InternalTxnOthers)
	releaseLock, err := acquireUserAdminDeleteLock(ctx, h.store, userAdminLockTimeoutInSeconds)
	if err != nil {
		statusCode := http.StatusInternalServerError
		if isUserAdminDeleteLockContention(err) {
			statusCode = http.StatusConflict
		}
		err = errors.Annotate(err, "failed to acquire user admin delete lock")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, statusCode, err)
		return
	}
	defer releaseLock()

	se, err := session.CreateSession(h.store)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	defer se.Close()

	exists, err := userHostExists(ctx, se, username, defaultUserHost)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	if !exists {
		auditUserAdminStmt(req, auditStmt, nil)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	loginCapableUsers, err := countLoginCapableUsers(ctx, se)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	if loginCapableUsers <= 1 {
		err := errors.New("user cannot be deleted: last user")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusConflict, err)
		return
	}

	if _, err := se.ExecuteInternal(ctx, "DROP USER %?@%?", username, defaultUserHost); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusConflict, err)
		return
	}
	auditUserAdminStmt(req, auditStmt, nil)

	logutil.Logger(req.Context()).Info("internal user deleted", zap.String("user", username))
	w.WriteHeader(http.StatusNoContent)
}

// UserCreateHandler handles internal user creation.
type UserCreateHandler struct {
	store kv.Storage
	cfg   *config.Config
}

// NewUserCreateHandler creates a new UserCreateHandler.
func NewUserCreateHandler(store kv.Storage, cfg *config.Config) *UserCreateHandler {
	return &UserCreateHandler{store: store, cfg: cfg}
}

// ServeHTTP implements http.Handler.
func (h UserCreateHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	auditStmt := auditCreateUserAction
	if req.Method != http.MethodPost {
		err := errors.New("only POST is supported")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusMethodNotAllowed, err)
		return
	}
	if err := requireMTLS(req, h.cfg); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusForbidden, err)
		return
	}

	var payload createUserRequest
	if err := json.NewDecoder(req.Body).Decode(&payload); err != nil && err != io.EOF {
		wrapped := errors.Wrap(err, "invalid request body")
		auditUserAdminStmt(req, auditStmt, wrapped)
		WriteErrorWithCode(w, http.StatusBadRequest, wrapped)
		return
	}

	username := strings.TrimSpace(payload.Username)
	password := payload.Password
	auditStmt = buildCreateUserAuditSQL(username, defaultUserHost)
	if username == "" || strings.TrimSpace(password) == "" {
		err := errors.New("missing username or password")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}

	ctx := kv.WithInternalSourceType(req.Context(), kv.InternalTxnOthers)
	se, err := session.CreateSession(h.store)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	defer se.Close()

	exists, err := userHostExists(ctx, se, username, defaultUserHost)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	if exists {
		err := errors.New("user already exists")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusConflict, err)
		return
	}

	if _, err := se.ExecuteInternal(ctx, "CREATE USER %?@%? IDENTIFIED BY %?", username, defaultUserHost, password); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		if terror.ErrorEqual(err, variable.ErrNotValidPassword) {
			WriteErrorWithCode(w, http.StatusBadRequest, err)
			return
		}
		if terror.ErrorEqual(err, exeerrors.ErrCannotUser) {
			WriteErrorWithCode(w, http.StatusConflict, err)
			return
		}
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	auditUserAdminStmt(req, auditStmt, nil)

	logutil.Logger(req.Context()).Info("internal user created", zap.String("user", username))

	resp := createUserResponse{
		Status:    "success",
		Username:  username,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}
	js, err := json.MarshalIndent(resp, "", " ")
	if err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set(HeaderContentType, ContentTypeJSON)
	w.WriteHeader(http.StatusCreated)
	_, err = w.Write(js)
	terror.Log(errors.Trace(err))
}

type bindRolesRequest struct {
	Roles []string `json:"roles"`
	Role  string   `json:"role"`
}

// UserRolesHandler handles internal role bindings.
type UserRolesHandler struct {
	store kv.Storage
	cfg   *config.Config
}

// NewUserRolesHandler creates a new UserRolesHandler.
func NewUserRolesHandler(store kv.Storage, cfg *config.Config) *UserRolesHandler {
	return &UserRolesHandler{store: store, cfg: cfg}
}

// ServeHTTP implements http.Handler.
func (h UserRolesHandler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	username := strings.TrimSpace(mux.Vars(req)[internalUserParam])
	auditStmt := auditGrantRoleAction
	if req.Method != http.MethodPost {
		err := errors.New("only POST is supported")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusMethodNotAllowed, err)
		return
	}
	if err := requireMTLS(req, h.cfg); err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusForbidden, err)
		return
	}
	if username == "" {
		err := errors.New("missing username")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}

	var payload bindRolesRequest
	if err := json.NewDecoder(req.Body).Decode(&payload); err != nil && err != io.EOF {
		wrapped := errors.Wrap(err, "invalid request body")
		auditUserAdminStmt(req, auditStmt, wrapped)
		WriteErrorWithCode(w, http.StatusBadRequest, wrapped)
		return
	}
	if payload.Role != "" {
		payload.Roles = append(payload.Roles, payload.Role)
	}
	roles := normalizeRoleList(payload.Roles)
	if len(roles) == 0 {
		err := errors.New("roles must not be empty")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}
	roleIdents, err := parseRoleList(roles)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusBadRequest, err)
		return
	}
	auditRoleName, auditRoleHost := roleIdents[0].name, roleIdents[0].host
	auditStmt = buildGrantRoleSQL(auditRoleName, auditRoleHost, username, defaultUserHost)

	ctx := kv.WithInternalSourceType(req.Context(), kv.InternalTxnOthers)
	se, err := session.CreateSession(h.store)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	defer se.Close()

	exists, err := userHostExists(ctx, se, username, defaultUserHost)
	if err != nil {
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusInternalServerError, err)
		return
	}
	if !exists {
		err := errors.New("user not found")
		auditUserAdminStmt(req, auditStmt, err)
		WriteErrorWithCode(w, http.StatusNotFound, err)
		return
	}

	for _, role := range roleIdents {
		stmtText := buildGrantRoleSQL(role.name, role.host, username, defaultUserHost)
		if _, err := se.ExecuteInternal(ctx, "GRANT %?@%? TO %?@%?", role.name, role.host, username, defaultUserHost); err != nil {
			auditUserAdminStmt(req, stmtText, err)
			WriteErrorWithCode(w, http.StatusInternalServerError, err)
			return
		}
		auditUserAdminStmt(req, stmtText, nil)
	}

	logutil.Logger(req.Context()).Info("internal roles granted",
		zap.String("user", username),
		zap.Strings("roles", roles))
	WriteData(w, statusResponse{
		Status:  "success",
		Message: "Roles granted to user.",
	})
}

type roleIdentity struct {
	name string
	host string
}

// acquireUserAdminDeleteLock holds an uncommitted pessimistic primary-key lock on
// mysql.tidb to serialize status-API user deletions without sharing mysql.advisory_locks.
func acquireUserAdminDeleteLock(ctx context.Context, store kv.Storage, timeoutSeconds int64) (func(), error) {
	lockSe, err := session.CreateSession(store)
	if err != nil {
		return nil, err
	}
	release := func() {
		rollbackCtx := kv.WithInternalSourceType(context.WithoutCancel(ctx), kv.InternalTxnOthers)
		_, rollbackErr := lockSe.ExecuteInternal(rollbackCtx, "ROLLBACK")
		terror.Log(rollbackErr)
		lockSe.Close()
	}
	if _, err := lockSe.ExecuteInternal(ctx, "SET innodb_lock_wait_timeout = %?", timeoutSeconds); err != nil {
		release()
		return nil, err
	}
	if _, err := lockSe.ExecuteInternal(ctx, "BEGIN PESSIMISTIC"); err != nil {
		release()
		return nil, err
	}
	if _, err := lockSe.ExecuteInternal(
		ctx,
		"INSERT INTO mysql.tidb (VARIABLE_NAME, VARIABLE_VALUE) VALUES (%?, '')",
		userAdminDeleteLock,
	); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func isUserAdminDeleteLockContention(err error) bool {
	if err == nil {
		return false
	}
	err = storeerr.ToTiDBErr(err)
	return storeerr.ErrLockWaitTimeout.Equal(err) ||
		storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err) ||
		exeerrors.ErrDeadlock.Equal(err) ||
		kv.ErrWriteConflict.Equal(err) ||
		kv.ErrWriteConflictInTiDB.Equal(err)
}

func userHostExists(ctx context.Context, se sessionapi.Session, username, host string) (bool, error) {
	rs, err := se.ExecuteInternal(ctx, "SELECT 1 FROM mysql.user WHERE User = %? AND Host = %? LIMIT 1", username, host)
	if err != nil {
		return false, err
	}
	if rs == nil {
		return false, nil
	}
	defer terror.Call(rs.Close)

	chk := rs.NewChunk(nil)
	if err := rs.Next(ctx, chk); err != nil {
		return false, err
	}
	return chk.NumRows() > 0, nil
}

func countLoginCapableUsers(ctx context.Context, se sessionapi.Session) (int, error) {
	rs, err := se.ExecuteInternal(ctx, "SELECT COUNT(*) FROM mysql.user WHERE Account_locked = 'N'")
	if err != nil {
		return 0, err
	}
	if rs == nil {
		return 0, nil
	}
	defer terror.Call(rs.Close)

	chk := rs.NewChunk(nil)
	if err := rs.Next(ctx, chk); err != nil {
		return 0, err
	}
	if chk.NumRows() == 0 {
		return 0, nil
	}
	return int(chk.GetRow(0).GetInt64(0)), nil
}

func normalizeRoleList(roles []string) []string {
	seen := make(map[string]struct{}, len(roles))
	out := make([]string, 0, len(roles))
	for _, role := range roles {
		role = strings.TrimSpace(role)
		if role == "" {
			continue
		}
		if _, ok := seen[role]; ok {
			continue
		}
		seen[role] = struct{}{}
		out = append(out, role)
	}
	return out
}

func parseRoleList(roles []string) ([]roleIdentity, error) {
	roleIdents := make([]roleIdentity, 0, len(roles))
	for _, role := range roles {
		roleName, roleHost, err := splitRole(role)
		if err != nil {
			return nil, err
		}
		roleIdents = append(roleIdents, roleIdentity{name: roleName, host: roleHost})
	}
	return roleIdents, nil
}

func splitRole(role string) (name string, host string, err error) {
	if strings.Count(role, "@") > 1 {
		return "", "", errors.Errorf("invalid role format %q", role)
	}
	at := strings.Index(role, "@")
	if at < 0 {
		return role, defaultUserHost, nil
	}
	if at == 0 || at == len(role)-1 {
		return "", "", errors.Errorf("invalid role format %q", role)
	}
	return role[:at], role[at+1:], nil
}

func requireMTLS(_ *http.Request, cfg *config.Config) error {
	// cmux may hide TLS state from net/http, so this check relies on the status
	// listener being configured to verify client certificate CNs.
	if cfg != nil && cfg.Security.ClusterSSLCA != "" && len(cfg.Security.ClusterVerifyCN) > 0 {
		return nil
	}
	return errors.New("client certificate invalid or missing (mTLS failure)")
}

func buildAlterUserPasswordSQL(username, host, password string) string {
	return sqlescape.MustEscapeSQL("ALTER USER %?@%? IDENTIFIED BY %?", username, host, password)
}

func buildAlterUserPasswordAuditSQL(username, host string) string {
	if strings.TrimSpace(username) == "" {
		return auditResetPasswordAction
	}
	return buildAlterUserPasswordSQL(username, host, auditRedactedPassword)
}

func buildCreateUserSQL(username, host, password string) string {
	return sqlescape.MustEscapeSQL("CREATE USER %?@%? IDENTIFIED BY %?", username, host, password)
}

func buildCreateUserAuditSQL(username, host string) string {
	if strings.TrimSpace(username) == "" {
		return auditCreateUserAction
	}
	return buildCreateUserSQL(username, host, auditRedactedPassword)
}

func buildDropUserSQL(username, host string) string {
	return sqlescape.MustEscapeSQL("DROP USER %?@%?", username, host)
}

func buildDropUserAuditSQL(username string) string {
	if strings.TrimSpace(username) == "" {
		return auditDropUserAction
	}
	return buildDropUserSQL(username, defaultUserHost)
}

func buildGrantRoleSQL(roleName, roleHost, username, userHost string) string {
	return sqlescape.MustEscapeSQL("GRANT %?@%? TO %?@%?", roleName, roleHost, username, userHost)
}

func auditUserAdminStmt(req *http.Request, stmtText string, err error) {
	extensions, extErr := extension.GetExtensions()
	if extErr != nil {
		logutil.Logger(req.Context()).Warn("failed to get extensions for audit log", zap.Error(extErr))
		return
	}
	sessExtensions := extensions.NewSessionExtensions()
	if sessExtensions == nil || !sessExtensions.HasStmtEventListeners() {
		return
	}

	stmtNode := parseStmtNode(stmtText)
	normalized, digest := parser.NormalizeDigest(stmtText)
	user, connInfo := auditUserFromRequest(req)
	info := &userAdminStmtEventInfo{
		user:          user,
		connInfo:      connInfo,
		sessionAlias:  userAdminSessionAlias,
		stmtNode:      stmtNode,
		originalText:  stmtText,
		normalizedSQL: normalized,
		digest:        digest,
		err:           err,
	}
	tp := extension.StmtSuccess
	if err != nil {
		tp = extension.StmtError
	}
	sessExtensions.OnStmtEvent(tp, info)
}

func parseStmtNode(sql string) ast.StmtNode {
	if strings.TrimSpace(sql) == "" {
		return nil
	}
	stmt, err := parser.New().ParseOneStmt(sql, "", "")
	if err != nil {
		return nil
	}
	// Clear ByAuthString/ByHashString so that audit extensions can log the
	// already-redacted HTTP API statement text instead of replacing it with only a
	// digest. Real passwords must never be passed to auditUserAdminStmt.
	switch n := stmt.(type) {
	case *ast.CreateUserStmt:
		for _, spec := range n.Specs {
			if spec.AuthOpt != nil {
				spec.AuthOpt.ByAuthString = false
				spec.AuthOpt.ByHashString = false
			}
		}
	case *ast.AlterUserStmt:
		for _, spec := range n.Specs {
			if spec.AuthOpt != nil {
				spec.AuthOpt.ByAuthString = false
				spec.AuthOpt.ByHashString = false
			}
		}
	}
	return stmt
}

func auditUserFromRequest(req *http.Request) (*auth.UserIdentity, *variable.ConnectionInfo) {
	if req == nil {
		return nil, nil
	}
	host, port := splitHostPort(req.RemoteAddr)
	user := clientCertCommonName(req)
	connType := variable.ConnTypeSocket
	if requestTLSState(req) != nil {
		connType = variable.ConnTypeTLS
	}
	connInfo := &variable.ConnectionInfo{
		User:           user,
		Host:           host,
		ClientIP:       host,
		ClientPort:     port,
		ConnectionType: connType,
	}
	userIdentity := &auth.UserIdentity{
		Username:     user,
		Hostname:     host,
		AuthUsername: user,
		AuthHostname: host,
	}
	return userIdentity, connInfo
}

func clientCertCommonName(req *http.Request) string {
	state := requestTLSState(req)
	if state == nil || len(state.PeerCertificates) == 0 {
		return ""
	}
	return state.PeerCertificates[0].Subject.CommonName
}

func splitHostPort(addr string) (host string, port string) {
	if addr == "" {
		return "", ""
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, ""
	}
	return host, port
}

type userAdminStmtEventInfo struct {
	user          *auth.UserIdentity
	activeRoles   []*auth.RoleIdentity
	currentDB     string
	connInfo      *variable.ConnectionInfo
	sessionAlias  string
	stmtNode      ast.StmtNode
	originalText  string
	normalizedSQL string
	digest        *parser.Digest
	err           error
}

func (i *userAdminStmtEventInfo) User() *auth.UserIdentity {
	return i.user
}

func (i *userAdminStmtEventInfo) ActiveRoles() []*auth.RoleIdentity {
	return i.activeRoles
}

func (i *userAdminStmtEventInfo) CurrentDB() string {
	return i.currentDB
}

func (i *userAdminStmtEventInfo) ConnectionInfo() *variable.ConnectionInfo {
	return i.connInfo
}

func (i *userAdminStmtEventInfo) SessionAlias() string {
	return i.sessionAlias
}

func (i *userAdminStmtEventInfo) StmtNode() ast.StmtNode {
	return i.stmtNode
}

func (*userAdminStmtEventInfo) ExecuteStmtNode() *ast.ExecuteStmt {
	return nil
}

func (*userAdminStmtEventInfo) ExecutePreparedStmt() ast.StmtNode {
	return nil
}

func (*userAdminStmtEventInfo) PreparedParams() []types.Datum {
	return nil
}

func (i *userAdminStmtEventInfo) OriginalText() string {
	return i.originalText
}

func (i *userAdminStmtEventInfo) SQLDigest() (normalized string, digest *parser.Digest) {
	return i.normalizedSQL, i.digest
}

func (*userAdminStmtEventInfo) AffectedRows() uint64 {
	return 0
}

func (*userAdminStmtEventInfo) RelatedTables() []stmtctx.TableEntry {
	return nil
}

func (i *userAdminStmtEventInfo) GetError() error {
	return i.err
}
