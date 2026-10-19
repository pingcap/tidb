// Copyright 2023-2023 PingCAP Xingchen (Beijing) Technology Co., Ltd.

package server

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

var (
	sqlInsertLoginHistory = `insert into mysql.LOGIN_HISTORY(Time, Server_host, User, User_host, DB, Connection_id, Result, Client_host, Detail) values (%?, %?, %?, %?, %?, %?, %?, %?, %?)`
	sqlQueryHistoryQuery  = `(select TIME,SERVER_HOST,USER,DB,CONNECTION_ID,RESULT,
            CLIENT_HOST from mysql.login_history
            where result ='success' and user = %? and user_host = %? order by time desc limit 1)
            union all
            (select TIME,SERVER_HOST,USER,DB,CONNECTION_ID,RESULT,
            CLIENT_HOST from mysql.login_history
            where result ='fail' and user = %? and user_host = %? order by time desc limit 1);`
)

// insertLoginRecords inserts a record into mysql.login_history.
func insertLoginRecords(ctx context.Context, conn *clientConn, user *auth.UserIdentity, result error) error {
	r := "success"
	detail := ""
	if result != nil {
		r = "fail"
		detail = result.Error()
	}

	dom := domain.GetDomain(conn.ctx.Session.(sessionctx.Context))
	sysSessionPool := dom.SysSessionPool()
	currentCtx, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(currentCtx)

	userName, userHost := user.Username, user.Hostname
	if result == nil {
		userName, userHost = user.AuthUsername, user.AuthHostname
	}
	cur := time.Now().Format("2006-01-02 15:04:05.999999")
	sql := new(strings.Builder)
	sqlescape.MustFormatSQL(sql, sqlInsertLoginHistory,
		cur, conn.serverHost, userName, userHost, conn.dbname, conn.connectionID, r, conn.peerHost, detail)

	kvCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	exec := currentCtx.(sessionctx.Context).GetSQLExecutor()
	_, err = exec.(sqlexec.SQLExecutor).ExecuteInternal(kvCtx, sql.String())
	return err
}

func enableLogHistory() bool {
	return variable.EnableLoginHistory.Load()
}

func insertLoginHistoryTable(ctx context.Context, conn *clientConn, user *auth.UserIdentity, result error) error {
	if !enableLogHistory() {
		return nil
	}

	return insertLoginRecords(ctx, conn, user, result)
}

type userLoginHistory struct {
	time       string
	host       string
	user       string
	db         string
	result     string
	clientHost string
}

func (u *userLoginHistory) String() string {
	return fmt.Sprintf("\n [Last %s Login] %s %s@%s %s %s",
		cases.Title(language.English).String(u.result), u.time, u.user, u.host, u.clientHost, u.result)
}

// queryFailedCount returns the number of failed login attempts since lastSuccessTime.
func queryFailedCount(ctx context.Context, exec sqlexec.SQLExecutor, user, userHost, lastSuccessTime string) (int, error) {
	query := new(strings.Builder)
	if lastSuccessTime == "" {
		sqlescape.MustFormatSQL(query, `select count(*) from mysql.login_history
            where result = 'fail' and user = %? and user_host = %?;`, user, userHost)
	} else {
		sqlescape.MustFormatSQL(query, `select count(*) from mysql.login_history
            where time > %? and result = 'fail' and user = %? and user_host = %?;`, lastSuccessTime, user, userHost)
	}
	rsFailedAttempts, err := exec.ExecuteInternal(ctx, query.String())
	if err != nil {
		return 0, err
	}
	if rsFailedAttempts == nil {
		return 0, nil
	}
	defer rsFailedAttempts.Close()
	rows, err := sqlexec.DrainRecordSet(ctx, rsFailedAttempts, 1)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	return int(rows[0].GetInt64(0)), nil
}

// queryLoginRecords query records from mysql.login_history.
func queryLoginRecords(ctx context.Context, cc *clientConn) error {
	dom := domain.GetDomain(cc.ctx.Session.(sessionctx.Context))
	sysSessionPool := dom.SysSessionPool()
	currentCtx, err := sysSessionPool.Get()
	if err != nil {
		return err
	}
	defer sysSessionPool.Put(currentCtx)

	user := cc.ctx.GetSessionVars().User
	userName, userHost := user.AuthUsername, user.AuthHostname
	if userName == "" {
		userName, userHost = user.Username, user.Hostname
	}

	query := new(strings.Builder)
	sqlescape.MustFormatSQL(query, sqlQueryHistoryQuery, userName, userHost, userName, userHost)

	internalCtx := kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	exec := currentCtx.(sessionctx.Context).GetSQLExecutor()
	rs, err := exec.ExecuteInternal(internalCtx, query.String())
	if err != nil {
		return err
	}
	sb := new(strings.Builder)
	sb.WriteByte('\n')
	var lastSuccessTime string
	if rs != nil {
		defer rs.Close()
		rows, err := sqlexec.DrainRecordSet(internalCtx, rs, 8)
		if err != nil {
			return err
		}
		for _, row := range rows {
			data := &userLoginHistory{
				time:       row.GetTime(0).String(),
				host:       row.GetString(1),
				user:       row.GetString(2),
				db:         row.GetString(3),
				result:     row.GetString(5),
				clientHost: row.GetString(6),
			}
			if data.result == "success" {
				lastSuccessTime = data.time
			}
			sb.WriteString(data.String())
		}
	}
	count, err := queryFailedCount(internalCtx, exec, userName, userHost, lastSuccessTime)
	if err != nil {
		return err
	}
	sb.WriteString("\n[Failed Login Attempts Since Last Success] ")
	sb.WriteString(strconv.Itoa(count))
	cc.ctx.GetSessionVars().LogHistory = sb.String()
	return nil
}

func queryLoginHistoryTable(ctx context.Context, conn *clientConn) error {
	if !enableLogHistory() {
		return nil
	}
	return queryLoginRecords(ctx, conn)
}
