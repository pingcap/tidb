// Copyright 2023-2023 PingCAP, Inc.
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

package ldap

import (
	"context"
	"strings"

	"github.com/go-ldap/ldap/v3"
	"github.com/ngaut/pools"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/privilege/conn"
)

type ldapSASLAuthImpl struct {
	*ldapAuthImpl

	saslAuthMethod string
}

// AuthLDAPSASL authenticates the user through LDAP SASL
func (impl *ldapSASLAuthImpl) AuthLDAPSASL(userName string, dn string, clientCred []byte, authConn conn.AuthConn) (retErr error) {
	resolvedDN, expectedDN, saslAuthMethod, pool, ldapConn, err := func() (string, *ldap.DN, string, *pools.ResourcePool, *ldap.Conn, error) {
		// It's fine to just `RLock` here, even we're fetching resources from the pool, because the resource pool can be
		// accessed concurrently. The `RLock` here is to protect the configurations.
		//
		// It's a bad idea to lock through the whole function, as this function will write/read to interact with the client.
		// If the client somehow died and don't send responds, this function will not end for a long time (until connection
		// timeout) and this lock will not be released. Therefore, we only `RLock` the configurations in the
		impl.RLock()
		defer impl.RUnlock()

		saslAuthMethod := impl.saslAuthMethod
		pool := impl.ldapConnectionPool

		var (
			resolvedDN string
			err        error
		)
		if len(dn) == 0 {
			resolvedDN, err = impl.searchUser(userName)
			if err != nil {
				return "", nil, "", nil, nil, err
			}
		} else {
			resolvedDN = impl.canonicalizeDN(userName, dn)
		}

		expectedDN, err := ldap.ParseDN(resolvedDN)
		if err != nil || len(expectedDN.RDNs) == 0 {
			return "", nil, "", nil, nil, errors.New("invalid LDAP DN")
		}

		ldapConn, err := impl.getConnection()
		if err != nil {
			return "", nil, "", nil, nil, errors.Wrap(err, "create LDAP connection")
		}

		return resolvedDN, expectedDN, saslAuthMethod, pool, ldapConn, nil
	}()
	if err != nil {
		return err
	}

	defer func() {
		if retErr != nil {
			ldapConn.Close()
			pool.Put(nil)
			return
		}
		pool.Put(ldapConn)
	}()

	writeCred := func(serverCred []byte) error {
		if err := authConn.WriteAuthMoreData(serverCred); err != nil {
			return err
		}
		// In TiDB, all `context.Context` before `dispatch` is all `context.Background()` with some KV used for log, so
		// it's just fine to use `context.Background()` here.
		return authConn.Flush(context.Background())
	}

	cred := clientCred
	for {
		resultCode, serverCred, err := ldapConn.ServerBindStep(cred, resolvedDN, saslAuthMethod, nil)
		if err != nil {
			return err
		}

		// `resultCode == 0` means the result is `LDAP_SUCCESS`, verify the bound identity before sending the final token.
		if resultCode == 0 {
			whoAmIRes, err := ldapConn.WhoAmI(nil)
			if err != nil {
				return errors.Wrap(err, "verify LDAP SASL identity")
			}
			if err = verifyBoundIdentity(whoAmIRes, expectedDN); err != nil {
				return err
			}
			return writeCred(serverCred)
		}

		if err = writeCred(serverCred); err != nil {
			return err
		}

		cred, err = authConn.ReadPacket()
		if err != nil {
			return err
		}
	}
}

func verifyBoundIdentity(res *ldap.WhoAmIResult, expectedDN *ldap.DN) error {
	if res == nil {
		return errors.New("empty LDAP SASL identity")
	}
	authzID := strings.TrimLeft(res.AuthzID, " \t\r\n")
	if strings.TrimSpace(authzID) == "" {
		return errors.New("empty LDAP SASL identity")
	}
	// Currently only OpenLDAP dn: authorization IDs are handled; other LDAP server implementations can extend this check as needed.
	if len(authzID) >= 3 && strings.EqualFold(authzID[:3], "dn:") {
		rawDN := authzID[3:]
		if strings.TrimSpace(rawDN) == "" {
			return errors.New("empty LDAP SASL identity")
		}
		boundDN, err := ldap.ParseDN(rawDN)
		if err != nil || len(boundDN.RDNs) == 0 {
			return errors.New("invalid LDAP SASL identity")
		}
		if !boundDN.EqualFold(expectedDN) {
			return errors.New("LDAP SASL identity mismatch")
		}
		return nil
	}
	return errors.New("unsupported LDAP SASL identity format")
}

// SetSASLAuthMethod sets the authentication method used by SASL
func (impl *ldapSASLAuthImpl) SetSASLAuthMethod(saslAuthMethod string) {
	impl.Lock()
	defer impl.Unlock()

	impl.saslAuthMethod = saslAuthMethod
}

// GetSASLAuthMethod returns the authentication method used by SASL
func (impl *ldapSASLAuthImpl) GetSASLAuthMethod() string {
	impl.Lock()
	defer impl.Unlock()

	return impl.saslAuthMethod
}

// LDAPSASLAuthImpl is the implementation of authentication with LDAP SASL
var LDAPSASLAuthImpl = &ldapSASLAuthImpl{
	&ldapAuthImpl{},
	"",
}
