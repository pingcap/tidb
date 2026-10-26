// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package privileges_test

import (
	"crypto/x509/pkix"
	"net"
	"net/url"
	"testing"

	"gitee.com/Trisia/gotlcp/tlcp"
	"github.com/emmansun/gmsm/smx509"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestTLCPAccountRequirements(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	admin := testkit.NewTestKit(t, store)
	for _, statement := range []string{
		`create user 'plain'@'localhost'`,
		`create user 'secure'@'localhost' require ssl`,
		`create user 'certificate'@'localhost' require x509`,
		`create user 'identity'@'localhost' require subject '/CN=client' issuer '/CN=ca' cipher 'ECC_SM4_GCM_SM3' san 'DNS:client,IP:127.0.0.1,URI:spiffe://test/client'`,
		`create user 'password'@'localhost' identified with caching_sha2_password by 'secret' require x509`,
	} {
		admin.MustExec(statement)
	}
	leaf := &smx509.Certificate{
		Subject:  pkix.Name{Names: []pkix.AttributeTypeAndValue{util.MockPkixAttribute(util.CommonName, "client")}},
		Issuer:   pkix.Name{Names: []pkix.AttributeTypeAndValue{util.MockPkixAttribute(util.CommonName, "ca")}},
		DNSNames: []string{"client"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		URIs: []*url.URL{{Scheme: "spiffe", Host: "test", Path: "/client"}},
	}
	for _, tc := range []struct {
		name    string
		state   *tlcp.ConnectionState
		allowed []string
	}{
		{"plaintext", nil, []string{"plain"}},
		{"encrypted", &tlcp.ConnectionState{CipherSuite: tlcp.ECC_SM4_GCM_SM3}, []string{"plain", "secure"}},
		{"unverified", &tlcp.ConnectionState{CipherSuite: tlcp.ECC_SM4_GCM_SM3, PeerCertificates: []*smx509.Certificate{leaf}}, []string{"plain", "secure"}},
		{"verified", &tlcp.ConnectionState{CipherSuite: tlcp.ECC_SM4_GCM_SM3, VerifiedChains: [][]*smx509.Certificate{{leaf}}}, []string{"plain", "secure", "certificate", "identity"}},
		{"wrong-cipher", &tlcp.ConnectionState{CipherSuite: tlcp.ECC_SM4_CBC_SM3, VerifiedChains: [][]*smx509.Certificate{{leaf}}}, []string{"plain", "secure", "certificate"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, user := range []string{"plain", "secure", "certificate", "identity", "password"} {
				tk := testkit.NewTestKit(t, store)
				tk.Session().GetSessionVars().TLCPConnectionState = tc.state
				err := tk.Session().Auth(&auth.UserIdentity{Username: user, Hostname: "localhost"}, nil, nil, nil)
				allowed := false
				for _, name := range tc.allowed {
					allowed = allowed || user == name
				}
				if allowed {
					require.NoError(t, err, user)
				} else {
					require.Error(t, err, user)
				}
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*smx509.Certificate)
	}{
		{"subject", func(c *smx509.Certificate) { c.Subject = pkix.Name{} }},
		{"issuer", func(c *smx509.Certificate) { c.Issuer = pkix.Name{} }},
		{"dns", func(c *smx509.Certificate) { c.DNSNames = []string{"other"} }},
		{"ip", func(c *smx509.Certificate) { c.IPAddresses = []net.IP{net.ParseIP("127.0.0.2")} }},
		{"uri", func(c *smx509.Certificate) { c.URIs = nil }},
	} {
		t.Run("mismatched-"+tc.name, func(t *testing.T) {
			cert := *leaf
			tc.change(&cert)
			tk := testkit.NewTestKit(t, store)
			tk.Session().GetSessionVars().TLCPConnectionState = &tlcp.ConnectionState{
				CipherSuite: tlcp.ECC_SM4_GCM_SM3, VerifiedChains: [][]*smx509.Certificate{{&cert}},
			}
			require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "identity", Hostname: "localhost"}, nil, nil, nil))
		})
	}
	tk := testkit.NewTestKit(t, store)
	tk.Session().GetSessionVars().TLCPConnectionState = &tlcp.ConnectionState{
		CipherSuite: tlcp.ECC_SM4_GCM_SM3, VerifiedChains: [][]*smx509.Certificate{{leaf}},
	}
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "password", Hostname: "localhost"}, []byte("secret"), nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "password", Hostname: "localhost"}, []byte("wrong"), nil, nil))
}
