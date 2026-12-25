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
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ber "github.com/go-asn1-ber/asn1-ber"
	"github.com/go-ldap/ldap/v3"
	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/privilege/conn"
	"github.com/stretchr/testify/require"
)

//go:embed test/ca.crt
var tlsCAStr []byte

//go:embed test/ldap.crt
var tlsCrtStr []byte

//go:embed test/ldap.key
var tlsKeyStr []byte

func TestSearchUserFilter(t *testing.T) {
	impl := &ldapAuthImpl{
		searchAttr: "cn",
	}
	require.Equal(t, "(cn=yka)", impl.searchUserFilter("yka"))
	// a user name carrying filter metacharacters must be escaped so that it is
	// matched as a literal value and cannot widen or restructure the filter.
	require.Equal(t, `(cn=\2a)`, impl.searchUserFilter("*"))
	require.Equal(t, `(cn=x\29\28uid=\2a)`, impl.searchUserFilter("x)(uid=*"))
	require.Equal(t, `(cn=a\5cb)`, impl.searchUserFilter(`a\b`))
}

func TestCanonicalizeDN(t *testing.T) {
	impl := &ldapAuthImpl{
		searchAttr: "cn",
	}
	require.Equal(t, impl.canonicalizeDN("yka", "cn=y,dc=ping,dc=cap"), "cn=y,dc=ping,dc=cap")
	require.Equal(t, impl.canonicalizeDN("yka", "+dc=ping,dc=cap"), "cn=yka,dc=ping,dc=cap")
	// a user name carrying DN metacharacters must be escaped so it stays a single
	// RDN value and cannot inject extra RDNs into the bound DN.
	require.Equal(t, impl.canonicalizeDN("yka,dc=evil", "+dc=ping,dc=cap"), "cn=yka\\,dc=evil,dc=ping,dc=cap")
}

func TestGetConnectionClosesFailedRootBind(t *testing.T) {
	for _, password := range []string{"wrong-password", ""} {
		t.Run("password="+password, func(t *testing.T) {
			impl := &ldapAuthImpl{bindRootDN: "cn=root", bindRootPWD: password}
			peerErrors := make(chan error, getConnectionMaxRetry)
			var clients []*ldap.Conn
			var peers []net.Conn
			var wg sync.WaitGroup
			t.Cleanup(func() {
				// Also release leaked connections when running against the broken implementation.
				for _, peer := range peers {
					_ = peer.Close()
				}
				for _, client := range clients {
					client.Close()
				}
				wg.Wait()
				impl.ldapConnectionPool.Close()
			})
			impl.ldapConnectionPool = pools.NewResourcePool(func() (pools.Resource, error) {
				client, peer := net.Pipe()
				conn := ldap.NewConn(client, false)
				conn.Start()
				conn.SetTimeout(ldapTimeout)
				clients = append(clients, conn)
				peers = append(peers, peer)
				wg.Go(func() {
					if password != "" {
						request, err := ber.ReadPacket(peer)
						if err != nil {
							peerErrors <- err
							return
						}
						response := ber.NewSequence("LDAP response")
						response.AppendChild(request.Children[0])
						result := ber.Encode(ber.ClassApplication, ber.TypeConstructed, ldap.ApplicationBindResponse, nil, "Bind response")
						result.AppendChild(ber.NewInteger(ber.ClassUniversal, ber.TypePrimitive, ber.TagEnumerated, ldap.LDAPResultInvalidCredentials, "Result code"))
						result.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Matched DN"))
						result.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Diagnostic message"))
						response.AppendChild(result)
						if _, err = peer.Write(response.Bytes()); err != nil {
							peerErrors <- err
							return
						}
					}
					// Keep the peer open: only the client can cause this read to return EOF.
					var buf [1]byte
					_, err := peer.Read(buf[:])
					peerErrors <- err
				})
				return conn, nil
			}, 1, 1, 0)

			conn, err := impl.getConnection()
			require.Nil(t, conn)
			var bindErr *ldap.Error
			require.ErrorAs(t, err, &bindErr)
			if password == "" {
				require.EqualValues(t, ldap.ErrorEmptyPassword, bindErr.ResultCode)
			} else {
				require.EqualValues(t, ldap.LDAPResultInvalidCredentials, bindErr.ResultCode)
			}
			require.Len(t, clients, getConnectionMaxRetry)
			require.EqualValues(t, 1, impl.ldapConnectionPool.Available())
			for range getConnectionMaxRetry {
				select {
				case err := <-peerErrors:
					require.ErrorIs(t, err, io.EOF)
				case <-time.After(time.Second):
					t.Fatal("LDAP peer did not observe connection closure after root bind failure")
				}
			}
		})
	}
}

func TestConnectThrough636(t *testing.T) {
	var ln net.Listener

	startListen := make(chan struct{})

	// this test only tests whether the LDAP with LTS enabled will fallback from StartTLS
	var randomTLSServiceAddress string
	serverWg := &sync.WaitGroup{}
	serverWg.Add(1)
	go func() {
		defer close(startListen)
		defer serverWg.Done()

		cert, err := tls.X509KeyPair(tlsCrtStr, tlsKeyStr)
		require.NoError(t, err)
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
		ln, err = tls.Listen("tcp", ":0", tlsConfig)

		require.NoError(t, err)

		randomTLSServiceAddress = ln.Addr().String()
		startListen <- struct{}{}

		for {
			conn, err := ln.Accept()
			if err != nil {
				break
			}

			// handling one connection at a time is enough for test
			func() {
				defer func() {
					require.NoError(t, conn.Close())
				}()

				r := bufio.NewReader(conn)
				for {
					_, err := r.ReadByte()
					if err != nil {
						break
					}
				}
			}()
		}
	}()

	<-startListen
	defer func() {
		require.NoError(t, ln.Close())
		serverWg.Wait()
	}()

	impl := &ldapAuthImpl{}
	impl.SetEnableTLS(true)
	impl.SetLDAPServerHost("localhost")
	_, port, err := net.SplitHostPort(randomTLSServiceAddress)
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	impl.SetLDAPServerPort(p)

	impl.caPool = x509.NewCertPool()
	require.True(t, impl.caPool.AppendCertsFromPEM(tlsCAStr))

	conn, err := impl.connectionFactory()
	require.NoError(t, err)
	defer conn.Close()
}

func TestConnectWithTLS11(t *testing.T) {
	var ln net.Listener

	startListen := make(chan error, 1)
	serverWg := &sync.WaitGroup{}
	serverWg.Add(1)
	go func() {
		defer serverWg.Done()

		cert, err := tls.X509KeyPair(tlsCrtStr, tlsKeyStr)
		if err != nil {
			startListen <- err
			return
		}
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MaxVersion:   tls.VersionTLS11,
		}
		ln, err = tls.Listen("tcp", "localhost:0", tlsConfig)
		startListen <- err
		if err != nil {
			return
		}

		for {
			conn, err := ln.Accept()
			if err != nil {
				break
			}

			// handling one connection at a time is enough for test
			func() {
				defer func() {
					require.NoError(t, conn.Close())
				}()

				r := bufio.NewReader(conn)
				for {
					_, err := r.ReadByte()
					if err != nil {
						break
					}
				}
			}()
		}
	}()

	require.NoError(t, <-startListen)
	defer func() {
		require.NoError(t, ln.Close())
		serverWg.Wait()
	}()

	impl := &ldapAuthImpl{}
	impl.SetEnableTLS(true)
	impl.SetLDAPServerHost("localhost")
	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	impl.SetLDAPServerPort(p)

	impl.caPool = x509.NewCertPool()
	require.True(t, impl.caPool.AppendCertsFromPEM(tlsCAStr))

	_, err = impl.connectionFactory()
	require.ErrorContains(t, err, "protocol version not supported")
}

func TestLDAPStartTLSTimeout(t *testing.T) {
	originalTimeout := ldapTimeout
	ldapTimeout = time.Second * 2
	skipTLSForTest = true
	defer func() {
		ldapTimeout = originalTimeout
		skipTLSForTest = false
	}()

	var ln net.Listener
	startListen := make(chan struct{})
	afterTimeout := make(chan struct{})
	closeAfterTimeout := sync.OnceFunc(func() {
		close(afterTimeout)
	})
	defer closeAfterTimeout()
	closeListener := sync.OnceFunc(func() {
		_ = ln.Close()
	})

	// this test only tests whether the LDAP with LTS enabled will fallback from StartTLS
	startListenErr := make(chan error, 1)
	serverWg := &sync.WaitGroup{}
	serverWg.Add(1)
	go func() {
		var err error
		defer serverWg.Done()

		ln, err = net.Listen("tcp", "localhost:0")
		startListenErr <- err
		if err != nil {
			return
		}
		startListen <- struct{}{}

		conn, err := ln.Accept()
		if err != nil {
			return
		}

		<-afterTimeout
		require.NoError(t, conn.Close())

		// close the server
		closeListener()
	}()

	require.NoError(t, <-startListenErr)
	<-startListen
	defer func() {
		closeAfterTimeout()
		closeListener()
		serverWg.Wait()
	}()

	impl := &ldapAuthImpl{}
	impl.SetEnableTLS(true)
	impl.SetLDAPServerHost("localhost")
	_, port, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	p, err := strconv.Atoi(port)
	require.NoError(t, err)
	impl.SetLDAPServerPort(p)

	impl.caPool = x509.NewCertPool()
	require.True(t, impl.caPool.AppendCertsFromPEM(tlsCAStr))
	impl.SetInitCapacity(1)
	impl.SetMaxCapacity(1)

	now := time.Now()
	_, err = impl.connectionFactory()
	dur := time.Since(now)
	closeAfterTimeout()
	require.GreaterOrEqual(t, dur, ldapTimeout)
	require.Less(t, dur, 2*ldapTimeout)
	require.ErrorContains(t, err, "connection timed out")
}

type mockAuthConn struct {
	packets    [][]byte
	nextPacket int
	written    [][]byte
	flushCount int
}

var _ conn.AuthConn = (*mockAuthConn)(nil)

func (m *mockAuthConn) WriteAuthMoreData(data []byte) error {
	cp := make([]byte, len(data))
	copy(cp, data)
	m.written = append(m.written, cp)
	return nil
}

func (m *mockAuthConn) ReadPacket() ([]byte, error) {
	if m.nextPacket >= len(m.packets) {
		return nil, errors.New("unexpected ReadPacket call")
	}
	pkt := m.packets[m.nextPacket]
	m.nextPacket++
	return pkt, nil
}

func (m *mockAuthConn) Flush(_ context.Context) error {
	m.flushCount++
	return nil
}

type mockBindStep struct {
	resultCode int64
	serverCred []byte
}

type mockLDAPConfig struct {
	method             string
	searchAttr         string
	searchDN           string
	steps              []mockBindStep
	whoAmIResultCode   int64
	whoAmIIncludeValue bool
	whoAmIAuthzID      string
}

type mockLDAPServer struct {
	impl          *ldapSASLAuthImpl
	factoryCount  atomic.Int32
	saslBindCount atomic.Int32
	whoAmICount   atomic.Int32
	peerErrors    chan error
}

func newMockLDAPServer(t *testing.T, cfg mockLDAPConfig) *mockLDAPServer {
	t.Helper()
	srv := &mockLDAPServer{
		impl: &ldapSASLAuthImpl{
			ldapAuthImpl: &ldapAuthImpl{
				bindRootDN:  "cn=root,dc=example,dc=com",
				bindRootPWD: "secret",
				bindBaseDN:  "dc=example,dc=com",
				searchAttr:  cfg.searchAttr,
			},
			saslAuthMethod: cfg.method,
		},
		peerErrors: make(chan error, 8),
	}
	if srv.impl.searchAttr == "" {
		srv.impl.searchAttr = "uid"
	}

	var mu sync.Mutex
	var clients []*ldap.Conn
	var peers []net.Conn
	var wg sync.WaitGroup

	srv.impl.ldapConnectionPool = pools.NewResourcePool(func() (pools.Resource, error) {
		srv.factoryCount.Add(1)
		client, peer := net.Pipe()
		ldapConn := ldap.NewConn(client, false)
		ldapConn.Start()
		ldapConn.SetTimeout(ldapTimeout)
		mu.Lock()
		clients = append(clients, ldapConn)
		peers = append(peers, peer)
		mu.Unlock()

		wg.Go(func() {
			stepIdx := 0
			for {
				request, err := ber.ReadPacket(peer)
				if err != nil {
					srv.peerErrors <- err
					return
				}
				if len(request.Children) < 2 {
					srv.peerErrors <- errors.New("invalid mock LDAP request")
					return
				}
				msgID := request.Children[0]
				op := request.Children[1]

				switch op.Tag {
				case ldap.ApplicationBindRequest:
					resultCode := int64(ldap.LDAPResultSuccess)
					var serverCred []byte
					if len(op.Children) >= 3 && op.Children[2].Tag == 3 {
						srv.saslBindCount.Add(1)
						if stepIdx < len(cfg.steps) {
							resultCode = cfg.steps[stepIdx].resultCode
							serverCred = cfg.steps[stepIdx].serverCred
						}
						stepIdx++
					}
					resp := ber.NewSequence("LDAP response")
					resp.AppendChild(msgID)
					bindResp := ber.Encode(ber.ClassApplication, ber.TypeConstructed, ldap.ApplicationBindResponse, nil, "Bind response")
					bindResp.AppendChild(ber.NewInteger(ber.ClassUniversal, ber.TypePrimitive, ber.TagEnumerated, resultCode, "Result code"))
					bindResp.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Matched DN"))
					bindResp.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Diagnostic message"))
					if serverCred != nil {
						bindResp.AppendChild(ber.NewString(ber.ClassContext, ber.TypePrimitive, ber.TagObjectDescriptor, string(serverCred), "Server SASL creds"))
					}
					resp.AppendChild(bindResp)
					if _, err = peer.Write(resp.Bytes()); err != nil {
						srv.peerErrors <- err
						return
					}
				case ldap.ApplicationSearchRequest:
					entryResp := ber.NewSequence("LDAP response")
					entryResp.AppendChild(msgID)
					entry := ber.Encode(ber.ClassApplication, ber.TypeConstructed, ldap.ApplicationSearchResultEntry, nil, "Search entry")
					entry.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, cfg.searchDN, "Object Name"))
					entry.AppendChild(ber.NewSequence("Attributes"))
					entryResp.AppendChild(entry)
					if _, err = peer.Write(entryResp.Bytes()); err != nil {
						srv.peerErrors <- err
						return
					}

					doneResp := ber.NewSequence("LDAP response")
					doneResp.AppendChild(msgID)
					done := ber.Encode(ber.ClassApplication, ber.TypeConstructed, ldap.ApplicationSearchResultDone, nil, "Search done")
					done.AppendChild(ber.NewInteger(ber.ClassUniversal, ber.TypePrimitive, ber.TagEnumerated, ldap.LDAPResultSuccess, "Result code"))
					done.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Matched DN"))
					done.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Diagnostic message"))
					doneResp.AppendChild(done)
					if _, err = peer.Write(doneResp.Bytes()); err != nil {
						srv.peerErrors <- err
						return
					}
				case ldap.ApplicationExtendedRequest:
					srv.whoAmICount.Add(1)
					resp := ber.NewSequence("LDAP response")
					resp.AppendChild(msgID)
					extResp := ber.Encode(ber.ClassApplication, ber.TypeConstructed, ldap.ApplicationExtendedResponse, nil, "Extended response")
					extResp.AppendChild(ber.NewInteger(ber.ClassUniversal, ber.TypePrimitive, ber.TagEnumerated, cfg.whoAmIResultCode, "Result code"))
					extResp.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Matched DN"))
					extResp.AppendChild(ber.NewString(ber.ClassUniversal, ber.TypePrimitive, ber.TagOctetString, "", "Diagnostic message"))
					if cfg.whoAmIIncludeValue {
						extResp.AppendChild(ber.NewString(ber.ClassContext, ber.TypePrimitive, 11, cfg.whoAmIAuthzID, "Response value"))
					}
					resp.AppendChild(extResp)
					if _, err = peer.Write(resp.Bytes()); err != nil {
						srv.peerErrors <- err
						return
					}
				default:
					srv.peerErrors <- errors.New("unexpected mock LDAP op")
					return
				}
			}
		})
		return ldapConn, nil
	}, 1, 1, 0)

	t.Cleanup(func() {
		mu.Lock()
		peerCopy := append([]net.Conn(nil), peers...)
		clientCopy := append([]*ldap.Conn(nil), clients...)
		mu.Unlock()
		for _, peer := range peerCopy {
			_ = peer.Close()
		}
		for _, client := range clientCopy {
			client.Close()
		}
		wg.Wait()
		srv.impl.ldapConnectionPool.Close()
	})

	return srv
}

func assertDiscardedConnection(t *testing.T, srv *mockLDAPServer) {
	t.Helper()
	select {
	case err := <-srv.peerErrors:
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	case <-time.After(time.Second):
		t.Fatal("LDAP peer did not observe connection closure")
	}
	require.EqualValues(t, 1, srv.impl.ldapConnectionPool.Available())
	before := srv.factoryCount.Load()
	nextConn, err := srv.impl.ldapConnectionPool.Get()
	require.NoError(t, err)
	srv.impl.ldapConnectionPool.Put(nextConn)
	require.Equal(t, before+1, srv.factoryCount.Load())
}

func TestLDAPBindSteps(t *testing.T) {
	twoStep := []mockBindStep{
		{resultCode: ldap.LDAPResultSaslBindInProgress, serverCred: []byte("challenge-1")},
		{resultCode: ldap.LDAPResultSuccess, serverCred: []byte("final-token")},
	}

	t.Run("scram_sha256_match", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:             SASLAuthMethodSCRAMSHA256,
			searchAttr:         "uid",
			steps:              twoStep,
			whoAmIIncludeValue: true,
			whoAmIAuthzID:      "dn:uid=alice,ou=people,dc=example,dc=com",
		})
		ac := &mockAuthConn{packets: [][]byte{[]byte("client-final")}}

		err := srv.impl.AuthLDAPSASL("alice", "+ou=people,dc=example,dc=com", []byte("n,,n=alice,r=clientnonce"), ac)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1"), []byte("final-token")}, ac.written)
		require.Equal(t, 2, ac.flushCount)
		require.Equal(t, int32(2), srv.saslBindCount.Load())
		require.Equal(t, int32(1), srv.whoAmICount.Load())
		require.EqualValues(t, 1, srv.impl.ldapConnectionPool.Available())
		reused, err := srv.impl.ldapConnectionPool.Get()
		require.NoError(t, err)
		srv.impl.ldapConnectionPool.Put(reused)
		require.Equal(t, int32(1), srv.factoryCount.Load())
	})

	t.Run("scram_sha256_dn_mismatch", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:             SASLAuthMethodSCRAMSHA256,
			searchAttr:         "uid",
			steps:              twoStep,
			whoAmIIncludeValue: true,
			whoAmIAuthzID:      "dn:uid=bob,ou=people,dc=example,dc=com",
		})
		ac := &mockAuthConn{packets: [][]byte{[]byte("client-final")}}

		err := srv.impl.AuthLDAPSASL("alice", "+ou=people,dc=example,dc=com", []byte("n,a=bob,n=bob,r=clientnonce"), ac)
		require.Error(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
		require.Equal(t, int32(1), srv.whoAmICount.Load())
		assertDiscardedConnection(t, srv)
	})

	t.Run("bind_step_error_discards_conn", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:     SASLAuthMethodSCRAMSHA256,
			searchAttr: "uid",
			steps: []mockBindStep{
				{resultCode: ldap.LDAPResultSaslBindInProgress, serverCred: []byte("challenge-1")},
				{resultCode: ldap.LDAPResultInvalidCredentials},
			},
		})
		ac := &mockAuthConn{packets: [][]byte{[]byte("client-final")}}

		err := srv.impl.AuthLDAPSASL("alice", "+ou=people,dc=example,dc=com", []byte("n,,n=alice,r=clientnonce"), ac)
		require.Error(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
		require.Equal(t, int32(0), srv.whoAmICount.Load())
		assertDiscardedConnection(t, srv)
	})

	t.Run("read_packet_error_discards_conn", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:     SASLAuthMethodGSSAPI,
			searchAttr: "uid",
			steps:      twoStep,
		})
		ac := &mockAuthConn{}

		err := srv.impl.AuthLDAPSASL("alice", "uid=alice,ou=people,dc=example,dc=com", []byte("gss-step-1"), ac)
		require.Error(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
		require.Equal(t, int32(0), srv.whoAmICount.Load())
		assertDiscardedConnection(t, srv)
	})

	t.Run("gssapi_dn_canonical_match", func(t *testing.T) {
		cases := []struct {
			name    string
			dn      string
			authzID string
		}{
			{
				name:    "case_and_spacing",
				dn:      "uid=alice,ou=people,dc=example,dc=com",
				authzID: "  DN: UID = Alice , OU = People , DC = Example , DC = Com  ",
			},
			{
				name:    "multi_valued_rdn_order",
				dn:      "cn=alice+uid=alice,dc=example,dc=com",
				authzID: "dn:uid=alice+cn=alice,dc=example,dc=com",
			},
			{
				name:    "escaped_trailing_space",
				dn:      `uid=alice,ou=People\ `,
				authzID: `dn:uid=alice,ou=People\ `,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockLDAPServer(t, mockLDAPConfig{
					method:             SASLAuthMethodGSSAPI,
					searchAttr:         "uid",
					steps:              twoStep,
					whoAmIIncludeValue: true,
					whoAmIAuthzID:      tc.authzID,
				})
				ac := &mockAuthConn{packets: [][]byte{[]byte("gss-step-2")}}

				err := srv.impl.AuthLDAPSASL("alice", tc.dn, []byte("gss-step-1"), ac)
				require.NoError(t, err)
				require.Equal(t, [][]byte{[]byte("challenge-1"), []byte("final-token")}, ac.written)
				require.Equal(t, int32(1), srv.whoAmICount.Load())
				require.EqualValues(t, 1, srv.impl.ldapConnectionPool.Available())
				reused, err := srv.impl.ldapConnectionPool.Get()
				require.NoError(t, err)
				srv.impl.ldapConnectionPool.Put(reused)
				require.Equal(t, int32(1), srv.factoryCount.Load())
			})
		}
	})

	t.Run("gssapi_dn_mismatch", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:             SASLAuthMethodGSSAPI,
			searchAttr:         "uid",
			steps:              twoStep,
			whoAmIIncludeValue: true,
			whoAmIAuthzID:      "dn:uid=bob,ou=people,dc=example,dc=com",
		})
		ac := &mockAuthConn{packets: [][]byte{[]byte("gss-step-2")}}

		err := srv.impl.AuthLDAPSASL("alice", "uid=alice,ou=people,dc=example,dc=com", []byte("gss-step-1"), ac)
		require.Error(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
		require.Equal(t, int32(1), srv.whoAmICount.Load())
		assertDiscardedConnection(t, srv)
	})

	t.Run("openldap_cn_auth_match", func(t *testing.T) {
		cases := []struct {
			name       string
			method     string
			userName   string
			dn         string
			clientCred []byte
			authzID    string
		}{
			{
				name:       "plus_cn_auth_scram",
				method:     SASLAuthMethodSCRAMSHA256,
				userName:   "alice",
				dn:         "+cn=scram-sha-256,cn=auth",
				clientCred: []byte("n,,n=alice,r=clientnonce"),
				authzID:    "dn:uid=alice,cn=scram-sha-256,cn=auth",
			},
			{
				name:       "plus_cn_auth_gssapi_realm",
				method:     SASLAuthMethodGSSAPI,
				userName:   "alice",
				dn:         "+cn=example.com,cn=gssapi,cn=auth",
				clientCred: []byte("gss-step-1"),
				authzID:    "dn:uid=alice,cn=example.com,cn=gssapi,cn=auth",
			},
			{
				name:       "explicit_cn_auth",
				method:     SASLAuthMethodGSSAPI,
				userName:   "alice",
				dn:         "uid=alice_ldap,cn=example.com,cn=gssapi,cn=auth",
				clientCred: []byte("gss-step-1"),
				authzID:    "dn:uid=alice_ldap,cn=example.com,cn=gssapi,cn=auth",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockLDAPServer(t, mockLDAPConfig{
					method:             tc.method,
					searchAttr:         "uid",
					steps:              twoStep,
					whoAmIIncludeValue: true,
					whoAmIAuthzID:      tc.authzID,
				})
				ac := &mockAuthConn{packets: [][]byte{[]byte("step-2")}}

				err := srv.impl.AuthLDAPSASL(tc.userName, tc.dn, tc.clientCred, ac)
				require.NoError(t, err)
				require.Equal(t, [][]byte{[]byte("challenge-1"), []byte("final-token")}, ac.written)
			})
		}
	})

	t.Run("openldap_cn_auth_mismatch", func(t *testing.T) {
		cases := []struct {
			name    string
			dn      string
			authzID string
		}{
			{
				name:    "cn_auth_against_ou_dn",
				dn:      "+ou=people,dc=example,dc=com",
				authzID: "dn:uid=alice,cn=gssapi,cn=auth",
			},
			{
				name:    "wrong_realm",
				dn:      "+cn=example.com,cn=gssapi,cn=auth",
				authzID: "dn:uid=alice,cn=other.com,cn=gssapi,cn=auth",
			},
			{
				name:    "wrong_user",
				dn:      "+cn=gssapi,cn=auth",
				authzID: "dn:uid=bob,cn=gssapi,cn=auth",
			},
			{
				name:    "wrong_ou_same_uid",
				dn:      "uid=alice,ou=admins,dc=example,dc=com",
				authzID: "dn:uid=alice,ou=contractors,dc=example,dc=com",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockLDAPServer(t, mockLDAPConfig{
					method:             SASLAuthMethodGSSAPI,
					searchAttr:         "uid",
					steps:              twoStep,
					whoAmIIncludeValue: true,
					whoAmIAuthzID:      tc.authzID,
				})
				ac := &mockAuthConn{packets: [][]byte{[]byte("gss-step-2")}}

				err := srv.impl.AuthLDAPSASL("alice", tc.dn, []byte("gss-step-1"), ac)
				require.Error(t, err)
				require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
				assertDiscardedConnection(t, srv)
			})
		}
	})

	t.Run("search_user_dn_match", func(t *testing.T) {
		srv := newMockLDAPServer(t, mockLDAPConfig{
			method:             SASLAuthMethodGSSAPI,
			searchAttr:         "uid",
			searchDN:           "uid=alice,ou=people,dc=example,dc=com",
			steps:              twoStep,
			whoAmIIncludeValue: true,
			whoAmIAuthzID:      "dn:uid=alice,ou=people,dc=example,dc=com",
		})
		ac := &mockAuthConn{packets: [][]byte{[]byte("gss-step-2")}}

		err := srv.impl.AuthLDAPSASL("alice", "", []byte("gss-step-1"), ac)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("challenge-1"), []byte("final-token")}, ac.written)
		require.Equal(t, int32(1), srv.whoAmICount.Load())
	})

	t.Run("whoami_empty_and_error", func(t *testing.T) {
		cases := []struct {
			name         string
			resultCode   int64
			includeValue bool
			authzID      string
		}{
			{name: "no_value"},
			{name: "blank", includeValue: true, authzID: "   "},
			{name: "empty_dn", includeValue: true, authzID: "dn:"},
			{name: "empty_u", includeValue: true, authzID: "u:"},
			{name: "unsupported_u_prefix", includeValue: true, authzID: `u:CORP\alice`},
			{name: "unrecognized_prefix", includeValue: true, authzID: "uid=alice,ou=people,dc=example,dc=com"},
			{name: "ldap_error", resultCode: ldap.LDAPResultUnwillingToPerform},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockLDAPServer(t, mockLDAPConfig{
					method:             SASLAuthMethodGSSAPI,
					searchAttr:         "uid",
					steps:              twoStep,
					whoAmIResultCode:   tc.resultCode,
					whoAmIIncludeValue: tc.includeValue,
					whoAmIAuthzID:      tc.authzID,
				})
				ac := &mockAuthConn{packets: [][]byte{[]byte("gss-step-2")}}

				err := srv.impl.AuthLDAPSASL("alice", "uid=alice,ou=people,dc=example,dc=com", []byte("gss-step-1"), ac)
				require.Error(t, err)
				require.Equal(t, [][]byte{[]byte("challenge-1")}, ac.written)
				assertDiscardedConnection(t, srv)
			})
		}
	})
}
