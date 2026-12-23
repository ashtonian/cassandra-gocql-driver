//go:build all || unit
// +build all unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/*
 * Content before git sha 34fdeebefcbf183ed7f916f931aa0586fdaa1b40
 * Copyright (c) 2016, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHostInfo_Lookup(t *testing.T) {
	hostLookupPreferV4 = true
	defer func() { hostLookupPreferV4 = false }()

	tests := [...]struct {
		addr string
		ip   net.IP
	}{
		{"127.0.0.1", net.IPv4(127, 0, 0, 1)},
		{"localhost", net.IPv4(127, 0, 0, 1)}, // TODO: this may be host dependant
	}

	for i, test := range tests {
		hosts, err := hostInfo(test.addr, 1)
		if err != nil {
			t.Errorf("%d: %v", i, err)
			continue
		}

		host := hosts[0]
		if !host.ConnectAddress().Equal(test.ip) {
			t.Errorf("expected ip %v got %v for addr %q", test.ip, host.ConnectAddress(), test.addr)
		}
	}
}

// newControlTestServer starts a single node that a control connection can be set
// up with.
func newControlTestServer(t *testing.T, ctx context.Context) *TestServer {
	hostID := MustRandomUUID()
	return newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup, opRegister:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opQuery:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindRows)
				resp.writeInt(int32(flagGlobalTableSpec))
				resp.writeInt(2) // columns
				resp.writeString("system")
				resp.writeString("local")
				resp.writeString("host_id")
				resp.writeShort(uint16(TypeUUID))
				resp.writeString("rack")
				resp.writeShort(uint16(TypeVarchar))
				if strings.Contains(string(req.buf), "system.local") {
					resp.writeInt(1) // rows
					resp.writeBytes(hostID.Bytes())
					resp.writeBytes([]byte("rack1"))
				} else {
					resp.writeInt(0)
				}
			}
			return nil
		},
	}.newServer(t, ctx)
}

// unixAddrDialer dials connections that look like they were made to a Unix socket.
type unixAddrDialer struct {
	net.Dialer
}

type unixAddrConn struct {
	net.Conn
}

func (unixAddrConn) RemoteAddr() net.Addr { return &net.UnixAddr{Name: "/tmp/cql.sock", Net: "unix"} }

func (d *unixAddrDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	conn, err := d.Dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return unixAddrConn{conn}, nil
}

func TestControlConnNotTCP(t *testing.T) {
	srv := newControlTestServer(t, context.Background())
	defer srv.Stop()

	cluster := NewCluster(srv.Address)
	cluster.ProtoVersion = protoVersion4
	cluster.Metadata.CacheMode = Disabled
	cluster.Dialer = &unixAddrDialer{}
	require.NotPanics(t, func() {
		db, err := cluster.CreateSession()
		require.NoError(t, err)
		defer db.Close()
		require.Equal(t, srv.Address, db.ring.allHosts()[0].ConnectAddressAndPort())
	})
}
