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

package gocql

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultHostDialerLimitsTLSHandshake(t *testing.T) {
	// The server accepts connections and never answers the TLS handshake.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()

	connCfg, err := connConfig(&ClusterConfig{ConnectTimeout: 50 * time.Millisecond, SslOpts: &SslOptions{}})
	require.NoError(t, err)
	addr := ln.Addr().(*net.TCPAddr)
	host, err := NewHostInfoFromAddrPort(addr.IP, addr.Port)
	require.NoError(t, err)

	dialed := make(chan error, 1)
	go func() {
		_, err := connCfg.HostDialer.DialHost(context.Background(), host)
		dialed <- err
	}()
	select {
	case err := <-dialed:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("the TLS handshake was not limited by ConnectTimeout")
	}
}
