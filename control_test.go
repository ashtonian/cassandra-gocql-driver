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
	"sync/atomic"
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

func TestKeyspaceMetadataQueryError(t *testing.T) {
	hostID := MustRandomUUID()
	var failing atomic.Value
	failing.Store("system.schema_keyspaces")
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			query := string(req.buf)
			switch {
			case req.header.op == opStartup || req.header.op == opRegister:
				resp.writeHeader(0, opReady, req.header.stream)
			case req.header.op == opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case strings.Contains(query, failing.Load().(string)):
				resp.writeHeader(0, opError, req.header.stream)
				resp.writeInt(ErrCodeOverloaded)
				resp.writeString("overloaded")
			case req.header.op == opPrepare:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte("id"))
				resp.writeInt(int32(flagGlobalTableSpec))
				bindMarkers := strings.Count(query, "?")
				resp.writeInt(int32(bindMarkers))
				resp.writeInt(0) // partition key columns
				resp.writeString("system_schema")
				resp.writeString("views")
				for i := 0; i < bindMarkers; i++ {
					resp.writeString("keyspace_name")
					resp.writeShort(uint16(TypeVarchar))
				}
				resp.writeInt(int32(flagNoMetaData))
				resp.writeInt(0)
			default:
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
				if strings.Contains(query, "system.local") {
					resp.writeInt(1) // rows
					resp.writeBytes(hostID.Bytes())
					resp.writeBytes([]byte("rack1"))
				} else {
					resp.writeInt(0)
				}
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	cluster := NewCluster(srv.Address)
	cluster.ProtoVersion = protoVersion4
	cluster.Metadata.CacheMode = Disabled
	db, err := cluster.CreateSession()
	require.NoError(t, err)
	defer db.Close()

	requireOverloaded := func(t *testing.T, err error) {
		var overloaded RequestError
		require.ErrorAs(t, err, &overloaded)
		require.Equal(t, ErrCodeOverloaded, overloaded.Code())
	}

	t.Run("keyspace", func(t *testing.T) {
		_, err := db.KeyspaceMetadata("ks")
		require.NotErrorIs(t, err, ErrKeyspaceDoesNotExist)
		requireOverloaded(t, err)
	})

	// The names of the tables and of the views come from two queries.
	db.useSystemSchema = true
	for _, table := range []string{"system_schema.tables", "system_schema.views"} {
		failing.Store(table)
		t.Run(table, func(t *testing.T) {
			_, err := getTableMetadata(db, "ks")
			requireOverloaded(t, err)
			_, err = getAllTablesMetadata(db)
			requireOverloaded(t, err)
		})
	}
}
