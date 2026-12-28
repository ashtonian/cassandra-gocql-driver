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
 * Copyright (c) 2012, The Gocql authors,
 * provided under the BSD-3-Clause License.
 * See the NOTICE file distributed with this work for additional information.
 */

package gocql

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"math"
	"math/rand"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
	"github.com/apache/cassandra-gocql-driver/v2/lz4"
	"github.com/stretchr/testify/require"
)

const (
	defaultProto = protoVersion4
)

func TestApprove(t *testing.T) {
	tests := map[bool]bool{
		approve("org.apache.cassandra.auth.PasswordAuthenticator", []string{}):                                             true,
		approve("org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator", []string{}):                        true,
		approve("org.apache.cassandra.auth.MutualTlsAuthenticator", []string{}):                                            true,
		approve("com.instaclustr.cassandra.auth.SharedSecretAuthenticator", []string{}):                                    true,
		approve("com.datastax.bdp.cassandra.auth.DseAuthenticator", []string{}):                                            true,
		approve("io.aiven.cassandra.auth.AivenAuthenticator", []string{}):                                                  true,
		approve("com.amazon.helenus.auth.HelenusAuthenticator", []string{}):                                                true,
		approve("com.ericsson.bss.cassandra.ecaudit.auth.AuditAuthenticator", []string{}):                                  true,
		approve("com.scylladb.auth.SaslauthdAuthenticator", []string{}):                                                    true,
		approve("com.scylladb.auth.TransitionalAuthenticator", []string{}):                                                 true,
		approve("com.instaclustr.cassandra.auth.InstaclustrPasswordAuthenticator", []string{}):                             true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{}):                                                 true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", nil):                                                        true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{"com.apache.cassandra.auth.FakeAuthenticator"}):    true,
		approve("com.apache.cassandra.auth.FakeAuthenticator", []string{"com.apache.cassandra.auth.NotFakeAuthenticator"}): false,
	}
	for k, v := range tests {
		if k != v {
			t.Fatalf("expected '%v', got '%v'", k, v)
		}
	}
}

func TestJoinHostPort(t *testing.T) {
	tests := map[string]string{
		"127.0.0.1:0": JoinHostPort("127.0.0.1", 0),
		"127.0.0.1:1": JoinHostPort("127.0.0.1:1", 9142),
		"[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:0": JoinHostPort("2001:0db8:85a3:0000:0000:8a2e:0370:7334", 0),
		"[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:1": JoinHostPort("[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:1", 9142),
	}
	for k, v := range tests {
		if k != v {
			t.Fatalf("expected '%v', got '%v'", k, v)
		}
	}
}

func testCluster(proto protoVersion, addresses ...string) *ClusterConfig {
	cluster := NewCluster(addresses...)
	cluster.ProtoVersion = int(proto)
	cluster.disableControlConn = true
	return cluster
}

func TestSimple(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func TestSSLSimple(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	db, err := createTestSslCluster(srv.Address, defaultProto, true).CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func TestSSLSimpleNoClientCert(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	db, err := createTestSslCluster(srv.Address, defaultProto, false).CreateSession()
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("0x%x: %v", defaultProto, err)
	}
}

func createTestSslCluster(addr string, proto protoVersion, useClientCert bool) *ClusterConfig {
	cluster := testCluster(proto, addr)
	sslOpts := &SslOptions{
		CaPath:                 "testdata/pki/ca.crt",
		EnableHostVerification: false,
	}

	if useClientCert {
		sslOpts.CertPath = "testdata/pki/gocql.crt"
		sslOpts.KeyPath = "testdata/pki/gocql.key"
	}

	cluster.SslOpts = sslOpts
	return cluster
}

func TestClosed(t *testing.T) {
	t.Skip("Skipping the execution of TestClosed for now to try to concentrate on more important test failures on Travis")

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	session, err := newTestSession(defaultProto, srv.Address)
	if err != nil {
		t.Fatalf("0x%x: NewCluster: %v", defaultProto, err)
	}

	session.Close()

	if err := session.Query("void").Exec(); err != ErrSessionClosed {
		t.Fatalf("0x%x: expected %#v, got %#v", defaultProto, ErrSessionClosed, err)
	}
}

func newTestSession(proto protoVersion, addresses ...string) (*Session, error) {
	return testCluster(proto, addresses...).CreateSession()
}

func TestDNSLookupConnected(t *testing.T) {
	log := newTestLogger(LogLevelDebug)

	// Override the defaul DNS resolver and restore at the end
	failDNS = true
	defer func() { failDNS = false }()

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := NewCluster("cassandra1.invalid", srv.Address, "cassandra2.invalid")
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true

	// CreateSession() should attempt to resolve the DNS name "cassandraX.invalid"
	// and fail, but continue to connect via srv.Address
	_, err := cluster.CreateSession()
	if err != nil {
		t.Fatal("CreateSession() should have connected")
	}

	if !strings.Contains(log.String(), "gocql: DNS error") {
		t.Fatalf("Expected to receive dns error log message  - got '%s' instead", log.String())
	}
}

func TestDNSLookupError(t *testing.T) {
	log := newTestLogger(LogLevelDebug)

	// Override the defaul DNS resolver and restore at the end
	failDNS = true
	defer func() { failDNS = false }()

	cluster := NewCluster("cassandra1.invalid", "cassandra2.invalid")
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true

	// CreateSession() should attempt to resolve each DNS name "cassandraX.invalid"
	// and fail since it could not resolve any dns entries
	_, err := cluster.CreateSession()
	if err == nil {
		t.Fatal("CreateSession() should have returned an error")
	}

	if !strings.Contains(log.String(), "gocql: DNS error") {
		t.Fatalf("Expected to receive dns error log message  - got '%s' instead", log.String())
	}

	if err.Error() != "gocql: unable to create session: failed to resolve any of the provided hostnames" {
		t.Fatalf("Expected CreateSession() to fail with message  - got '%s' instead", err.Error())
	}
}

func TestStartupTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := newTestLogger(LogLevelDebug)

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	// Tell the server to never respond to Startup frame
	atomic.StoreInt32(&srv.TimeoutOnStartup, 1)

	startTime := time.Now()
	cluster := NewCluster(srv.Address)
	cluster.Logger = log
	cluster.ProtoVersion = int(defaultProto)
	cluster.disableControlConn = true
	// Set very long query connection timeout
	// so we know CreateSession() is using the ConnectTimeout
	cluster.Timeout = time.Second * 5
	cluster.ConnectTimeout = 600 * time.Millisecond
	// A single attempt, so the elapsed time measures ConnectTimeout alone
	cluster.ReconnectionPolicy = &ConstantReconnectionPolicy{MaxRetries: 0}

	// Create session should timeout during connect attempt
	_, err := cluster.CreateSession()
	if err == nil {
		t.Fatal("CreateSession() should have returned a timeout error")
	}

	elapsed := time.Since(startTime)
	if elapsed > time.Second*5 {
		t.Fatal("ConnectTimeout is not respected")
	}

	if !errors.Is(err, ErrNoConnectionsStarted) {
		t.Fatalf("Expected to receive no connections error - got '%s'", err)
	}

	if !strings.Contains(log.String(), "no response to connection startup within timeout") && !strings.Contains(log.String(), "no response received from cassandra within timeout period") {
		t.Fatalf("Expected to receive timeout log message  - got '%s'", log.String())
	}

	cancel()
}

func TestTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 2 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()

		select {
		case <-time.After(5 * time.Second):
			t.Errorf("no timeout")
		case <-ctx.Done():
		}
	}()

	now := time.Now()
	err = db.Query("timeout").ExecContext(ctx)
	if err == nil {
		t.Fatal("expected error got nil")
	}
	cancel()
	wg.Wait()

	elapsed := time.Since(now)
	if elapsed < 1*time.Second || elapsed > 4*time.Second {
		t.Fatalf("timeout is not respected (took %v)", elapsed.String())
	}
}

func TestCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 1 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// Make sure we finish the query without leftovers
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		err = db.Query("timeout").ExecContext(ctx)
		wg.Done()
	}()

	// The query will timeout after about 1 seconds, so cancel it after a short pause
	time.AfterFunc(20*time.Millisecond, cancel)
	wg.Wait()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected to get context cancel error: '%v', got '%v'", context.Canceled, err)
	}
}

// skipWithoutLocalAddresses skips a test whose nodes listen on addresses
// that this host does not have. Linux routes all of 127.0.0.0/8 to the
// loopback interface, and macOS only 127.0.0.1.
func skipWithoutLocalAddresses(t *testing.T, addresses []string) {
	t.Helper()

	for _, address := range addresses {
		listener, err := net.Listen("tcp", net.JoinHostPort(address, "0"))
		if err != nil {
			t.Skipf("cannot listen on %s: %v", address, err)
		}
		listener.Close()
	}
}

type testQueryObserver struct {
	metrics map[string]*hostMetrics
	logger  StructuredLogger
}

func (o *testQueryObserver) ObserveQuery(ctx context.Context, q ObservedQuery) {
	host := q.Host.ConnectAddress().String()
	o.metrics[host] = q.Metrics
	o.logger.Debug("Observed query.",
		NewLogFieldString("stmt", q.Statement),
		NewLogFieldInt("rows", q.Rows),
		NewLogFieldString("duration", q.End.Sub(q.Start).String()),
		NewLogFieldString("host", host),
		NewLogFieldInt("attempts", q.Metrics.Attempts),
		NewLogFieldString("latency", strconv.FormatInt(q.Metrics.TotalLatency, 10)),
		NewLogFieldError("err", q.Err))
}

func (o *testQueryObserver) GetMetrics(host *HostInfo) *hostMetrics {
	return o.metrics[host.ConnectAddress().String()]
}

// TestQueryRetry will test to make sure that gocql will execute
// the exact amount of retry queries designated by the user.
func TestQueryRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	db, err := newTestSession(defaultProto, srv.Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
			t.Errorf("no timeout")
		}
	}()

	rt := &SimpleRetryPolicy{NumRetries: 1}

	qry := db.Query("kill").RetryPolicy(rt)
	iter := qry.Iter()
	err = iter.Close()
	if err == nil {
		t.Fatalf("expected error")
	}

	requests := srv.nKillReq.Load()
	attempts := iter.Attempts()
	if requests != int64(attempts) {
		t.Fatalf("expected requests %v to match query attempts %v", requests, attempts)
	}

	// the query will only be attempted once, but is being retried
	if requests != int64(rt.NumRetries) {
		t.Fatalf("failed to retry the query %v time(s). Query executed %v times", rt.NumRetries, requests-1)
	}
}

func TestQueryMultinodeWithMetrics(t *testing.T) {
	log := newTestLogger(LogLevelNone)
	defer func() {
		os.Stdout.WriteString(log.String())
	}()

	// Build a 3 node cluster to test host metric mapping
	var nodes []*TestServer
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	skipWithoutLocalAddresses(t, addresses)
	// Can do with 1 context for all servers
	ctx := context.Background()
	for _, ip := range addresses {
		srv := NewTestServerWithAddress(ip+":0", t, defaultProto, ctx)
		defer srv.Stop()
		nodes = append(nodes, srv)
	}

	db, err := newTestSession(defaultProto, nodes[0].Address, nodes[1].Address, nodes[2].Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// 1 retry per host
	rt := &SimpleRetryPolicy{NumRetries: 3}
	observer := &testQueryObserver{metrics: make(map[string]*hostMetrics), logger: log}
	qry := db.Query("kill").RetryPolicy(rt).Observer(observer).Idempotent(true)
	iter := qry.Iter()
	err = iter.Close()
	if err == nil {
		t.Fatalf("expected error")
	}
	totalLatency := int64(0)
	totalAttempts := int64(0)

	for i, ip := range addresses {
		host := &HostInfo{connectAddress: net.ParseIP(ip)}
		observedMetrics := observer.GetMetrics(host)
		requests := int(nodes[i].nKillReq.Load())

		if requests != observedMetrics.Attempts {
			t.Fatalf("expected observed attempts %v to match server requests %v on host %v", observedMetrics.Attempts, requests, ip)
		}

		observedLatency := observedMetrics.TotalLatency
		totalLatency += observedLatency
		totalAttempts += int64(observedMetrics.Attempts)
	}

	observedLatency := totalLatency / totalAttempts
	if observedLatency != iter.Latency() {
		t.Fatalf("expected observed latency %v (%v/%v) to match query latency %v", observedLatency, totalLatency, totalAttempts, iter.Latency())
	}

	// the query will only be attempted once, but is being retried
	attempts := iter.Attempts()
	if attempts != rt.NumRetries {
		t.Fatalf("failed to retry the query %v time(s). Query executed %v times", rt.NumRetries, attempts)
	}

}

type testRetryPolicy struct {
	NumRetries int
}

func (t *testRetryPolicy) Attempt(qry RetryableQuery) bool {
	return qry.Attempts() <= t.NumRetries
}

func (t *testRetryPolicy) GetRetryType(err error) RetryType {
	return Retry
}

func TestSpeculativeExecution(t *testing.T) {
	log := newTestLogger(LogLevelDebug)
	defer func() {
		os.Stdout.WriteString(log.String())
	}()

	// Build a 3 node cluster
	var nodes []*TestServer
	var addresses = []string{
		"127.0.0.1",
		"127.0.0.2",
		"127.0.0.3",
	}
	skipWithoutLocalAddresses(t, addresses)
	// Can do with 1 context for all servers
	ctx := context.Background()
	for _, ip := range addresses {
		srv := NewTestServerWithAddress(ip+":0", t, defaultProto, ctx)
		defer srv.Stop()
		nodes = append(nodes, srv)
	}

	db, err := newTestSession(defaultProto, nodes[0].Address, nodes[1].Address, nodes[2].Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	// Create a test retry policy, 6 retries will cover 2 executions
	rt := &testRetryPolicy{NumRetries: 8}
	// test Speculative policy with 1 additional execution
	sp := &SimpleSpeculativeExecution{NumAttempts: 1, TimeoutDelay: 200 * time.Millisecond}

	// Build the query
	qry := db.Query("speculative").RetryPolicy(rt).SetSpeculativeExecutionPolicy(sp).Idempotent(true)

	// Execute the query and close, check that it doesn't error out
	if err := qry.Exec(); err != nil {
		t.Errorf("The query failed with '%v'!\n", err)
	}
	requests1 := nodes[0].nKillReq.Load()
	requests2 := nodes[1].nKillReq.Load()
	requests3 := nodes[2].nKillReq.Load()

	// Spec Attempts == 1, so expecting to see only 1 regular + 1 speculative = 2 nodes attempted
	if requests1 != 0 && requests2 != 0 && requests3 != 0 {
		t.Error("error: all 3 nodes were attempted, should have been only 2")
	}

	// Only the 4th request will generate results, so
	if requests1 != 4 && requests2 != 4 && requests3 != 4 {
		t.Error("error: none of 3 nodes was attempted 4 times!")
	}

	// "speculative" query will succeed on one arbitrary node after 4 attempts, so
	// expecting to see 4 (on successful node) + not more than 2 (as cancelled on another node) == 6
	if requests1+requests2+requests3 > 6 {
		t.Errorf("error: expected to see 6 attempts, got %v\n", requests1+requests2+requests3)
	}
}

func TestResultMetadataChangedDuringPrepare(t *testing.T) {
	const stmt = "SELECT a FROM ks.tbl"
	preparing := &inflightPrepare{done: make(chan struct{})}
	defer close(preparing.done)
	var startPreparing atomic.Value // func(), called by the server while it executes the statement

	writeColumns := func(resp *framer) {
		resp.writeString("ks")
		resp.writeString("tbl")
		resp.writeString("a")
		resp.writeShort(uint16(TypeInt))
	}
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion5,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opPrepare:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte("id"))
				resp.writeShortBytes([]byte("old"))
				resp.writeInt(0) // flags of the request
				resp.writeInt(0) // columns
				resp.writeInt(0) // partition key columns
				resp.writeInt(int32(flagGlobalTableSpec))
				resp.writeInt(1)
				writeColumns(resp)
			case opExecute:
				startPreparing.Load().(func())()
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindRows)
				resp.writeInt(int32(flagGlobalTableSpec | flagMetaDataChanged))
				resp.writeInt(1)
				resp.writeShortBytes([]byte("new"))
				writeColumns(resp)
				resp.writeInt(1) // rows
				resp.writeBytes([]byte{0, 0, 0, 7})
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	db, err := newTestSession(protoVersion5, srv.Address)
	require.NoError(t, err)
	defer db.Close()
	key := db.stmtsLRU.keyFor(db.ring.allHosts()[0].HostID(), "", stmt)
	startPreparing.Store(func() { db.stmtsLRU.add(key, preparing) })

	var a int
	require.NotPanics(t, func() { err = db.Query(stmt).Scan(&a) })
	require.NoError(t, err)
	require.Equal(t, 7, a)
	cached, _ := db.stmtsLRU.get(key)
	require.Same(t, preparing, cached)
}

// This tests that the policy connection pool handles SSL correctly
func TestPolicyConnPoolSSL(t *testing.T) {
	srv := NewSSLTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := createTestSslCluster(srv.Address, defaultProto, true)
	cluster.PoolConfig.HostSelectionPolicy = RoundRobinHostPolicy()

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("failed to create new session: %v", err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatalf("query failed due to error: %v", err)
	}
	db.Close()

	// wait for the pool to drain
	time.Sleep(100 * time.Millisecond)
	size := db.pool.Size()
	if size != 0 {
		t.Fatalf("connection pool did not drain, still contains %d connections", size)
	}
}

func TestQueryTimeout(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1 * time.Millisecond

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	ch := make(chan error, 1)

	go func() {
		err := db.Query("timeout").Exec()
		if err != nil {
			ch <- err
			return
		}
		t.Errorf("err was nil, expected to get a timeout after %v", db.cfg.Timeout)
	}()

	select {
	case err := <-ch:
		if err != ErrTimeoutNoResponse {
			t.Fatalf("expected to get %v for timeout got %v", ErrTimeoutNoResponse, err)
		}
	case <-time.After(40*time.Millisecond + db.cfg.Timeout):
		// ensure that the query goroutines have been scheduled
		t.Fatalf("query did not timeout after %v", db.cfg.Timeout)
	}
}

func BenchmarkSingleConn(b *testing.B) {
	srv := NewTestServer(b, 3, context.Background())
	defer srv.Stop()

	cluster := testCluster(3, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 500 * time.Millisecond
	cluster.NumConns = 1
	db, err := cluster.CreateSession()
	if err != nil {
		b.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := db.Query("void").Exec()
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestQueryTimeoutReuseStream(t *testing.T) {
	t.Skip("no longer tests anything")
	// TODO(zariel): move this to conn test, we really just want to check what
	// happens when a conn is

	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1 * time.Millisecond
	cluster.NumConns = 1

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	db.Query("slow").Exec()

	err = db.Query("void").Exec()
	if err != nil {
		t.Fatal(err)
	}
}

func TestQueryTimeoutClose(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	// Set the timeout arbitrarily low so that the query hits the timeout in a
	// timely manner.
	cluster.Timeout = 1000 * time.Millisecond
	cluster.NumConns = 1

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}

	ch := make(chan error)
	go func() {
		err := db.Query("timeout").Exec()
		ch <- err
	}()
	// ensure that the above goroutine gets sheduled
	time.Sleep(50 * time.Millisecond)

	db.Close()
	select {
	case err = <-ch:
	case <-time.After(1 * time.Second):
		t.Fatal("timedout waiting to get a response once cluster is closed")
	}

	if err != ErrConnectionClosed {
		t.Fatalf("expected to get %v got %v", ErrConnectionClosed, err)
	}
}

func TestStream0(t *testing.T) {
	// TODO: replace this with type check
	const expErr = "gocql: received unexpected frame on stream 0"

	var buf bytes.Buffer
	f := newFramer(nil, protoVersion4, GlobalTypes)
	f.writeHeader(0, opResult, 0)
	f.writeInt(resultKindVoid)
	f.buf[0] |= 0x80
	if err := f.finish(); err != nil {
		t.Fatal(err)
	}
	if err := f.writeTo(&buf); err != nil {
		t.Fatal(err)
	}

	clientConn, serverConn := net.Pipe()
	defer clientConn.Close()
	defer serverConn.Close()

	conn := &Conn{
		r: &connReader{
			r:    bufio.NewReader(&buf),
			conn: clientConn,
		},
		streams: streams.New(protoVersion4),
		session: &Session{
			types: GlobalTypes,
		},
		logger: NewLogger(LogLevelNone),
	}
	conn.initFramerPools()

	err := conn.recv(context.Background(), false)
	if err == nil {
		t.Fatal("expected to get an error on stream 0")
	} else if !strings.HasPrefix(err.Error(), expErr) {
		t.Fatalf("expected to get error prefix %q got %q", expErr, err.Error())
	}
}

// failingConnReader reads data, and then fails with err.
type failingConnReader struct {
	net.Conn
	data *bytes.Reader
	err  error
}

func (r *failingConnReader) Read(p []byte) (int, error) {
	if r.data.Len() == 0 {
		return 0, r.err
	}
	return r.data.Read(p)
}

func (r *failingConnReader) SetTimeout(time.Duration) {}

func (r *failingConnReader) GetTimeout() time.Duration { return 0 }

// TestConnRecvFrameBodyReadError receives a response whose body cannot be
// read. A request that is still waiting gets the error. When the body was not
// read to its end, recv returns the error too, for which serve closes the
// connection.
func TestConnRecvFrameBodyReadError(t *testing.T) {
	const stream = 1
	readTimeout := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	// The connection of a HostDialer can fail with any error.
	notNetError := errors.New("transport failed")

	response := newFramer(nil, protoVersion4, GlobalTypes)
	response.writeHeader(0, opResult, stream)
	response.writeInt(resultKindVoid)
	response.buf[0] |= 0x80
	require.NoError(t, response.finish())

	compressedWithoutCompressor := append([]byte(nil), response.buf...)
	compressedWithoutCompressor[1] |= flagCompress

	oversized := append([]byte(nil), response.buf[:frameHeadSize]...)
	binary.BigEndian.PutUint32(oversized[5:], maxFrameSize+1)

	negativeLength := append([]byte(nil), response.buf[:frameHeadSize]...)
	binary.BigEndian.PutUint32(negativeLength[5:], 1<<31)

	cutShort := response.buf[:len(response.buf)-1]

	tests := []struct {
		name string
		// received is what the connection reads before its reads fail with
		// readErr.
		received []byte
		readErr  error
		// timedOut is whether the request gave up before its response came.
		timedOut bool
		// wantFatal is whether recv returns the error.
		wantFatal bool
	}{
		{name: "body cut short by a read timeout", received: cutShort, readErr: readTimeout, wantFatal: true},
		{name: "body cut short after the request timed out", received: cutShort, readErr: readTimeout, timedOut: true, wantFatal: true},
		{name: "body cut short by an error that is no net.Error", received: cutShort, readErr: notNetError, wantFatal: true},
		{name: "oversized body cannot be discarded", received: oversized, readErr: readTimeout, wantFatal: true},
		{name: "negative body length", received: negativeLength, wantFatal: true},
		{name: "body cannot be decompressed", received: compressedWithoutCompressor, readErr: readTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			call := &callReq{
				timeout:  make(chan struct{}),
				streamID: stream,
				resp:     make(chan callResp, 1),
			}
			if tt.timedOut {
				// Nothing receives from a request that timed out.
				call.resp = make(chan callResp)
				close(call.timeout)
			}
			conn := &Conn{
				r:       &failingConnReader{data: bytes.NewReader(tt.received), err: tt.readErr},
				calls:   map[int]*callReq{stream: call},
				version: protoVersion4,
				streams: streams.New(protoVersion4),
				session: &Session{types: GlobalTypes},
				logger:  NewLogger(LogLevelNone),
			}
			conn.initFramerPools()

			err := conn.recv(context.Background(), true)

			if !tt.timedOut {
				select {
				case resp := <-call.resp:
					require.Error(t, resp.err, "the request gets the error")
					if tt.wantFatal && tt.readErr != nil {
						require.ErrorIs(t, resp.err, tt.readErr)
					}
				default:
					t.Fatal("the request was not given the error")
				}
			}
			if !tt.wantFatal {
				require.NoError(t, err, "the connection is at the next frame")
				return
			}
			require.Error(t, err, "the connection is not at the next frame")
			if tt.readErr != nil {
				require.ErrorIs(t, err, tt.readErr)
			}
		})
	}
}

func TestContext_Timeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, defaultProto, ctx)
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 5 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx, cancel = context.WithCancel(ctx)
	cancel()

	err = db.Query("timeout").WithContext(ctx).Exec()
	if err != context.Canceled {
		t.Fatalf("expected to get context cancel error: %v got %v", context.Canceled, err)
	}
}

func TestContext_CanceledBeforeExec(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var reqCount uint64

	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		recvHook: func(f *framer) {
			if f.header.op == opStartup || f.header.op == opOptions {
				// ignore statup and heartbeat messages
				return
			}
			atomic.AddUint64(&reqCount, 1)
		},
	}.newServer(t, ctx)

	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.Timeout = 5 * time.Second
	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	startupRequestCount := atomic.LoadUint64(&reqCount)

	ctx, cancel = context.WithCancel(ctx)
	cancel()

	err = db.Query("timeout").WithContext(ctx).Exec()
	if err != context.Canceled {
		t.Fatalf("expected to get context cancel error: %v got %v", context.Canceled, err)
	}

	// Queries are executed by separate goroutine and we don't have a synchronization point that would allow us to
	// check if a request was sent or not.
	// Fall back to waiting a little bit.
	time.Sleep(100 * time.Millisecond)

	queryRequestCount := atomic.LoadUint64(&reqCount) - startupRequestCount
	if queryRequestCount != 0 {
		t.Fatalf("expected that no request is sent to server, sent %d requests", queryRequestCount)
	}
}

// tcpConnPair returns a matching set of a TCP client side and server side connection.
func tcpConnPair() (s, c net.Conn, err error) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		// maybe ipv6 works, if ipv4 fails?
		l, err = net.Listen("tcp6", "[::1]:0")
		if err != nil {
			return nil, nil, err
		}
	}
	defer l.Close() // we only try to accept one connection, so will stop listening.

	addr := l.Addr()
	done := make(chan struct{})
	var errDial error
	go func(done chan<- struct{}) {
		c, errDial = net.Dial(addr.Network(), addr.String())
		close(done)
	}(done)

	s, err = l.Accept()
	<-done

	if err == nil {
		err = errDial
	}

	if err != nil {
		if s != nil {
			s.Close()
		}
		if c != nil {
			c.Close()
		}
	}

	return s, c, err
}

func TestWriteCoalescing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, client, err := tcpConnPair()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{}, 1)
	var (
		buf      bytes.Buffer
		bufMutex sync.Mutex
	)
	go func() {
		defer close(done)
		defer server.Close()
		var err error
		b := make([]byte, 256)
		var n int
		for {
			if n, err = server.Read(b); err != nil {
				break
			}
			bufMutex.Lock()
			buf.Write(b[:n])
			bufMutex.Unlock()
		}
		if err != io.EOF {
			t.Errorf("unexpected read error: %v", err)
		}
	}()
	enqueued := make(chan struct{})
	resetTimer := make(chan struct{})
	w := &writeCoalescer{
		writeCh: make(chan writeRequest),
		c:       client,
		quit:    ctx.Done(),
		timeout: 500 * time.Millisecond,
		testEnqueuedHook: func() {
			enqueued <- struct{}{}
		},
		testFlushedHook: func() {
			client.Close()
		},
	}
	timerC := make(chan time.Time, 1)
	go func() {
		w.writeFlusherImpl(timerC, func() { resetTimer <- struct{}{} })
	}()

	go func() {
		if _, err := w.writeContext(context.Background(), []byte("one")); err != nil {
			t.Error(err)
		}
	}()

	go func() {
		if _, err := w.writeContext(context.Background(), []byte("two")); err != nil {
			t.Error(err)
		}
	}()

	<-enqueued
	<-resetTimer
	<-enqueued

	// flush
	timerC <- time.Now()

	<-done

	if got := buf.String(); got != "onetwo" && got != "twoone" {
		t.Fatalf("expected to get %q got %q", "onetwo or twoone", got)
	}
}

func TestWriteCoalescing_WriteAfterClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var buf bytes.Buffer
	defer cancel()
	server, client, err := tcpConnPair()
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{}, 1)
	go func() {
		io.Copy(&buf, server)
		server.Close()
		close(done)
	}()
	w := newWriteCoalescer(client, 0, 5*time.Millisecond, ctx.Done())

	// ensure 1 write works
	if _, err := w.writeContext(context.Background(), []byte("one")); err != nil {
		t.Fatal(err)
	}

	client.Close()
	<-done
	if v := buf.String(); v != "one" {
		t.Fatalf("expected buffer to be %q got %q", "one", v)
	}

	// now close and do a write, we should error
	cancel()
	client.Close() // close client conn too, since server won't see the answer anyway.

	if _, err := w.writeContext(context.Background(), []byte("two")); err == nil {
		t.Fatal("expected to get error for write after closing")
	} else if err != io.EOF {
		t.Fatalf("expected to get EOF got %v", err)
	}
}

func TestSkipMetadata(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewTestServer(t, protoVersion4, ctx)
	defer srv.Stop()

	db, err := newTestSession(protoVersion4, srv.Address)
	if err != nil {
		t.Fatalf("NewCluster: %v", err)
	}
	defer db.Close()

	if err := db.Query("select nometadata").Exec(); err != nil {
		t.Fatalf("expected no error got: %v", err)
	}

	if err := db.Query("select metadata").Exec(); err != nil {
		t.Fatalf("expected no error got: %v", err)
	}
}

type recordingFrameHeaderObserver struct {
	t      *testing.T
	mu     sync.Mutex
	frames []ObservedFrameHeader
}

func (r *recordingFrameHeaderObserver) ObserveFrameHeader(ctx context.Context, frm ObservedFrameHeader) {
	r.mu.Lock()
	r.frames = append(r.frames, frm)
	r.mu.Unlock()
}

func (r *recordingFrameHeaderObserver) getFrames() []ObservedFrameHeader {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.frames
}

func TestFrameHeaderObserver(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.NumConns = 1
	observer := &recordingFrameHeaderObserver{t: t}
	cluster.FrameHeaderObserver = observer

	db, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Query("void").Exec(); err != nil {
		t.Fatal(err)
	}

	frames := observer.getFrames()
	expFrames := []frameOp{opSupported, opReady, opResult}
	if len(frames) != len(expFrames) {
		t.Fatalf("Expected to receive %d frames, instead received %d", len(expFrames), len(frames))
	}

	for i, op := range expFrames {
		if op != frames[i].Opcode {
			t.Fatalf("expected frame %d to be %v got %v", i, op, frames[i])
		}
	}
	voidResultFrame := frames[2]
	if voidResultFrame.Length != int32(4) {
		t.Fatalf("Expected to receive frame with body length 4, instead received body length %d", voidResultFrame.Length)
	}
}

func NewTestServerWithAddress(addr string, t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	return newTestServerOpts{
		addr:     addr,
		protocol: protocol,
	}.newServer(t, ctx)
}

type newTestServerOpts struct {
	addr     string
	protocol uint8
	recvHook func(*framer)

	customRequestHandler       func(srv *TestServer, reqFrame, respFrame *framer) error
	dontFailOnProtocolMismatch bool
	// supported returns the SUPPORTED options sent on conn, when set.
	supported func(conn net.Conn) map[string][]string
}

func (nts newTestServerOpts) newServer(t testing.TB, ctx context.Context) *TestServer {
	laddr, err := net.ResolveTCPAddr("tcp", nts.addr)
	if err != nil {
		t.Fatal(err)
	}

	listen, err := net.ListenTCP("tcp", laddr)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	srv := &TestServer{
		Address:    listen.Addr().String(),
		listen:     listen,
		t:          t,
		protocol:   nts.protocol,
		headerSize: 9,
		ctx:        ctx,
		cancel:     cancel,

		onRecv: nts.recvHook,

		customRequestHandler:       nts.customRequestHandler,
		dontFailOnProtocolMismatch: nts.dontFailOnProtocolMismatch,
		supported:                  nts.supported,
	}

	go srv.closeWatch()
	go srv.serve()

	return srv
}

func NewTestServer(t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	return NewTestServerWithAddress("127.0.0.1:0", t, protocol, ctx)
}

func NewSSLTestServer(t testing.TB, protocol uint8, ctx context.Context) *TestServer {
	pem, err := ioutil.ReadFile("testdata/pki/ca.crt")
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(pem) {
		t.Fatalf("Failed parsing or appending certs")
	}
	mycert, err := tls.LoadX509KeyPair("testdata/pki/cassandra.crt", "testdata/pki/cassandra.key")
	if err != nil {
		t.Fatalf("could not load cert")
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{mycert},
		RootCAs:      certPool,
	}
	listen, err := tls.Listen("tcp", "127.0.0.1:0", config)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	srv := &TestServer{
		Address:    listen.Addr().String(),
		listen:     listen,
		t:          t,
		protocol:   protocol,
		headerSize: 9,
		ctx:        ctx,
		cancel:     cancel,
	}

	go srv.closeWatch()
	go srv.serve()
	return srv
}

func TestUnsupportedCompressionIsLogged(t *testing.T) {
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(1)
				resp.writeString("COMPRESSION")
				resp.writeStringList([]string{"lz4"})
			default:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	logger := newTestLogger(LogLevelWarn)
	cluster := testCluster(protoVersion4, srv.Address)
	cluster.Compressor = unsupportedCompressor{}
	cluster.Logger = logger
	db, err := cluster.CreateSession()
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Query("void").Exec())
	require.Contains(t, logger.String(), "doesn't support the configured compression")
}

// unsupportedCompressor has a name that no server supports.
type unsupportedCompressor struct {
	Compressor
}

func (unsupportedCompressor) Name() string { return "none" }

type TestServer struct {
	Address          string
	TimeoutOnStartup int32
	t                testing.TB
	listen           net.Listener
	nKillReq         atomic.Int64

	protocol   byte
	headerSize int
	ctx        context.Context
	cancel     context.CancelFunc

	mu     sync.Mutex
	closed bool

	// onRecv is a hook point for tests, called in receive loop.
	onRecv func(*framer)

	// customRequestHandler allows overriding the default request handling for testing purposes.
	customRequestHandler       func(srv *TestServer, reqFrame, respFrame *framer) error
	dontFailOnProtocolMismatch bool
	// supported returns the SUPPORTED options sent on a connection, when set.
	supported func(conn net.Conn) map[string][]string
}

func (srv *TestServer) closeWatch() {
	<-srv.ctx.Done()

	srv.mu.Lock()
	defer srv.mu.Unlock()

	srv.closeLocked()
}

// isClientClosed reports whether reading from a client failed because it closed
// the connection. A client that closes it before it has read a response, as a
// session does with the requests it abandons in Close, resets the connection.
func isClientClosed(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET)
}

func (srv *TestServer) serve() {
	defer srv.listen.Close()
	for !srv.isClosed() {
		conn, err := srv.listen.Accept()
		if err != nil {
			break
		}

		go func(conn net.Conn) {
			var startupCompleted bool
			var useProtoV5 bool
			var segments segmentReader

			defer conn.Close()
			for !srv.isClosed() {
				var reader io.Reader = conn

				if useProtoV5 && startupCompleted {
					frame, _, err := segments.read(conn, nil)
					if err != nil {
						if isClientClosed(err) {
							return
						}
						srv.errorLocked(err)
						return
					}
					reader = bytes.NewReader(frame)
				}

				framer, err := srv.readFrame(reader)
				if err != nil {
					if isClientClosed(err) {
						return
					}
					srv.errorLocked(err)
					return
				}

				if srv.onRecv != nil {
					srv.onRecv(framer)
				}

				srv.process(conn, framer, &useProtoV5, &startupCompleted)
			}
		}(conn)
	}
}

func (srv *TestServer) isClosed() bool {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.closed
}

func (srv *TestServer) closeLocked() {
	if srv.closed {
		return
	}

	srv.closed = true

	srv.listen.Close()
	srv.cancel()
}

func (srv *TestServer) Stop() {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	srv.closeLocked()
}

func (srv *TestServer) errorLocked(err interface{}) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.closed {
		return
	}
	srv.t.Error(err)
}

func (srv *TestServer) process(conn net.Conn, reqFrame *framer, useProtoV5, startupCompleted *bool) {
	head := reqFrame.header
	if head == nil {
		srv.errorLocked("process frame with a nil header")
		return
	}
	// use the configured version unless it wasn't specified
	version := srv.protocol
	if version == 0 {
		version = byte(head.version)
	}
	respFrame := newFramer(nil, version, GlobalTypes)

	if srv.customRequestHandler != nil {
		if err := srv.customRequestHandler(srv, reqFrame, respFrame); err != nil {
			srv.errorLocked(err)
			return
		}
		// Dont like this but...
		goto finish
	}

	switch head.op {
	case opStartup:
		if atomic.LoadInt32(&srv.TimeoutOnStartup) > 0 {
			// Do not respond to startup command
			// wait until we get a cancel signal
			select {
			case <-srv.ctx.Done():
				return
			}
		}
		respFrame.writeHeader(0, opReady, head.stream)
	case opOptions:
		respFrame.writeHeader(0, opSupported, head.stream)
		if srv.supported != nil {
			respFrame.writeStringMultiMap(srv.supported(conn))
		} else {
			respFrame.writeShort(0)
		}
	case opQuery:
		query, err := reqFrame.readLongString()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		first := query
		if n := strings.Index(query, " "); n > 0 {
			first = first[:n]
		}
		switch strings.ToLower(first) {
		case "kill":
			srv.nKillReq.Add(1)
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(0x1001)
			respFrame.writeString("query killed")
		case "use":
			respFrame.writeInt(resultKindKeyspace)
			respFrame.writeString(strings.TrimSpace(query[3:]))
		case "void":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindVoid)
		case "timeout":
			<-srv.ctx.Done()
			return
		case "slow":
			go func() {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindVoid)
				respFrame.buf[0] = srv.protocol | 0x80
				select {
				case <-srv.ctx.Done():
					return
				case <-time.After(50 * time.Millisecond):
					respFrame.finish()
					respFrame.writeTo(conn)
				}
			}()
			return
		case "speculative":
			srv.nKillReq.Add(1)
			if srv.nKillReq.Load() > 3 {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindVoid)
				respFrame.writeString("speculative query success on the node " + srv.Address)
			} else {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0x1001)
				respFrame.writeString("speculative error")
				rand.Seed(time.Now().UnixNano())
				<-time.After(time.Millisecond * 120)
			}
		default:
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindVoid)
		}
	case opError:
		respFrame.writeHeader(0, opError, head.stream)
		respFrame.buf = append(respFrame.buf, reqFrame.buf...)
	case opPrepare:
		query, err := reqFrame.readLongString()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		name := strings.TrimPrefix(query, "select ")
		if n := strings.Index(name, " "); n > 0 {
			name = name[:n]
		}
		switch strings.ToLower(name) {
		case "nometadata":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindPrepared)
			// <id>
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, 1))
			// <metadata>
			respFrame.writeInt(0) // <flags>
			respFrame.writeInt(0) // <columns_count>
			if srv.protocol >= protoVersion4 {
				respFrame.writeInt(0) // <pk_count>
			}
			// <result_metadata>
			respFrame.writeInt(int32(flagNoMetaData)) // <flags>
			respFrame.writeInt(0)
		case "metadata":
			respFrame.writeHeader(0, opResult, head.stream)
			respFrame.writeInt(resultKindPrepared)
			// <id>
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, 2))
			// <metadata>
			respFrame.writeInt(0) // <flags>
			respFrame.writeInt(0) // <columns_count>
			if srv.protocol >= protoVersion4 {
				respFrame.writeInt(0) // <pk_count>
			}
			// <result_metadata>
			respFrame.writeInt(int32(flagGlobalTableSpec)) // <flags>
			respFrame.writeInt(1)                          // <columns_count>
			// <global_table_spec>
			respFrame.writeString("keyspace")
			respFrame.writeString("table")
			// <col_spec_0>
			respFrame.writeString("col0")             // <name>
			respFrame.writeShort(uint16(TypeBoolean)) // <type>
		default:
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(0)
			respFrame.writeString("unsupported query: " + name)
		}
	case opExecute:
		b, err := reqFrame.readShortBytes()
		if err != nil {
			srv.errorLocked(err)
			return
		}
		id := binary.BigEndian.Uint64(b)
		// <query_parameters>
		reqFrame.readConsistency() // <consistency>
		var flags uint32
		if srv.protocol > protoVersion4 {
			ui, err := reqFrame.readInt()
			if err != nil {
				srv.errorLocked(err)
				return
			}
			flags = uint32(ui)
		} else {
			b, err := reqFrame.readByte()
			if err != nil {
				srv.errorLocked(err)
				return
			}
			flags = uint32(b)
		}
		switch id {
		case 1:
			if flags&flagSkipMetaData != 0 {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0)
				respFrame.writeString("skip metadata unexpected")
			} else {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindRows)
				// <metadata>
				respFrame.writeInt(0) // <flags>
				respFrame.writeInt(0) // <columns_count>
				// <rows_count>
				respFrame.writeInt(0)
			}
		case 2:
			if flags&flagSkipMetaData != 0 {
				respFrame.writeHeader(0, opResult, head.stream)
				respFrame.writeInt(resultKindRows)
				// <metadata>
				respFrame.writeInt(0) // <flags>
				respFrame.writeInt(0) // <columns_count>
				// <rows_count>
				respFrame.writeInt(0)
			} else {
				respFrame.writeHeader(0, opError, head.stream)
				respFrame.writeInt(0)
				respFrame.writeString("skip metadata expected")
			}
		default:
			respFrame.writeHeader(0, opError, head.stream)
			respFrame.writeInt(ErrCodeUnprepared)
			respFrame.writeString("unprepared")
			respFrame.writeShortBytes(binary.BigEndian.AppendUint64(nil, id))
		}
	default:
		respFrame.writeHeader(0, opError, head.stream)
		respFrame.writeInt(0)
		respFrame.writeString("not supported")
	}

finish:

	respFrame.buf[0] |= 0x80

	if err := respFrame.finish(); err != nil {
		srv.errorLocked(err)
	}

	if *useProtoV5 && *startupCompleted {
		segment, err := appendUncompressedSegment(nil, respFrame.buf, true)
		if err == nil {
			_, err = conn.Write(segment)
		}
		if err != nil {
			srv.errorLocked(err)
			return
		}
	} else {
		if err := respFrame.writeTo(conn); err != nil {
			srv.errorLocked(err)
		}

		if reqFrame.header.op == opStartup {
			*startupCompleted = true
			if head.version == protoVersion5 {
				*useProtoV5 = true
			}
		}
	}
}

func (srv *TestServer) readFrame(reader io.Reader) (*framer, error) {
	buf := make([]byte, srv.headerSize)
	head, err := readHeader(reader, buf)
	if err != nil {
		return nil, err
	}
	framer := newFramer(nil, srv.protocol, GlobalTypes)

	err = framer.readFrame(reader, &head, nil)
	if err != nil {
		return nil, err
	}

	// should be a request frame
	if head.version.response() {
		return nil, fmt.Errorf("expected to read a request frame got version: %v", head.version)
	} else if !srv.dontFailOnProtocolMismatch && head.version.version() != srv.protocol {
		return nil, fmt.Errorf("expected to read protocol version 0x%x got 0x%x", srv.protocol, head.version.version())
	}

	return framer, nil
}

func TestConnProcessAllFramesInSingleSegment(t *testing.T) {
	server, client, err := tcpConnPair()
	require.NoError(t, err)

	c := &Conn{
		r: &connReader{
			conn: server,
			r:    bufio.NewReader(server),
		},
		calls:      make(map[int]*callReq),
		version:    protoVersion5,
		addr:       server.RemoteAddr().String(),
		streams:    streams.New(protoVersion5),
		isSchemaV2: true,
		w: &deadlineContextWriter{
			w:         server,
			timeout:   time.Second * 10,
			semaphore: make(chan struct{}, 1),
			quit:      make(chan struct{}),
		},
		writeTimeout: time.Second * 10,
		session:      &Session{types: GlobalTypes},
		logger:       &defaultLogger{},
	}
	c.initFramerPools()

	call1 := &callReq{
		timeout:  make(chan struct{}),
		streamID: 1,
		resp:     make(chan callResp),
	}

	call2 := &callReq{
		timeout:  make(chan struct{}),
		streamID: 2,
		resp:     make(chan callResp),
	}

	c.calls[1] = call1
	c.calls[2] = call2

	req := writeQueryFrame{
		statement: "SELECT * FROM system.local",
		params: queryParams{
			consistency: Quorum,
			keyspace:    "gocql_test",
		},
	}

	framer1 := newFramer(nil, protoVersion5, GlobalTypes)
	err = req.buildFrame(framer1, 1)
	require.NoError(t, err)

	framer2 := newFramer(nil, protoVersion5, GlobalTypes)
	err = req.buildFrame(framer2, 2)
	require.NoError(t, err)

	go func() {
		var buf []byte
		buf = append(buf, framer1.buf...)
		buf = append(buf, framer2.buf...)

		uncompressedSegment, err := appendUncompressedSegment(nil, buf, true)
		require.NoError(t, err)

		_, err = client.Write(uncompressedSegment)
		require.NoError(t, err)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.recvSegment(ctx)
	}()

	go func() {
		resp1 := <-call1.resp
		close(call1.timeout)
		// Skipping here the header of the frame because resp.framer contains already parsed header
		// and resp.framer.buf contains frame body
		require.Equal(t, framer1.buf[9:], resp1.framer.buf)

		resp2 := <-call2.resp
		close(call2.timeout)
		require.Equal(t, framer2.buf[9:], resp2.framer.buf)
	}()

	select {
	case <-ctx.Done():
		t.Fatal("Timed out waiting for frames")
	case err := <-errCh:
		require.NoError(t, err)
	}
}

func TestObserveKeyspace(t *testing.T) {
	for _, tt := range []struct {
		proto       protoVersion
		setKeyspace string
		want        string
	}{
		{proto: protoVersion5, setKeyspace: "", want: ""},
		{proto: protoVersion5, setKeyspace: "other", want: "other"},
		{proto: protoVersion4, setKeyspace: "other", want: ""},
	} {
		t.Run(fmt.Sprintf("v%d %q", tt.proto, tt.setKeyspace), func(t *testing.T) {
			srv := newTestServerOpts{
				addr:     "127.0.0.1:0",
				protocol: uint8(tt.proto),
				customRequestHandler: func(_ *TestServer, req, resp *framer) error {
					switch req.header.op {
					case opStartup:
						resp.writeHeader(0, opReady, req.header.stream)
					case opOptions:
						resp.writeHeader(0, opSupported, req.header.stream)
						resp.writeShort(0)
					default:
						resp.writeHeader(0, opResult, req.header.stream)
						resp.writeInt(resultKindVoid)
					}
					return nil
				},
			}.newServer(t, context.Background())
			defer srv.Stop()
			db, err := newTestSession(tt.proto, srv.Address)
			require.NoError(t, err)
			defer db.Close()

			query := db.Query("void")
			batch := db.Batch(LoggedBatch).Query("void")
			if tt.setKeyspace != "" {
				query.SetKeyspace(tt.setKeyspace)
				batch.SetKeyspace(tt.setKeyspace)
			}

			// before protocol 5 the driver may ignore or reject SetKeyspace
			requireNoErrorV5 := func(err error) {
				if tt.proto >= protoVersion5 {
					require.NoError(t, err)
				}
			}

			observed := "not called"
			query.Observer(unitFuncQueryObserver(func(_ context.Context, o ObservedQuery) { observed = o.Keyspace }))
			requireNoErrorV5(query.Exec())
			require.Equal(t, tt.want, observed)

			observed = "not called"
			batch.Observer(unitFuncBatchObserver(func(_ context.Context, o ObservedBatch) { observed = o.Keyspace }))
			requireNoErrorV5(batch.Exec())
			require.Equal(t, tt.want, observed)
		})
	}
}

type unitFuncQueryObserver func(context.Context, ObservedQuery)

func (f unitFuncQueryObserver) ObserveQuery(ctx context.Context, o ObservedQuery) { f(ctx, o) }

// TestObserveQueryByteMetrics checks that the observer sees uncompressed body
// sizes, excluding frame and segment overhead, for each protocol version.
func TestObserveQueryByteMetrics(t *testing.T) {
	for _, proto := range []byte{protoVersion4, protoVersion5} {
		t.Run(fmt.Sprintf("v%d", proto), func(t *testing.T) {
			srv := NewTestServer(t, proto, context.Background())
			defer srv.Stop()
			db, err := newTestSession(protoVersion(proto), srv.Address)
			require.NoError(t, err)
			defer db.Close()

			var observed ObservedQuery
			observer := unitFuncQueryObserver(func(_ context.Context, o ObservedQuery) { observed = o })
			require.NoError(t, db.Query("void").Observer(observer).Exec())

			require.Positive(t, observed.BytesTx)
			require.Equal(t, int64(4), observed.BytesRx) // resultKindVoid
		})
	}
}

func TestStartupOptions(t *testing.T) {
	received := make(chan map[string]string, 1)
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				options, err := readStringMap(req)
				if err != nil {
					return err
				}
				select {
				case received <- options:
				default:
				}
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(1)
				resp.writeString("EXTENSION")
				resp.writeStringList([]string{"a", "b"})
			default:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	cluster := testCluster(defaultProto, srv.Address)
	cluster.StartupOptions = func(host *HostInfo, supported map[string][]string) map[string]string {
		return map[string]string{
			"HOST":             host.ConnectAddress().String(),
			"EXTENSION":        strings.Join(supported["EXTENSION"], ","),
			"APPLICATION_NAME": "app",
			"COMPRESSION":      "lz4",
			"compression":      "lz4",
			"CQL_VERSION":      "4.0.0",
			"DRIVER_NAME":      "other",
			"Driver_Version":   "0",
		}
	}
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	defer session.Close()

	require.Equal(t, map[string]string{
		"HOST":             "127.0.0.1",
		"EXTENSION":        "a,b",
		"APPLICATION_NAME": "app",
		"CQL_VERSION":      cluster.CQLVersion,
		"DRIVER_NAME":      driverName,
		"DRIVER_VERSION":   driverVersion,
	}, <-received)
}

func readStringMap(f *framer) (map[string]string, error) {
	n, err := f.readShort()
	if err != nil {
		return nil, err
	}
	m := make(map[string]string, n)
	for i := 0; i < int(n); i++ {
		name, err := f.readString()
		if err != nil {
			return nil, err
		}
		m[name], err = f.readString()
		if err != nil {
			return nil, err
		}
	}
	return m, nil
}

// TestWarningsAndPayloadWithoutRows checks that the warnings and the custom
// payload of a response that has no rows can be read from the Iter.
func TestWarningsAndPayloadWithoutRows(t *testing.T) {
	warnings := []string{"the batch is too large"}
	payload := map[string][]byte{"key": []byte("value")}
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: defaultProto,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			default:
				resp.writeHeader(flagWarning|flagCustomPayload, opResult, req.header.stream)
				resp.writeStringList(warnings)
				resp.writeBytesMap(payload)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()
	session, err := newTestSession(defaultProto, srv.Address)
	require.NoError(t, err)
	defer session.Close()

	for name, iter := range map[string]*Iter{
		"query": session.Query("void").Iter(),
		"batch": session.Batch(LoggedBatch).Query("void").Iter(),
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, warnings, iter.Warnings())
			require.Equal(t, payload, iter.GetCustomPayload())
			require.NoError(t, iter.Close())
		})
	}
}

type payloadRecorder struct {
	mu     sync.Mutex
	events []ResponsePayloadEvent
}

func (r *payloadRecorder) OnResponsePayload(event ResponsePayloadEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *payloadRecorder) take() []ResponsePayloadEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	events := r.events
	r.events = nil
	return events
}

func TestResponsePayloadListener(t *testing.T) {
	payload := map[string][]byte{"key": []byte("value")}
	var failures int32
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			stream := req.header.stream
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, stream)
			case opOptions:
				resp.writeHeader(0, opSupported, stream)
				resp.writeShort(0)
			case opPrepare:
				// the only bind marker is the partition key of ks.tbl
				resp.writeHeader(0, opResult, stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte("id"))
				resp.writeInt(int32(flagGlobalTableSpec))
				resp.writeInt(1)
				resp.writeInt(1)
				resp.writeShort(0)
				resp.writeString("ks")
				resp.writeString("tbl")
				resp.writeString("k")
				resp.writeShort(uint16(TypeInt))
				resp.writeInt(int32(flagNoMetaData))
				resp.writeInt(0)
			case opExecute:
				if atomic.AddInt32(&failures, -1) >= 0 {
					resp.writeHeader(flagCustomPayload, opError, stream)
					resp.writeBytesMap(payload)
					resp.writeInt(int32(ErrCodeOverloaded))
					resp.writeString("overloaded")
					return nil
				}
				resp.writeHeader(flagCustomPayload, opResult, stream)
				resp.writeBytesMap(payload)
				resp.writeInt(resultKindVoid)
			case opBatch:
				resp.writeHeader(flagCustomPayload, opResult, stream)
				resp.writeBytesMap(payload)
				resp.writeInt(resultKindVoid)
			default:
				resp.writeHeader(0, opResult, stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	recorder := &payloadRecorder{}
	cluster := testCluster(protoVersion4, srv.Address)
	cluster.ResponsePayloadListener = recorder
	session, err := cluster.CreateSession()
	require.NoError(t, err)
	defer session.Close()

	const stmt = "INSERT INTO ks.tbl (k) VALUES (?)"
	host := session.GetHosts()[0]
	fromTable := ResponsePayloadEvent{Host: host, Keyspace: "ks", Table: "tbl", Payload: payload}

	require.NoError(t, session.Query("no payload").Exec())
	require.Empty(t, recorder.take())

	require.NoError(t, session.Query(stmt, 1).Exec())
	require.Equal(t, []ResponsePayloadEvent{fromTable}, recorder.take())

	atomic.StoreInt32(&failures, 1)
	require.Error(t, session.Query(stmt, 1).Exec())
	require.Equal(t, []ResponsePayloadEvent{fromTable}, recorder.take())

	require.NoError(t, session.Batch(LoggedBatch).Query("no bind markers").Exec())
	require.Equal(t, []ResponsePayloadEvent{{Host: host, Payload: payload}}, recorder.take())
}

func TestFrameHeaderObserverTimes(t *testing.T) {
	const delay = 60 * time.Millisecond
	for _, proto := range []byte{protoVersion4, protoVersion5} {
		t.Run(fmt.Sprintf("v%d", proto), func(t *testing.T) {
			srv := newTestServerOpts{
				addr:     "127.0.0.1:0",
				protocol: proto,
				customRequestHandler: func(_ *TestServer, req, resp *framer) error {
					switch req.header.op {
					case opStartup:
						resp.writeHeader(0, opReady, req.header.stream)
					case opOptions:
						resp.writeHeader(0, opSupported, req.header.stream)
						resp.writeShort(0)
					default:
						time.Sleep(delay)
						resp.writeHeader(0, opResult, req.header.stream)
						resp.writeInt(resultKindVoid)
					}
					return nil
				},
			}.newServer(t, context.Background())
			defer srv.Stop()

			observer := &recordingFrameHeaderObserver{t: t}
			cluster := testCluster(protoVersion(proto), srv.Address)
			cluster.NumConns = 1
			cluster.FrameHeaderObserver = observer
			db, err := cluster.CreateSession()
			require.NoError(t, err)
			defer db.Close()
			require.NoError(t, db.Query("void").Exec())

			frames := observer.getFrames()
			result := frames[len(frames)-1]
			require.Equal(t, opResult, result.Opcode)
			// The driver may only have started to read after the server got the request.
			require.Greater(t, result.End.Sub(result.Start), delay/2)
		})
	}
}

func TestBindNamedValues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var executed []byte
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opPrepare:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte("id"))
				resp.writeInt(int32(flagGlobalTableSpec))
				resp.writeInt(3) // columns
				resp.writeInt(0) // partition key columns
				resp.writeString("ks")
				resp.writeString("tbl")
				resp.writeString("id")
				resp.writeShort(uint16(TypeInt))
				resp.writeString("name")
				resp.writeShort(uint16(TypeVarchar))
				resp.writeString("id")
				resp.writeShort(uint16(TypeInt))
				resp.writeInt(int32(flagNoMetaData))
				resp.writeInt(0)
			case opExecute, opBatch:
				mu.Lock()
				executed = append([]byte(nil), req.buf...)
				mu.Unlock()
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, ctx)
	defer srv.Stop()

	db, err := newTestSession(protoVersion4, srv.Address)
	require.NoError(t, err)
	defer db.Close()

	const (
		id, name = "\x00\x02id", "\x00\x04name"
		one, x   = "\x00\x00\x00\x04\x00\x00\x00\x01", "\x00\x00\x00\x01x"

		byName     = "\x00\x03" + id + one + name + x + id + one
		positional = "\x00\x03" + one + x + one
	)
	tests := []struct {
		name    string
		values  []interface{}
		want    string
		wantErr string
	}{
		{"in order", []interface{}{NamedValue("id", 1), NamedValue("name", "x"), NamedValue("id", 1)}, byName, ""},
		{"out of order", []interface{}{NamedValue("name", "x"), NamedValue("id", 1), NamedValue("id", 1)}, byName, ""},
		{"one value for two markers", []interface{}{NamedValue("name", "x"), NamedValue("id", 1)}, byName, ""},
		{"named after positional", []interface{}{1, NamedValue("name", "x"), 1}, positional, ""},
		{"named before positional", []interface{}{NamedValue("id", 1), "x", 1}, positional, ""},
		{"named at another marker", []interface{}{1, NamedValue("id", 1), 1}, "", `gocql: value named "id" is at position 1`},
		{"missing name", []interface{}{NamedValue("id", 1)}, "", `gocql: no value for the bind marker named "name"`},
		{"unknown name", []interface{}{NamedValue("name", "x"), NamedValue("id", 1), NamedValue("other", 1)}, "", `gocql: the statement has no bind marker named "other"`},
	}
	const stmt = "UPDATE tbl SET id = :id, name = :name WHERE id = :id"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := db.Query(stmt, tt.values...).Exec()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			mu.Lock()
			defer mu.Unlock()
			require.Contains(t, string(executed), tt.want)
		})
	}

	err = db.Batch(LoggedBatch).Query(stmt, NamedValue("name", "x"), NamedValue("id", 1), NamedValue("id", 1)).Exec()
	require.ErrorContains(t, err, "named query values are not supported in batches")
}

func TestCreateRoutingKeyNamedValues(t *testing.T) {
	columns := []ColumnInfo{
		{Name: "v", TypeInfo: varcharLikeTypeInfo{typ: TypeVarchar}},
		{Name: "a", TypeInfo: intTypeInfo{}},
		{Name: "b", TypeInfo: intTypeInfo{}},
	}
	named := []interface{}{NamedValue("b", 2), NamedValue("a", 1), NamedValue("v", "x")}

	for _, pk := range [][]int{{1}, {1, 2}} {
		meta := &StatementMetadata{BindColumns: columns, PKBindColumnIndexes: pk}
		want, err := createRoutingKey(meta, []interface{}{"x", 1, 2})
		require.NoError(t, err)
		got, err := createRoutingKey(meta, named)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestSchemaAgreementWaitIsBounded(t *testing.T) {
	const limit = 10 * time.Second
	tests := []struct {
		name          string
		maxWait       time.Duration
		closeOnSchema bool
	}{
		{"server doesn't answer", 50 * time.Millisecond, false},
		{"connection is closed", time.Minute, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			srv := newTestServerOpts{
				addr:     "127.0.0.1:0",
				protocol: protoVersion4,
				customRequestHandler: func(_ *TestServer, req, resp *framer) error {
					switch {
					case req.header.op == opStartup:
						resp.writeHeader(0, opReady, req.header.stream)
					case req.header.op == opOptions:
						resp.writeHeader(0, opSupported, req.header.stream)
						resp.writeShort(0)
					case strings.Contains(string(req.buf), "CREATE"):
						resp.writeHeader(0, opResult, req.header.stream)
						resp.writeInt(resultKindSchemaChanged)
						resp.writeString("CREATED")
						resp.writeString("KEYSPACE")
						resp.writeString("ks")
					default:
						<-release
						resp.writeHeader(0, opResult, req.header.stream)
						resp.writeInt(resultKindVoid)
					}
					return nil
				},
			}.newServer(t, context.Background())
			defer srv.Stop()
			defer close(release)

			cluster := testCluster(protoVersion4, srv.Address)
			cluster.NumConns = 1
			cluster.Timeout = 2 * limit
			cluster.MaxWaitSchemaAgreement = tt.maxWait
			db, err := cluster.CreateSession()
			require.NoError(t, err)
			defer db.Close()

			if tt.closeOnSchema {
				time.AfterFunc(50*time.Millisecond, func() {
					pool, _ := db.pool.getPool(db.ring.allHosts()[0])
					pool.Pick(nil, nil).Close()
				})
			}
			done := make(chan error, 1)
			go func() { done <- db.Query("CREATE KEYSPACE ks").Exec() }()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(limit):
				t.Fatal("still waiting for schema agreement")
			}
		})
	}
}

func TestSpeculativeExecutionInvalidDelay(t *testing.T) {
	srv := NewTestServer(t, defaultProto, context.Background())
	defer srv.Stop()
	db, err := newTestSession(defaultProto, srv.Address)
	require.NoError(t, err)
	defer db.Close()

	for _, delay := range []time.Duration{0, -time.Second} {
		sp := &SimpleSpeculativeExecution{NumAttempts: 1, TimeoutDelay: delay}
		require.NotPanics(t, func() {
			err := db.Query("void").SetSpeculativeExecutionPolicy(sp).Idempotent(true).Exec()
			require.ErrorContains(t, err, "must be positive")
		})
		require.NoError(t, db.Query("void").SetSpeculativeExecutionPolicy(sp).Exec(), "not idempotent")
	}
}

// A tuple takes one bind marker and one value, although it is scanned into a
// value for each of its elements.
func TestBindTuple(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opPrepare:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte("id"))
				resp.writeInt(int32(flagGlobalTableSpec))
				resp.writeInt(2) // columns
				resp.writeInt(0) // partition key columns
				resp.writeString("ks")
				resp.writeString("tbl")
				resp.writeString("id")
				resp.writeShort(uint16(TypeInt))
				resp.writeString("coord")
				resp.writeShort(uint16(TypeTuple))
				resp.writeShort(2)
				resp.writeShort(uint16(TypeInt))
				resp.writeShort(uint16(TypeInt))
				resp.writeInt(int32(flagNoMetaData))
				resp.writeInt(0)
			case opExecute, opBatch:
				want := []byte("\x00\x02" + "\x00\x00\x00\x04\x00\x00\x00\x01" +
					"\x00\x00\x00\x10\x00\x00\x00\x04\x00\x00\x00\x0c\x00\x00\x00\x04\xff\xff\xff\xde")
				if !bytes.Contains(req.buf, want) {
					resp.writeHeader(0, opError, req.header.stream)
					resp.writeInt(ErrCodeInvalid)
					resp.writeString(fmt.Sprintf("unexpected values: % x", req.buf))
					return nil
				}
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, ctx)
	defer srv.Stop()

	db, err := newTestSession(protoVersion4, srv.Address)
	require.NoError(t, err)
	defer db.Close()

	const stmt = "INSERT INTO tbl (id, coord) VALUES (?, ?)"
	for _, coord := range []interface{}{[]interface{}{12, -34}, [2]int{12, -34}, struct{ X, Y int }{12, -34}} {
		t.Run(fmt.Sprintf("%T", coord), func(t *testing.T) {
			require.NoError(t, db.Query(stmt, 1, coord).Exec())
			require.NoError(t, db.Batch(LoggedBatch).Query(stmt, 1, coord).Exec())
		})
	}

	require.EqualError(t, db.Query(stmt, 1, 12, -34).Exec(), "gocql: expected 2 values send got 3")
	require.EqualError(t, db.Batch(LoggedBatch).Query(stmt, 1).Exec(), "gocql: batch statement 0 expected 2 values send got 1")
}

func TestAuthChallengeWithoutChallenger(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opStartup:
				resp.writeHeader(0, opAuthenticate, req.header.stream)
				resp.writeString("com.example.TwoStepAuthenticator")
			case opAuthResponse:
				resp.writeHeader(0, opAuthChallenge, req.header.stream)
				resp.writeBytes([]byte("one-time password"))
			}
			return nil
		},
	}.newServer(t, ctx)
	defer srv.Stop()

	cluster := testCluster(protoVersion4, srv.Address)
	cluster.Authenticator = PasswordAuthenticator{Username: "user", Password: "pass"}
	cfg, err := connConfig(cluster)
	require.NoError(t, err)
	host, err := NewHostInfoFromAddrPort(net.IPv4(127, 0, 0, 1), srv.listen.Addr().(*net.TCPAddr).Port)
	require.NoError(t, err)

	session := &Session{cfg: *cluster, types: GlobalTypes, logger: nopLogger{}}
	_, err = session.dial(ctx, host, cfg, connErrorHandlerFn(func(*Conn, error, bool) {}), nil)
	require.ErrorContains(t, err, "doesn't answer")
}

func TestConnHeartbeatUnexpectedFrame(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started atomic.Bool
	unexpected := make(chan struct{}, 10)
	srv := newTestServerOpts{
		addr:     "127.0.0.1:0",
		protocol: protoVersion4,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch {
			case req.header.op == opStartup:
				resp.writeHeader(0, opReady, req.header.stream)
				started.Store(true)
			case req.header.op == opOptions && !started.Load():
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case req.header.op == opOptions:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
				unexpected <- struct{}{}
			default:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			}
			return nil
		},
	}.newServer(t, ctx)
	defer srv.Stop()

	cluster := testCluster(protoVersion4, srv.Address)
	cluster.NumConns = 1
	db, err := cluster.CreateSession()
	require.NoError(t, err)
	defer db.Close()

	// the second heartbeat is sent after the first reply was handled
	<-unexpected
	<-unexpected
	require.NoError(t, db.Query("void").Exec())
}

func TestV5Options(t *testing.T) {
	tests := []struct {
		name     string
		proto    byte
		keyspace string
		now      int64
		wantErr  string
	}{
		{"keyspace, v4", protoVersion4, "other_ks", 0, "requires protocol version 5"},
		{"keyspace, v5", protoVersion5, "other_ks", 0, ""},
		{"now in seconds, v4", protoVersion4, "", 1, "requires protocol version 5"},
		{"now in seconds, v5", protoVersion5, "", 1, ""},
		{"now in seconds out of range", protoVersion5, "", math.MaxInt32 + 1, "doesn't fit into 32 bits"},
		{"negative now in seconds out of range", protoVersion5, "", math.MinInt32 - 1, "doesn't fit into 32 bits"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if int64(int(tt.now)) != tt.now {
				t.Skip("int has 32 bits")
			}
			srv := newTestServerOpts{
				addr:     "127.0.0.1:0",
				protocol: tt.proto,
				customRequestHandler: func(_ *TestServer, req, resp *framer) error {
					switch req.header.op {
					case opStartup:
						resp.writeHeader(0, opReady, req.header.stream)
					case opOptions:
						resp.writeHeader(0, opSupported, req.header.stream)
						resp.writeShort(0)
					default:
						resp.writeHeader(0, opResult, req.header.stream)
						resp.writeInt(resultKindVoid)
					}
					return nil
				},
			}.newServer(t, context.Background())
			defer srv.Stop()
			db, err := newTestSession(protoVersion(tt.proto), srv.Address)
			require.NoError(t, err)
			defer db.Close()

			query := db.Query("void")
			batch := db.Batch(LoggedBatch).Query("void")
			if tt.keyspace != "" {
				query.SetKeyspace(tt.keyspace)
				batch.SetKeyspace(tt.keyspace)
			}
			if tt.now != 0 {
				query.WithNowInSeconds(int(tt.now))
				batch.WithNowInSeconds(int(tt.now))
			}
			for _, err := range []error{query.Exec(), batch.Exec()} {
				if tt.wantErr == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tt.wantErr)
				}
			}
		})
	}
}

func TestConnRecvSegment(t *testing.T) {
	// response returns a RESULT frame for stream 1 whose header states length.
	response := func(body []byte, length int) []byte {
		f := newFramer(nil, protoVersion5, GlobalTypes)
		f.writeHeader(0, opResult, 1)
		f.buf[0] |= protoDirectionMask
		f.buf = append(f.buf, body...)
		f.setLength(length)
		return f.buf
	}
	type segment struct {
		payload       []byte
		selfContained bool
	}
	large := bytes.Repeat([]byte("0123456789abcdef"), 20000)
	largeFrame := response(large, len(large))
	small := response([]byte("body"), 4)

	tests := []struct {
		name     string
		segments []segment
		wantBody []byte
		wantErr  string
	}{
		{"split body", []segment{
			{largeFrame[:maxSegmentPayloadSize], false},
			{largeFrame[maxSegmentPayloadSize : 2*maxSegmentPayloadSize], false},
			{largeFrame[2*maxSegmentPayloadSize:], false},
		}, large, ""},
		{"split header", []segment{{small[:1], false}, {small[1:6], false}, {small[6:], false}}, []byte("body"), ""},
		{"negative length", []segment{{response([]byte("body"), -100), false}}, nil, "less than 0: -100"},
		{"empty segment", []segment{{small[:11], false}, {nil, false}}, nil, "empty segment"},
		{"self-contained segment in a split frame", []segment{{small[:11], false}, {small[11:], true}}, nil, "self-contained"},
		{"more data than the length", []segment{{small[:11], false}, {[]byte("dy, and more"), false}}, nil, "10 bytes are left"},
		{"length beyond the self-contained segment", []segment{{response([]byte("body"), maxFrameSize), true}}, nil, "4 bytes left"},
		{"negative length in a self-contained segment", []segment{{response([]byte("body"), -4), true}}, nil, "frame of length -4"},
	}
	for _, compressor := range []Compressor{nil, lz4.LZ4Compressor{}} {
		for _, tt := range tests {
			name := tt.name + ", uncompressed"
			if compressor != nil {
				name = tt.name + ", " + compressor.Name()
			}
			t.Run(name, func(t *testing.T) {
				server, client, err := tcpConnPair()
				require.NoError(t, err)
				defer server.Close()
				defer client.Close()

				call := &callReq{timeout: make(chan struct{}), streamID: 1, resp: make(chan callResp, 1)}
				c := &Conn{
					r:          &connReader{conn: client, r: bufio.NewReader(client)},
					calls:      map[int]*callReq{1: call},
					version:    protoVersion5,
					streams:    streams.New(protoVersion5),
					compressor: compressor,
					session:    &Session{types: GlobalTypes},
					logger:     nopLogger{},
				}

				c.initFramerPools()

				segments := newFramer(compressor, protoVersion5, nil)
				var stream []byte
				for _, seg := range tt.segments {
					stream, err = segments.appendSegment(stream, seg.payload, seg.selfContained)
					require.NoError(t, err)
				}
				go func() { _, _ = server.Write(stream) }()

				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				recvErr := make(chan error, 1)
				go func() {
					defer func() {
						if r := recover(); r != nil {
							recvErr <- fmt.Errorf("panic: %v", r)
						}
					}()
					recvErr <- c.recvSegment(context.Background())
				}()
				select {
				case err = <-recvErr:
				case <-time.After(2 * time.Second):
					t.Fatal("still waits for a segment")
				}
				runtime.ReadMemStats(&after)
				require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(16<<20), "allocates more than the server sent")

				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					return
				}
				require.NoError(t, err)
				resp := <-call.resp
				require.NoError(t, resp.err)
				require.Equal(t, tt.wantBody, resp.framer.buf)
			})
		}
	}
}

func TestRecvSegmentFrameSpanningSegments(t *testing.T) {
	// A RESULT frame whose body is larger than one segment payload.
	response, err := newByteMetricsResponse(protoVersion5, nil, 1, 2*maxSegmentPayloadSize)
	require.NoError(t, err)
	frame := response.buf
	first, rest := frame[:maxSegmentPayloadSize], frame[maxSegmentPayloadSize:]

	segment := func(payload []byte, selfContained bool) []byte {
		return encodeTestSegment(t, payload, selfContained, nil)
	}
	split := func(payload []byte) [][]byte {
		var segments [][]byte
		for len(payload) > maxSegmentPayloadSize {
			segments = append(segments, segment(payload[:maxSegmentPayloadSize], false))
			payload = payload[maxSegmentPayloadSize:]
		}
		return append(segments, segment(payload, false))
	}

	corrupt := func(segment []byte) []byte {
		segment = append([]byte(nil), segment...)
		segment[len(segment)/2] ^= 0xff
		return segment
	}

	tests := []struct {
		name     string
		segments [][]byte
		// closeAfter closes the server's end once the segments are written.
		closeAfter bool
		wantErr    string
		// wantCallErr is whether the waiting request gets an error instead of
		// the frame.
		wantCallErr bool
	}{
		{
			name:     "reassembled",
			segments: append([][]byte{segment(first, false)}, split(rest)...),
		},
		{
			name:        "self-contained segment in the middle",
			segments:    [][]byte{segment(first, false), segment(rest[:10], true)},
			wantErr:     "received self-contained segment, but expected not",
			wantCallErr: true,
		},
		{
			name:        "connection closed in the middle",
			segments:    [][]byte{segment(first, false)},
			closeAfter:  true,
			wantErr:     "failed to read non self-contained frame",
			wantCallErr: true,
		},
		{
			name:        "corrupt segment in the middle",
			segments:    [][]byte{segment(first, false), corrupt(segment(rest[:maxSegmentPayloadSize], false))},
			wantErr:     "payload crc32 mismatch",
			wantCallErr: true,
		},
		{
			name:     "bytes left after the frame",
			segments: append([][]byte{segment(first, false)}, split(append(append([]byte(nil), rest...), 1, 2, 3))...),
			wantErr:  "3 bytes are left in the last segment",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, server := newByteMetricsConn(t, protoVersion5, nil)
			call := &callReq{streamID: 1, resp: make(chan callResp, 1), timeout: make(chan struct{})}
			c.calls[1] = call
			// The writer can outlive the subtest, so it gets its own copies.
			go func(segments [][]byte, closeAfter bool) {
				for _, s := range segments {
					if _, err := server.Write(s); err != nil {
						return
					}
				}
				if closeAfter {
					server.Close()
				}
			}(tt.segments, tt.closeAfter)

			err := c.recv(c.ctx, true)
			if tt.wantErr != "" {
				// The connection is at an unknown offset, so recv fails it.
				require.ErrorContains(t, err, tt.wantErr)
				resp := <-call.resp
				if tt.wantCallErr {
					require.Error(t, resp.err, "the request must not get a partly read frame")
				} else {
					require.NoError(t, resp.err)
				}
				return
			}
			require.NoError(t, err)
			resp := <-call.resp
			require.NoError(t, resp.err)
			require.Equal(t, frame[frameHeadSize:], resp.framer.buf)
		})
	}
}

// TestStartupReaderStopsBeforeServe checks that the goroutine that reads the
// handshake's responses has stopped before the connection's receive loop
// starts, since both use the connection's receive buffers. With protocol v5
// and authentication the handshake ends in segments, read by that goroutine.
// Run it with -race: an overlap shows up as a data race.
func TestStartupReaderStopsBeforeServe(t *testing.T) {
	srv := newTestServerOpts{
		addr: "127.0.0.1:0", protocol: protoVersion5,
		customRequestHandler: func(_ *TestServer, req, resp *framer) error {
			switch req.header.op {
			case opOptions:
				resp.writeHeader(0, opSupported, req.header.stream)
				resp.writeShort(0)
			case opStartup:
				resp.writeHeader(0, opAuthenticate, req.header.stream)
				resp.writeString("org.apache.cassandra.auth.PasswordAuthenticator")
			case opAuthResponse:
				resp.writeHeader(0, opAuthSuccess, req.header.stream)
				resp.writeBytes(nil)
			case opPrepare:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindPrepared)
				resp.writeShortBytes([]byte{1})
				resp.writeShortBytes([]byte{1}) // result metadata id (v5)
				resp.writeInt(0)                // prepared metadata flags
				resp.writeInt(0)                // bound columns
				resp.writeInt(0)                // partition key columns
				resp.writeInt(0)                // result metadata flags
				resp.writeInt(0)                // result columns
			case opExecute:
				resp.writeHeader(0, opResult, req.header.stream)
				resp.writeInt(resultKindVoid)
			default:
				return fmt.Errorf("unexpected opcode %v", req.header.op)
			}
			return nil
		},
	}.newServer(t, context.Background())
	defer srv.Stop()

	cluster := testCluster(protoVersion5, srv.Address)
	cluster.NumConns = 1
	cluster.Authenticator = PasswordAuthenticator{Username: "user", Password: "password"}
	db, err := cluster.CreateSession()
	require.NoError(t, err)
	defer db.Close()
	for i := 0; i < 10; i++ {
		require.NoError(t, db.Query("select value from table").Exec())
	}
}

// TestRecvEventFrameBodyReadError checks that an event frame whose body cannot
// be read fails the connection, which no longer knows where the next frame
// starts.
func TestRecvEventFrameBodyReadError(t *testing.T) {
	c, server := newByteMetricsConn(t, protoVersion4, nil)
	event, err := newByteMetricsResponse(protoVersion4, nil, -1, 64)
	require.NoError(t, err)
	go func() {
		_, _ = server.Write(event.buf[:len(event.buf)-10])
		server.Close()
	}()

	require.ErrorContains(t, c.recv(c.ctx, true), "unable to read frame body")
}
