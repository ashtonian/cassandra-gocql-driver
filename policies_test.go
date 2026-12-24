//go:build all || unit
// +build all unit

// Copyright (c) 2015 The gocql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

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
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2/internal/lru"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests of the round-robin host selection policy implementation
func TestRoundRobbin(t *testing.T) {
	policy := RoundRobinHostPolicy()

	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(0, 0, 0, 1)},
		{hostId: "1", connectAddress: net.IPv4(0, 0, 0, 2)},
	}

	for _, host := range hosts {
		policy.AddHost(host)
	}

	got := make(map[string]bool)
	it := policy.Pick(nil)
	for h := it(); h != nil; h = it() {
		id := h.Info().hostId
		if got[id] {
			t.Fatalf("got duplicate host: %v", id)
		}
		got[id] = true
	}
	if len(got) != len(hosts) {
		t.Fatalf("expected %d hosts got %d", len(hosts), len(got))
	}
}

// Tests of the token-aware host selection policy implementation with a
// round-robin host selection policy fallback.
func TestHostPolicy_TokenAware_SimpleStrategy(t *testing.T) {
	const keyspace = "myKeyspace"
	policy := TokenAwareHostPolicy(RoundRobinHostPolicy(), DoNotShuffleReplicas())
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }
	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "SimpleStrategy",
		StrategyOptions: map[string]interface{}{
			"class":              "SimpleStrategy",
			"replication_factor": 2,
		},
	}
	strategy := getStrategy(keyspaceMeta, nopLoggerSingleton)
	keyspaceMeta.placementStrategy = strategy
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				keyspace: keyspaceMeta,
			},
		}
	}
	query := &Query{}
	query.getKeyspace = func() string { return keyspace }

	iter := policy.Pick(nil)
	if iter == nil {
		t.Fatal("host iterator was nil")
	}
	actual := iter()
	if actual != nil {
		t.Fatalf("expected nil from iterator, but was %v", actual)
	}

	// set the hosts
	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"00"}},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"25"}},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"50"}},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"75"}},
	}
	for _, host := range &hosts {
		policy.AddHost(host)
	}

	policy.SetPartitioner("OrderedPartitioner")

	// The SimpleStrategy above should generate the following replicas.
	// It's handy to have as reference here.
	assertDeepEqual(t, "replicas", map[string]tokenRingReplicas{
		strategy.strategyKey(): {
			{orderedToken("00"), []*HostInfo{hosts[0], hosts[1]}},
			{orderedToken("25"), []*HostInfo{hosts[1], hosts[2]}},
			{orderedToken("50"), []*HostInfo{hosts[2], hosts[3]}},
			{orderedToken("75"), []*HostInfo{hosts[3], hosts[0]}},
		},
	}, policyInternal.getMetadataReadOnly().replicas)

	// now the token ring is configured
	query.RoutingKey([]byte("20"))
	iter = policy.Pick(newInternalQuery(query, nil))
	// first token-aware hosts
	expectHosts(t, "hosts[0]", iter, "1")
	expectHosts(t, "hosts[1]", iter, "2")
	// then rest of the hosts
	expectHosts(t, "rest", iter, "0", "3")
	expectNoMoreHosts(t, iter)
}

func TestHostPolicy_RoundRobin_NilHostInfo(t *testing.T) {
	policy := RoundRobinHostPolicy()

	host := &HostInfo{hostId: "host-1"}
	policy.AddHost(host)

	iter := policy.Pick(nil)
	next := iter()
	if next == nil {
		t.Fatal("got nil host")
	} else if v := next.Info(); v == nil {
		t.Fatal("got nil HostInfo")
	} else if v.HostID() != host.HostID() {
		t.Fatalf("expected host %v got %v", host, v)
	}

	next = iter()
	if next != nil {
		t.Errorf("expected to get nil host got %+v", next)
		if next.Info() == nil {
			t.Fatalf("HostInfo is nil")
		}
	}
}

func TestHostPolicy_TokenAware_NilHostInfo(t *testing.T) {
	policy := TokenAwareHostPolicy(RoundRobinHostPolicy())
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return "myKeyspace" }

	hosts := [...]*HostInfo{
		{connectAddress: net.IPv4(10, 0, 0, 0), tokens: []string{"00"}},
		{connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"25"}},
		{connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"50"}},
		{connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"75"}},
	}
	for _, host := range hosts {
		policy.AddHost(host)
	}
	policy.SetPartitioner("OrderedPartitioner")

	query := &Query{}
	query.getKeyspace = func() string { return "myKeyspace" }
	query.RoutingKey([]byte("20"))

	iter := policy.Pick(newInternalQuery(query, nil))
	next := iter()
	if next == nil {
		t.Fatal("got nil host")
	} else if v := next.Info(); v == nil {
		t.Fatal("got nil HostInfo")
	} else if !v.ConnectAddress().Equal(hosts[1].ConnectAddress()) {
		t.Fatalf("expected peer 1 got %v", v.ConnectAddress())
	}

	// Empty the hosts to trigger the panic when using the fallback.
	for _, host := range hosts {
		policy.RemoveHost(host)
	}

	next = iter()
	if next != nil {
		t.Errorf("expected to get nil host got %+v", next)
		if next.Info() == nil {
			t.Fatalf("HostInfo is nil")
		}
	}
}

func TestCOWList_Add(t *testing.T) {
	var cow cowHostList

	toAdd := [...]net.IP{net.IPv4(10, 0, 0, 1), net.IPv4(10, 0, 0, 2), net.IPv4(10, 0, 0, 3)}

	for _, addr := range toAdd {
		if !cow.add(&HostInfo{connectAddress: addr}) {
			t.Fatal("did not add peer which was not in the set")
		}
	}

	hosts := cow.get()
	if len(hosts) != len(toAdd) {
		t.Fatalf("expected to have %d hosts got %d", len(toAdd), len(hosts))
	}

	set := make(map[string]bool)
	for _, host := range hosts {
		set[string(host.ConnectAddress())] = true
	}

	for _, addr := range toAdd {
		if !set[string(addr)] {
			t.Errorf("addr was not in the host list: %q", addr)
		}
	}
}

// TestSimpleRetryPolicy makes sure that we only allow 1 + numRetries attempts
func TestSimpleRetryPolicy(t *testing.T) {
	q := newInternalQuery(&Query{}, nil)

	// this should allow a total of 3 tries.
	rt := &SimpleRetryPolicy{NumRetries: 2}

	cases := []struct {
		attempts int
		allow    bool
	}{
		{0, true},
		{1, true},
		{2, true},
		{3, false},
		{4, false},
		{5, false},
	}

	for _, c := range cases {
		q.metrics = &queryMetrics{attemptsCompleted: c.attempts}
		q.hostMetricsManager = preFilledHostMetricsMetricsManager(map[string]*hostMetrics{"127.0.0.1": {Attempts: c.attempts}})
		if c.allow && !rt.Attempt(q) {
			t.Fatalf("should allow retry after %d attempts", c.attempts)
		}
		if !c.allow && rt.Attempt(q) {
			t.Fatalf("should not allow retry after %d attempts", c.attempts)
		}
	}
}

func TestExponentialBackoffPolicy(t *testing.T) {
	// test with defaults
	sut := &ExponentialBackoffRetryPolicy{NumRetries: 2}

	cases := []struct {
		attempts int
		delay    time.Duration
	}{

		{1, 100 * time.Millisecond},
		{2, (2) * 100 * time.Millisecond},
		{3, (2 * 2) * 100 * time.Millisecond},
		{4, (2 * 2 * 2) * 100 * time.Millisecond},
	}
	for _, c := range cases {
		// test 100 times for each case
		for i := 0; i < 100; i++ {
			d := sut.napTime(c.attempts)
			if d < c.delay-(100*time.Millisecond)/2 {
				t.Fatalf("Delay %d less than jitter min of %d", d, c.delay-100*time.Millisecond/2)
			}
			if d > c.delay+(100*time.Millisecond)/2 {
				t.Fatalf("Delay %d greater than jitter max of %d", d, c.delay+100*time.Millisecond/2)
			}
		}
	}
}

func TestDowngradingConsistencyRetryPolicy(t *testing.T) {

	q := newInternalQuery(&Query{initialConsistency: LocalQuorum}, nil)

	rewt0 := &RequestErrWriteTimeout{
		Received:  0,
		WriteType: "SIMPLE",
	}

	rewt1 := &RequestErrWriteTimeout{
		Received:  1,
		WriteType: "BATCH",
	}

	rewt2 := &RequestErrWriteTimeout{
		WriteType: "UNLOGGED_BATCH",
	}

	rert := &RequestErrReadTimeout{}

	reu0 := &RequestErrUnavailable{
		Alive: 0,
	}

	reu1 := &RequestErrUnavailable{
		Alive: 1,
	}

	// this should allow a total of 3 tries.
	consistencyLevels := []Consistency{Three, Two, One}
	rt := &DowngradingConsistencyRetryPolicy{ConsistencyLevelsToTry: consistencyLevels}
	cases := []struct {
		attempts  int
		allow     bool
		err       error
		retryType RetryType
	}{
		{0, true, rewt0, Rethrow},
		{3, true, rewt1, Ignore},
		{1, true, rewt2, Retry},
		{2, true, rert, Retry},
		{4, false, reu0, Rethrow},
		{16, false, reu1, Retry},
	}

	for _, c := range cases {
		q.metrics = &queryMetrics{attemptsCompleted: c.attempts}
		q.hostMetricsManager = preFilledHostMetricsMetricsManager(map[string]*hostMetrics{"127.0.0.1": {Attempts: c.attempts}})
		if c.retryType != rt.GetRetryType(c.err) {
			t.Fatalf("retry type should be %v", c.retryType)
		}
		if c.allow && !rt.Attempt(q) {
			t.Fatalf("should allow retry after %d attempts", c.attempts)
		}
		if !c.allow && rt.Attempt(q) {
			t.Fatalf("should not allow retry after %d attempts", c.attempts)
		}
	}
}

// expectHosts makes sure that the next len(hostIDs) returned from iter is a permutation of hostIDs.
func expectHosts(t *testing.T, msg string, iter NextHost, hostIDs ...string) {
	t.Helper()

	expectedHostIDs := make(map[string]struct{}, len(hostIDs))
	for i := range hostIDs {
		expectedHostIDs[hostIDs[i]] = struct{}{}
	}

	expectedStr := func() string {
		keys := make([]string, 0, len(expectedHostIDs))
		for k := range expectedHostIDs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		return strings.Join(keys, ", ")
	}

	for len(expectedHostIDs) > 0 {
		host := iter()
		if host == nil || host.Info() == nil {
			t.Fatalf("%s: expected hostID one of {%s}, but got nil", msg, expectedStr())
		}
		hostID := host.Info().HostID()
		if _, ok := expectedHostIDs[hostID]; !ok {
			t.Fatalf("%s: expected host ID one of {%s}, but got %s", msg, expectedStr(), hostID)
		}
		delete(expectedHostIDs, hostID)
	}
}

func expectNoMoreHosts(t *testing.T, iter NextHost) {
	t.Helper()
	host := iter()
	if host == nil {
		// success
		return
	}
	info := host.Info()
	if info == nil {
		t.Fatalf("expected no more hosts, but got host with nil Info()")
		return
	}
	t.Fatalf("expected no more hosts, but got %s", info.HostID())
}

func TestHostPolicy_DCAwareRR(t *testing.T) {
	p := DCAwareRoundRobinPolicy("local")

	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.ParseIP("10.0.0.1"), dataCenter: "local"},
		{hostId: "1", connectAddress: net.ParseIP("10.0.0.2"), dataCenter: "local"},
		{hostId: "2", connectAddress: net.ParseIP("10.0.0.3"), dataCenter: "remote"},
		{hostId: "3", connectAddress: net.ParseIP("10.0.0.4"), dataCenter: "remote"},
	}

	for _, host := range hosts {
		p.AddHost(host)
	}

	got := make(map[string]bool, len(hosts))
	var dcs []string

	it := p.Pick(nil)
	for h := it(); h != nil; h = it() {
		id := h.Info().hostId
		dc := h.Info().dataCenter

		if got[id] {
			t.Fatalf("got duplicate host %s", id)
		}
		got[id] = true
		dcs = append(dcs, dc)
	}

	if len(got) != len(hosts) {
		t.Fatalf("expected %d hosts got %d", len(hosts), len(got))
	}

	var remote bool
	for _, dc := range dcs {
		if dc == "local" {
			if remote {
				t.Fatalf("got local dc after remote: %v", dcs)
			}
		} else {
			remote = true
		}
	}

}

// Tests of the token-aware host selection policy implementation with a
// DC aware round-robin host selection policy fallback
// with {"class": "NetworkTopologyStrategy", "a": 1, "b": 1, "c": 1} replication.
func TestHostPolicy_TokenAware(t *testing.T) {
	const keyspace = "myKeyspace"
	policy := TokenAwareHostPolicy(DCAwareRoundRobinPolicy("local"))
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }

	query := &Query{}
	query.getKeyspace = func() string { return keyspace }

	iter := policy.Pick(nil)
	if iter == nil {
		t.Fatal("host iterator was nil")
	}
	actual := iter()
	if actual != nil {
		t.Fatalf("expected nil from iterator, but was %v", actual)
	}

	// set the hosts
	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"05"}, dataCenter: "remote1"},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"10"}, dataCenter: "local"},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"15"}, dataCenter: "remote2"},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"20"}, dataCenter: "remote1"},
		{hostId: "4", connectAddress: net.IPv4(10, 0, 0, 5), tokens: []string{"25"}, dataCenter: "local"},
		{hostId: "5", connectAddress: net.IPv4(10, 0, 0, 6), tokens: []string{"30"}, dataCenter: "remote2"},
		{hostId: "6", connectAddress: net.IPv4(10, 0, 0, 7), tokens: []string{"35"}, dataCenter: "remote1"},
		{hostId: "7", connectAddress: net.IPv4(10, 0, 0, 8), tokens: []string{"40"}, dataCenter: "local"},
		{hostId: "8", connectAddress: net.IPv4(10, 0, 0, 9), tokens: []string{"45"}, dataCenter: "remote2"},
		{hostId: "9", connectAddress: net.IPv4(10, 0, 0, 10), tokens: []string{"50"}, dataCenter: "remote1"},
		{hostId: "10", connectAddress: net.IPv4(10, 0, 0, 11), tokens: []string{"55"}, dataCenter: "local"},
		{hostId: "11", connectAddress: net.IPv4(10, 0, 0, 12), tokens: []string{"60"}, dataCenter: "remote2"},
	}
	for _, host := range hosts {
		policy.AddHost(host)
	}

	// the token ring is not setup without the partitioner, but the fallback
	// should work
	if actual := policy.Pick(nil)(); actual == nil {
		t.Fatal("expected to get host from fallback got nil")
	}

	query.RoutingKey([]byte("30"))
	if actual := policy.Pick(newInternalQuery(query, nil))(); actual == nil {
		t.Fatal("expected to get host from fallback got nil")
	}

	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "NetworkTopologyStrategy",
		StrategyOptions: map[string]interface{}{
			"class":   "NetworkTopologyStrategy",
			"local":   1,
			"remote1": 1,
			"remote2": 1,
		},
	}
	strategy := getStrategy(keyspaceMeta, nopLoggerSingleton)
	keyspaceMeta.placementStrategy = strategy
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				keyspace: keyspaceMeta,
			},
		}
	}

	policy.SetPartitioner("OrderedPartitioner")

	// The NetworkTopologyStrategy above should generate the following replicas.
	// It's handy to have as reference here.
	assertDeepEqual(t, "replicas", map[string]tokenRingReplicas{
		strategy.strategyKey(): {
			{orderedToken("05"), []*HostInfo{hosts[0], hosts[1], hosts[2]}},
			{orderedToken("10"), []*HostInfo{hosts[1], hosts[2], hosts[3]}},
			{orderedToken("15"), []*HostInfo{hosts[2], hosts[3], hosts[4]}},
			{orderedToken("20"), []*HostInfo{hosts[3], hosts[4], hosts[5]}},
			{orderedToken("25"), []*HostInfo{hosts[4], hosts[5], hosts[6]}},
			{orderedToken("30"), []*HostInfo{hosts[5], hosts[6], hosts[7]}},
			{orderedToken("35"), []*HostInfo{hosts[6], hosts[7], hosts[8]}},
			{orderedToken("40"), []*HostInfo{hosts[7], hosts[8], hosts[9]}},
			{orderedToken("45"), []*HostInfo{hosts[8], hosts[9], hosts[10]}},
			{orderedToken("50"), []*HostInfo{hosts[9], hosts[10], hosts[11]}},
			{orderedToken("55"), []*HostInfo{hosts[10], hosts[11], hosts[0]}},
			{orderedToken("60"), []*HostInfo{hosts[11], hosts[0], hosts[1]}},
		},
	}, policyInternal.getMetadataReadOnly().replicas)

	// now the token ring is configured
	query.RoutingKey([]byte("23"))
	iter = policy.Pick(newInternalQuery(query, nil))
	// first should be host with matching token from the local DC
	expectHosts(t, "matching token from local DC", iter, "4")
	// next are in non-deterministic order
	expectHosts(t, "rest", iter, "0", "1", "2", "3", "5", "6", "7", "8", "9", "10", "11")
	expectNoMoreHosts(t, iter)
}

// Tests of the token-aware host selection policy implementation with a
// DC aware round-robin host selection policy fallback
// with {"class": "NetworkTopologyStrategy", "a": 2, "b": 2, "c": 2} replication.
func TestHostPolicy_TokenAware_NetworkStrategy(t *testing.T) {
	const keyspace = "myKeyspace"
	policy := TokenAwareHostPolicy(DCAwareRoundRobinPolicy("local"), NonLocalReplicasFallback())
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }

	query := &Query{}
	query.getKeyspace = func() string { return keyspace }

	iter := policy.Pick(nil)
	if iter == nil {
		t.Fatal("host iterator was nil")
	}
	actual := iter()
	if actual != nil {
		t.Fatalf("expected nil from iterator, but was %v", actual)
	}

	// set the hosts
	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"05"}, dataCenter: "remote1"},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"10"}, dataCenter: "local"},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"15"}, dataCenter: "remote2"},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"20"}, dataCenter: "remote1"}, // 1
		{hostId: "4", connectAddress: net.IPv4(10, 0, 0, 5), tokens: []string{"25"}, dataCenter: "local"},   // 2
		{hostId: "5", connectAddress: net.IPv4(10, 0, 0, 6), tokens: []string{"30"}, dataCenter: "remote2"}, // 3
		{hostId: "6", connectAddress: net.IPv4(10, 0, 0, 7), tokens: []string{"35"}, dataCenter: "remote1"}, // 4
		{hostId: "7", connectAddress: net.IPv4(10, 0, 0, 8), tokens: []string{"40"}, dataCenter: "local"},   // 5
		{hostId: "8", connectAddress: net.IPv4(10, 0, 0, 9), tokens: []string{"45"}, dataCenter: "remote2"}, // 6
		{hostId: "9", connectAddress: net.IPv4(10, 0, 0, 10), tokens: []string{"50"}, dataCenter: "remote1"},
		{hostId: "10", connectAddress: net.IPv4(10, 0, 0, 11), tokens: []string{"55"}, dataCenter: "local"},
		{hostId: "11", connectAddress: net.IPv4(10, 0, 0, 12), tokens: []string{"60"}, dataCenter: "remote2"},
	}
	for _, host := range hosts {
		policy.AddHost(host)
	}

	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "NetworkTopologyStrategy",
		StrategyOptions: map[string]interface{}{
			"class":   "NetworkTopologyStrategy",
			"local":   2,
			"remote1": 2,
			"remote2": 2,
		},
	}
	strategy := getStrategy(keyspaceMeta, nopLoggerSingleton)
	keyspaceMeta.placementStrategy = strategy
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				keyspace: keyspaceMeta,
			},
		}
	}

	policy.SetPartitioner("OrderedPartitioner")

	// The NetworkTopologyStrategy above should generate the following replicas.
	// It's handy to have as reference here.
	assertDeepEqual(t, "replicas", map[string]tokenRingReplicas{
		strategy.strategyKey(): {
			{orderedToken("05"), []*HostInfo{hosts[0], hosts[1], hosts[2], hosts[3], hosts[4], hosts[5]}},
			{orderedToken("10"), []*HostInfo{hosts[1], hosts[2], hosts[3], hosts[4], hosts[5], hosts[6]}},
			{orderedToken("15"), []*HostInfo{hosts[2], hosts[3], hosts[4], hosts[5], hosts[6], hosts[7]}},
			{orderedToken("20"), []*HostInfo{hosts[3], hosts[4], hosts[5], hosts[6], hosts[7], hosts[8]}},
			{orderedToken("25"), []*HostInfo{hosts[4], hosts[5], hosts[6], hosts[7], hosts[8], hosts[9]}},
			{orderedToken("30"), []*HostInfo{hosts[5], hosts[6], hosts[7], hosts[8], hosts[9], hosts[10]}},
			{orderedToken("35"), []*HostInfo{hosts[6], hosts[7], hosts[8], hosts[9], hosts[10], hosts[11]}},
			{orderedToken("40"), []*HostInfo{hosts[7], hosts[8], hosts[9], hosts[10], hosts[11], hosts[0]}},
			{orderedToken("45"), []*HostInfo{hosts[8], hosts[9], hosts[10], hosts[11], hosts[0], hosts[1]}},
			{orderedToken("50"), []*HostInfo{hosts[9], hosts[10], hosts[11], hosts[0], hosts[1], hosts[2]}},
			{orderedToken("55"), []*HostInfo{hosts[10], hosts[11], hosts[0], hosts[1], hosts[2], hosts[3]}},
			{orderedToken("60"), []*HostInfo{hosts[11], hosts[0], hosts[1], hosts[2], hosts[3], hosts[4]}},
		},
	}, policyInternal.getMetadataReadOnly().replicas)

	// now the token ring is configured
	query.RoutingKey([]byte("18"))
	iter = policy.Pick(newInternalQuery(query, nil))
	// first should be hosts with matching token from the local DC
	expectHosts(t, "matching token from local DC", iter, "4", "7")
	// rest should be hosts with matching token from remote DCs
	expectHosts(t, "matching token from remote DCs", iter, "3", "5", "6", "8")
	// followed by other hosts
	expectHosts(t, "rest", iter, "0", "1", "2", "9", "10", "11")
	expectNoMoreHosts(t, iter)
}

func TestHostPolicy_RackAwareRR(t *testing.T) {
	p := RackAwareRoundRobinPolicy("local", "b")

	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.ParseIP("10.0.0.1"), dataCenter: "local", rack: "a"},
		{hostId: "1", connectAddress: net.ParseIP("10.0.0.2"), dataCenter: "local", rack: "a"},
		{hostId: "2", connectAddress: net.ParseIP("10.0.0.3"), dataCenter: "local", rack: "b"},
		{hostId: "3", connectAddress: net.ParseIP("10.0.0.4"), dataCenter: "local", rack: "b"},
		{hostId: "4", connectAddress: net.ParseIP("10.0.0.5"), dataCenter: "remote", rack: "a"},
		{hostId: "5", connectAddress: net.ParseIP("10.0.0.6"), dataCenter: "remote", rack: "a"},
		{hostId: "6", connectAddress: net.ParseIP("10.0.0.7"), dataCenter: "remote", rack: "b"},
		{hostId: "7", connectAddress: net.ParseIP("10.0.0.8"), dataCenter: "remote", rack: "b"},
	}

	for _, host := range hosts {
		p.AddHost(host)
	}

	it := p.Pick(nil)

	// Must start with rack-local hosts
	expectHosts(t, "rack-local hosts", it, "3", "2")
	// Then dc-local hosts
	expectHosts(t, "dc-local hosts", it, "0", "1")
	// Then the remote hosts
	expectHosts(t, "remote hosts", it, "4", "5", "6", "7")
	expectNoMoreHosts(t, it)
}

// Tests of the token-aware host selection policy implementation with a
// DC & Rack aware round-robin host selection policy fallback
func TestHostPolicy_TokenAware_RackAware(t *testing.T) {
	const keyspace = "myKeyspace"
	policy := TokenAwareHostPolicy(RackAwareRoundRobinPolicy("local", "b"))
	policyWithFallback := TokenAwareHostPolicy(RackAwareRoundRobinPolicy("local", "b"), NonLocalReplicasFallback())

	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }

	policyWithFallbackInternal := policyWithFallback.(*tokenAwareHostPolicy)
	policyWithFallbackInternal.getKeyspaceName = policyInternal.getKeyspaceName
	policyWithFallbackInternal.getKeyspaceMetadata = policyInternal.getKeyspaceMetadata

	query := &Query{}
	query.getKeyspace = func() string { return keyspace }

	iter := policy.Pick(nil)
	if iter == nil {
		t.Fatal("host iterator was nil")
	}
	actual := iter()
	if actual != nil {
		t.Fatalf("expected nil from iterator, but was %v", actual)
	}

	// set the hosts
	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"05"}, dataCenter: "remote", rack: "a"},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"10"}, dataCenter: "remote", rack: "b"},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"15"}, dataCenter: "local", rack: "a"},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"20"}, dataCenter: "local", rack: "b"},
		{hostId: "4", connectAddress: net.IPv4(10, 0, 0, 5), tokens: []string{"25"}, dataCenter: "remote", rack: "a"},
		{hostId: "5", connectAddress: net.IPv4(10, 0, 0, 6), tokens: []string{"30"}, dataCenter: "remote", rack: "b"},
		{hostId: "6", connectAddress: net.IPv4(10, 0, 0, 7), tokens: []string{"35"}, dataCenter: "local", rack: "a"},
		{hostId: "7", connectAddress: net.IPv4(10, 0, 0, 8), tokens: []string{"40"}, dataCenter: "local", rack: "b"},
		{hostId: "8", connectAddress: net.IPv4(10, 0, 0, 9), tokens: []string{"45"}, dataCenter: "remote", rack: "a"},
		{hostId: "9", connectAddress: net.IPv4(10, 0, 0, 10), tokens: []string{"50"}, dataCenter: "remote", rack: "b"},
		{hostId: "10", connectAddress: net.IPv4(10, 0, 0, 11), tokens: []string{"55"}, dataCenter: "local", rack: "a"},
		{hostId: "11", connectAddress: net.IPv4(10, 0, 0, 12), tokens: []string{"60"}, dataCenter: "local", rack: "b"},
	}
	for _, host := range hosts {
		policy.AddHost(host)
		policyWithFallback.AddHost(host)
	}

	// the token ring is not setup without the partitioner, but the fallback
	// should work
	if actual := policy.Pick(nil)(); actual == nil {
		t.Fatal("expected to get host from fallback got nil")
	}

	query.RoutingKey([]byte("30"))
	if actual := policy.Pick(newInternalQuery(query, nil))(); actual == nil {
		t.Fatal("expected to get host from fallback got nil")
	}

	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "NetworkTopologyStrategy",
		StrategyOptions: map[string]interface{}{
			"class":  "NetworkTopologyStrategy",
			"local":  2,
			"remote": 2,
		},
	}
	strategy := getStrategy(keyspaceMeta, nopLoggerSingleton)
	keyspaceMeta.placementStrategy = strategy
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				keyspace: keyspaceMeta,
			},
		}
	}
	policyWithFallbackInternal.getSchemaMeta = policyInternal.getSchemaMeta

	policy.SetPartitioner("OrderedPartitioner")
	policyWithFallback.SetPartitioner("OrderedPartitioner")

	// The NetworkTopologyStrategy above should generate the following replicas.
	// It's handy to have as reference here.
	assertDeepEqual(t, "replicas", map[string]tokenRingReplicas{
		strategy.strategyKey(): {
			{orderedToken("05"), []*HostInfo{hosts[0], hosts[1], hosts[2], hosts[3]}},
			{orderedToken("10"), []*HostInfo{hosts[1], hosts[2], hosts[3], hosts[4]}},
			{orderedToken("15"), []*HostInfo{hosts[2], hosts[3], hosts[4], hosts[5]}},
			{orderedToken("20"), []*HostInfo{hosts[3], hosts[4], hosts[5], hosts[6]}},
			{orderedToken("25"), []*HostInfo{hosts[4], hosts[5], hosts[6], hosts[7]}},
			{orderedToken("30"), []*HostInfo{hosts[5], hosts[6], hosts[7], hosts[8]}},
			{orderedToken("35"), []*HostInfo{hosts[6], hosts[7], hosts[8], hosts[9]}},
			{orderedToken("40"), []*HostInfo{hosts[7], hosts[8], hosts[9], hosts[10]}},
			{orderedToken("45"), []*HostInfo{hosts[8], hosts[9], hosts[10], hosts[11]}},
			{orderedToken("50"), []*HostInfo{hosts[9], hosts[10], hosts[11], hosts[0]}},
			{orderedToken("55"), []*HostInfo{hosts[10], hosts[11], hosts[0], hosts[1]}},
			{orderedToken("60"), []*HostInfo{hosts[11], hosts[0], hosts[1], hosts[2]}},
		},
	}, policyInternal.getMetadataReadOnly().replicas)

	query.RoutingKey([]byte("23"))

	// now the token ring is configured
	// Test the policy with fallback
	iter = policyWithFallback.Pick(newInternalQuery(query, nil))

	// first should be host with matching token from the local DC & rack
	expectHosts(t, "matching token from local DC and local rack", iter, "7")
	// next should be host with matching token from local DC and other rack
	expectHosts(t, "matching token from local DC and non-local rack", iter, "6")
	// next should be hosts with matching token from other DC, in any order
	expectHosts(t, "matching token from non-local DC", iter, "4", "5")
	// then the local DC & rack that didn't match the token
	expectHosts(t, "non-matching token from local DC and local rack", iter, "3", "11")
	// then the local DC & other rack that didn't match the token
	expectHosts(t, "non-matching token from local DC and non-local rack", iter, "2", "10")
	// finally, the other DC that didn't match the token
	expectHosts(t, "non-matching token from non-local DC", iter, "0", "1", "8", "9")
	expectNoMoreHosts(t, iter)

	// Test the policy without fallback
	iter = policy.Pick(newInternalQuery(query, nil))

	// first should be host with matching token from the local DC & Rack
	expectHosts(t, "matching token from local DC and local rack", iter, "7")
	// next should be the other two hosts from local DC & rack
	expectHosts(t, "non-matching token local DC and local rack", iter, "3", "11")
	// then the three hosts from the local DC but other rack
	expectHosts(t, "local DC, non-local rack", iter, "2", "6", "10")
	// then the 6 hosts from the other DC
	expectHosts(t, "non-local DC", iter, "0", "1", "4", "5", "8", "9")
	expectNoMoreHosts(t, iter)
}

// With a rack-aware fallback, the replicas outside the local rack are tried
// tier by tier: other racks of the local data center, then other data centers.
// A data center with one rack leaves the first of those tiers empty.
func TestHostPolicy_TokenAware_RackAware_NoReplicaInOtherLocalRacks(t *testing.T) {
	const keyspace = "myKeyspace"
	policy := TokenAwareHostPolicy(RackAwareRoundRobinPolicy("local", "a"), NonLocalReplicasFallback())
	policyInternal := policy.(*tokenAwareHostPolicy)
	policyInternal.getKeyspaceName = func() string { return keyspace }

	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"10"}, dataCenter: "local", rack: "a"},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"20"}, dataCenter: "remote", rack: "a"},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"30"}, dataCenter: "local", rack: "a"},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"40"}, dataCenter: "remote", rack: "a"},
	}
	for _, host := range hosts {
		policy.AddHost(host)
	}

	keyspaceMeta := &KeyspaceMetadata{
		Name:          keyspace,
		StrategyClass: "NetworkTopologyStrategy",
		StrategyOptions: map[string]interface{}{
			"class":  "NetworkTopologyStrategy",
			"local":  1,
			"remote": 1,
		},
	}
	keyspaceMeta.placementStrategy = getStrategy(keyspaceMeta, nopLoggerSingleton)
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				keyspace: keyspaceMeta,
			},
		}
	}
	policy.SetPartitioner("OrderedPartitioner")

	query := &Query{}
	query.getKeyspace = func() string { return keyspace }
	query.RoutingKey([]byte("05"))
	iter := policy.Pick(newInternalQuery(query, nil))

	expectHosts(t, "replica in the local rack", iter, "0")
	expectHosts(t, "replica in another data center", iter, "1")
	expectHosts(t, "other host in the local rack", iter, "2")
	expectHosts(t, "other host in another data center", iter, "3")
	expectNoMoreHosts(t, iter)
}

// TestHostPolicy_TokenAware_MultiKeyspace tests that token-aware routing works
// for queries to keyspaces other than the session's default keyspace.
func TestHostPolicy_TokenAware_MultiKeyspace(t *testing.T) {
	const sessionKeyspace = "ks1"
	const otherKeyspace = "ks2"

	policy := TokenAwareHostPolicy(RoundRobinHostPolicy())
	policyInternal := policy.(*tokenAwareHostPolicy)
	createKeyspaceMeta := func(name string) *KeyspaceMetadata {
		ksMeta := &KeyspaceMetadata{
			Name:          name,
			StrategyClass: "SimpleStrategy",
			StrategyOptions: map[string]interface{}{
				"class":              "SimpleStrategy",
				"replication_factor": 2,
			},
		}
		ksMeta.placementStrategy = getStrategy(ksMeta, nopLoggerSingleton)
		return ksMeta
	}

	sessionKeyspaceMeta := createKeyspaceMeta(sessionKeyspace)
	otherKeyspaceMeta := createKeyspaceMeta(otherKeyspace)
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				sessionKeyspace: sessionKeyspaceMeta,
				otherKeyspace:   otherKeyspaceMeta,
			},
		}
	}

	policy.SetPartitioner("OrderedPartitioner")

	// Add hosts with tokens
	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"00"}},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"25"}},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"50"}},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"75"}},
	}
	for _, host := range &hosts {
		policy.AddHost(host)
	}

	// Verify both keyspaces are populated after SetPartitioner
	meta := policyInternal.getMetadataReadOnly()
	if meta.replicas[sessionKeyspaceMeta.placementStrategy.strategyKey()] == nil {
		t.Fatalf("session keyspace %s not in replica map", sessionKeyspace)
	}
	if meta.replicas[otherKeyspaceMeta.placementStrategy.strategyKey()] == nil {
		t.Fatalf("other keyspace %s not in replica map", otherKeyspace)
	}

	t.Run("SessionKeyspace", func(t *testing.T) {
		query := &Query{}
		query.getKeyspace = func() string { return sessionKeyspace }
		query.RoutingKey([]byte("20"))

		iter := policy.Pick(newInternalQuery(query, nil))

		// Should get token-aware hosts (token "20" → host with token "25")
		expectHosts(t, "session keyspace token-aware", iter, "1", "2")
		// Then fallback to remaining hosts
		expectHosts(t, "session keyspace fallback", iter, "0", "3")
		expectNoMoreHosts(t, iter)
	})

	t.Run("OtherKeyspace", func(t *testing.T) {
		query := &Query{}
		query.getKeyspace = func() string { return otherKeyspace }
		query.RoutingKey([]byte("60"))

		iter := policy.Pick(newInternalQuery(query, nil))

		// Should get token-aware hosts for otherKeyspace
		// token "60" → host with token "75"
		expectHosts(t, "other keyspace token-aware", iter, "3", "0")
		// Then fallback to remaining hosts
		expectHosts(t, "other keyspace fallback", iter, "1", "2")
		expectNoMoreHosts(t, iter)
	})
}

// TestHostPolicy_TokenAware_BatchToOtherKeyspace checks that a batch is sent to
// the replicas of the keyspace its statements name, not to those of the
// session's keyspace.
func TestHostPolicy_TokenAware_BatchToOtherKeyspace(t *testing.T) {
	createKeyspaceMeta := func(name string, replicationFactor int) *KeyspaceMetadata {
		ksMeta := &KeyspaceMetadata{
			Name:          name,
			StrategyClass: "SimpleStrategy",
			StrategyOptions: map[string]interface{}{
				"class":              "SimpleStrategy",
				"replication_factor": replicationFactor,
			},
		}
		ksMeta.placementStrategy = getStrategy(ksMeta, nopLoggerSingleton)
		return ksMeta
	}
	schema := &schemaMeta{
		keyspaceMeta: map[string]*KeyspaceMetadata{
			"session_ks": createKeyspaceMeta("session_ks", 1),
			"other_ks":   createKeyspaceMeta("other_ks", 3),
		},
	}

	policy := TokenAwareHostPolicy(RoundRobinHostPolicy())
	policy.(*tokenAwareHostPolicy).getSchemaMeta = func() *schemaMeta { return schema }
	policy.SetPartitioner("OrderedPartitioner")
	for i, token := range []string{"00", "25", "50", "75"} {
		host := &HostInfo{
			hostId:         strconv.Itoa(i),
			connectAddress: net.IPv4(10, 0, 0, byte(i+1)),
			tokens:         []string{token},
		}
		policy.AddHost(host)
	}

	const stmt = "INSERT INTO other_ks.t (k) VALUES (?)"
	prepared := &inflightCachedEntry{
		value: &StatementMetadata{
			Keyspace:            "other_ks",
			Table:               "t",
			BindColumns:         []ColumnInfo{{Name: "k", TypeInfo: varcharLikeTypeInfo{typ: TypeVarchar}}},
			PKBindColumnIndexes: []int{0},
		},
	}
	session := &Session{cfg: ClusterConfig{Keyspace: "session_ks"}}
	session.routingMetadataCache.lru = lru.New(1)
	session.routingMetadataCache.lru.Add("session_ks"+stmt, prepared)

	batch := session.Batch(LoggedBatch).Query(stmt, "60")
	iter := policy.Pick(newInternalBatch(batch, nil))
	expectHosts(t, "replicas in other_ks", iter, "3")
	expectHosts(t, "replicas in other_ks", iter, "0")
	expectHosts(t, "replicas in other_ks", iter, "1")
	expectHosts(t, "fallback", iter, "2")
	expectNoMoreHosts(t, iter)
}

// TestHostPolicy_TokenAware_MultiKeyspace_WithShuffleReplicas tests that
// ShuffleReplicas option works correctly with proactively populated keyspaces.
func TestHostPolicy_TokenAware_MultiKeyspace_WithShuffleReplicas(t *testing.T) {
	const sessionKeyspace = "ks1"
	const otherKeyspace = "ks2"

	policy := TokenAwareHostPolicy(RoundRobinHostPolicy(), ShuffleReplicas())
	policyInternal := policy.(*tokenAwareHostPolicy)

	createKeyspaceMeta := func(name string) *KeyspaceMetadata {
		ksMeta := &KeyspaceMetadata{
			Name:          name,
			StrategyClass: "SimpleStrategy",
			StrategyOptions: map[string]interface{}{
				"class":              "SimpleStrategy",
				"replication_factor": 2,
			},
		}
		ksMeta.placementStrategy = getStrategy(ksMeta, nopLoggerSingleton)
		return ksMeta
	}

	sessionKeyspaceMeta := createKeyspaceMeta(sessionKeyspace)
	otherKeyspaceMeta := createKeyspaceMeta(otherKeyspace)
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				sessionKeyspace: sessionKeyspaceMeta,
				otherKeyspace:   otherKeyspaceMeta,
			},
		}
	}

	hosts := [...]*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"00"}},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"25"}},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"50"}},
		{hostId: "3", connectAddress: net.IPv4(10, 0, 0, 4), tokens: []string{"75"}},
	}
	for _, host := range &hosts {
		policy.AddHost(host)
	}
	policy.SetPartitioner("OrderedPartitioner")

	// Query other keyspace with shuffle replicas enabled
	query := &Query{}
	query.getKeyspace = func() string { return otherKeyspace }
	query.RoutingKey([]byte("20"))

	// Execute Pick multiple times and collect first hosts
	firstHosts := make(map[string]int)
	for i := 0; i < 100; i++ {
		iter := policy.Pick(newInternalQuery(query, nil))
		host := iter()
		if host != nil {
			firstHosts[host.Info().HostID()]++
		}
	}

	// With ShuffleReplicas, we should see distribution across replicas
	// (not always the same host)
	if len(firstHosts) < 2 {
		t.Errorf("expected distribution across replicas with ShuffleReplicas, got only %d unique first hosts", len(firstHosts))
	}
}

// TestHostPolicy_TokenAware_TopologyChangeUpdatesAllKeyspaces verifies that
// when hosts are added or removed, replica maps are updated for ALL keyspaces,
// not just the session keyspace.
func TestHostPolicy_TokenAware_TopologyChangeUpdatesAllKeyspaces(t *testing.T) {
	const sessionKeyspace = "ks1"
	const otherKeyspace = "ks2"

	policy := TokenAwareHostPolicy(RoundRobinHostPolicy())
	policyInternal := policy.(*tokenAwareHostPolicy)

	createKeyspaceMeta := func(name string) *KeyspaceMetadata {
		ksMeta := &KeyspaceMetadata{
			Name:          name,
			StrategyClass: "SimpleStrategy",
			StrategyOptions: map[string]interface{}{
				"class":              "SimpleStrategy",
				"replication_factor": 2,
			},
		}
		ksMeta.placementStrategy = getStrategy(ksMeta, nopLoggerSingleton)
		return ksMeta
	}

	sessionKeyspaceMeta := createKeyspaceMeta(sessionKeyspace)
	otherKeyspaceMeta := createKeyspaceMeta(otherKeyspace)
	policyInternal.getSchemaMeta = func() *schemaMeta {
		return &schemaMeta{
			keyspaceMeta: map[string]*KeyspaceMetadata{
				sessionKeyspace: sessionKeyspaceMeta,
				otherKeyspace:   otherKeyspaceMeta,
			},
		}
	}

	// Initial topology: 3 hosts
	initialHosts := []*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), tokens: []string{"00"}},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), tokens: []string{"33"}},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), tokens: []string{"66"}},
	}
	for _, host := range initialHosts {
		policy.AddHost(host)
	}
	policy.SetPartitioner("OrderedPartitioner")

	// Verify both keyspaces are in replica map
	meta := policyInternal.getMetadataReadOnly()
	if meta.replicas[sessionKeyspaceMeta.placementStrategy.strategyKey()] == nil {
		t.Fatalf("session keyspace %s not in replica map", sessionKeyspace)
	}
	if meta.replicas[otherKeyspaceMeta.placementStrategy.strategyKey()] == nil {
		t.Fatalf("other keyspace %s not in replica map", otherKeyspace)
	}

	// Test: Add a new host (topology change)
	t.Run("AddHost", func(t *testing.T) {
		newHost := &HostInfo{
			hostId:         "3",
			connectAddress: net.IPv4(10, 0, 0, 4),
			tokens:         []string{"99"},
		}
		policy.AddHost(newHost)

		// Verify: Get updated metadata
		metaAfterAdd := policyInternal.getMetadataReadOnly()

		// Check session keyspace was updated
		updatedSessionReplicas := metaAfterAdd.replicas[sessionKeyspaceMeta.placementStrategy.strategyKey()]
		if updatedSessionReplicas == nil {
			t.Fatal("session keyspace replica map is nil after AddHost")
		}

		// Check other keyspace was updated
		updatedOtherReplicas := metaAfterAdd.replicas[otherKeyspaceMeta.placementStrategy.strategyKey()]
		if updatedOtherReplicas == nil {
			t.Fatal("other keyspace replica map is nil after AddHost")
		}

		//Verify replica maps include new host
		// For session keyspace
		sessionHasNewHost := false
		for _, ht := range updatedSessionReplicas {
			for _, host := range ht.hosts {
				if host.HostID() == "3" {
					sessionHasNewHost = true
					break
				}
			}
		}
		if !sessionHasNewHost {
			t.Error("session keyspace replica map does not include new host")
		}

		// For other keyspace
		otherHasNewHost := false
		for _, ht := range updatedOtherReplicas {
			for _, host := range ht.hosts {
				if host.HostID() == "3" {
					otherHasNewHost = true
					break
				}
			}
		}
		if !otherHasNewHost {
			t.Error("other keyspace replica map does not include new host - replica map is STALE after topology change!")
		}
	})

	// Test: Remove host
	t.Run("RemoveHost", func(t *testing.T) {
		// Remove one of the original hosts
		hostToRemove := initialHosts[0]
		policy.RemoveHost(hostToRemove)

		metaAfterRemove := policyInternal.getMetadataReadOnly()

		// Verify session keyspace updated
		sessionReplicasAfterRemove := metaAfterRemove.replicas[sessionKeyspaceMeta.placementStrategy.strategyKey()]
		sessionStillHasHost := false
		for _, ht := range sessionReplicasAfterRemove {
			for _, host := range ht.hosts {
				if host.HostID() == "0" {
					sessionStillHasHost = true
					break
				}
			}
		}
		if sessionStillHasHost {
			t.Error("session keyspace still has removed host in replica map")
		}

		// Verify other keyspace updated
		otherReplicasAfterRemove := metaAfterRemove.replicas[otherKeyspaceMeta.placementStrategy.strategyKey()]
		otherStillHasHost := false
		for _, ht := range otherReplicasAfterRemove {
			for _, host := range ht.hosts {
				if host.HostID() == "0" {
					otherStillHasHost = true
					break
				}
			}
		}
		if otherStillHasHost {
			t.Error("other keyspace still has removed host in replica map - STALE after topology change!")
		}
	})
}

func TestHostPolicy_TokenAware_SelectedHostsCarryRoutingToken(t *testing.T) {
	wantToken := murmur3Partitioner{}.Hash([]byte("routing-key"))

	tests := []struct {
		name          string
		opts          []func(*tokenAwareHostPolicy)
		wantWithToken int
	}{
		{name: "local replicas", wantWithToken: 3},
		{name: "local and remote replicas", opts: []func(*tokenAwareHostPolicy){NonLocalReplicasFallback()}, wantWithToken: 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy, qry := newBenchTokenAwarePolicy(t, tt.opts...)

			var picked []SelectedHost
			next := policy.Pick(qry)
			for host := next(); host != nil; host = next() {
				picked = append(picked, host)
			}
			assert.Len(t, picked, 6)

			seen := make(map[*HostInfo]bool)
			for i, host := range picked {
				// Hosts returned early must stay valid after later ones were returned.
				assert.False(t, seen[host.Info()], "host %s returned twice", host.Info().HostID())
				seen[host.Info()] = true

				replica, ok := host.(*tokenSelectedHost)
				if i < tt.wantWithToken {
					if assert.True(t, ok, "replica %d has no routing token", i) {
						assert.Equal(t, wantToken, replica.iter.token)
					}
				} else {
					assert.False(t, ok, "fallback host %d has a routing token", i)
				}
			}
		})
	}
}

type locatorCall struct {
	keyspace, table string
	token           int64
}

// testLocator returns the replicas it was given for ks.tbl.
type testLocator struct {
	replicas []UUID
	calls    []locatorCall
}

func (l *testLocator) LocateReplicas(keyspace, table string, token int64) []UUID {
	l.calls = append(l.calls, locatorCall{keyspace, table, token})
	if keyspace != "ks" || table != "tbl" {
		return nil
	}
	return l.replicas
}

func TestHostPolicy_TokenAware_ReplicaLocator(t *testing.T) {
	hostID := func(i int) UUID { return UUID{15: byte(i)} }
	newHost := func(i int, dc string) *HostInfo {
		return &HostInfo{
			hostId:         hostID(i).String(),
			connectAddress: net.IPv4(10, 0, 0, byte(i)),
			tokens:         []string{strconv.Itoa(i)},
			dataCenter:     dc,
		}
	}
	// The token of the routing key is above all tokens of the ring, so host 1
	// is the owner by the ring.
	routingKey := []byte("routing-key")
	token := int64(murmur3Partitioner{}.Hash(routingKey).(murmur3Token))
	require.Greater(t, token, int64(6))

	for _, tt := range []struct {
		name     string
		replicas []UUID
		table    string
		opts     []func(*tokenAwareHostPolicy)
		change   func(policy HostSelectionPolicy, hosts []*HostInfo)
		want     []int
	}{
		{name: "in the order of the locator", replicas: []UUID{hostID(3), hostID(2)}, table: "tbl", want: []int{3, 2}},
		{name: "local first", replicas: []UUID{hostID(5), hostID(3)}, table: "tbl",
			opts: []func(*tokenAwareHostPolicy){NonLocalReplicasFallback()}, want: []int{3, 5}},
		{name: "not known", table: "tbl", want: []int{1}},
		{name: "another table", replicas: []UUID{hostID(3)}, table: "other", want: []int{1}},
		{name: "table not known", replicas: []UUID{hostID(3)}, want: []int{1}},
		{name: "one host not in the cluster", replicas: []UUID{hostID(9), hostID(2)}, table: "tbl", want: []int{2}},
		{name: "no host in the cluster", replicas: []UUID{hostID(9)}, table: "tbl", want: []int{1}},
		{name: "host down", replicas: []UUID{hostID(3), hostID(2)}, table: "tbl", want: []int{2},
			change: func(_ HostSelectionPolicy, hosts []*HostInfo) { hosts[2].setState(NodeDown) }},
		{name: "host removed", replicas: []UUID{hostID(3), hostID(2)}, table: "tbl", want: []int{2},
			change: func(policy HostSelectionPolicy, hosts []*HostInfo) { policy.RemoveHost(hosts[2]) }},
		{name: "host added", replicas: []UUID{hostID(7)}, table: "tbl", want: []int{7},
			change: func(policy HostSelectionPolicy, _ []*HostInfo) { policy.AddHost(newHost(7, "local")) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			locator := &testLocator{replicas: tt.replicas}
			policy := TokenAwareHostPolicy(DCAwareRoundRobinPolicy("local"), tt.opts...)
			session := &Session{logger: nopLoggerSingleton, schemaDescriber: &schemaDescriber{}}
			session.schemaDescriber.schemaMeta.Store(&schemaMeta{})
			session.cfg.PoolConfig.ReplicaLocator = locator
			policy.Init(session)
			policy.SetPartitioner("Murmur3Partitioner")

			var hosts []*HostInfo
			for i := 1; i <= 6; i++ {
				dc := "local"
				if i > 4 {
					dc = "remote"
				}
				hosts = append(hosts, newHost(i, dc))
			}
			policy.(*tokenAwareHostPolicy).AddHosts(hosts)
			if tt.change != nil {
				tt.change(policy, hosts)
			}

			query := newInternalQuery(new(Query).RoutingKey(routingKey), nil)
			query.routingInfo.keyspace = "ks"
			query.routingInfo.table = tt.table
			next := policy.Pick(query)
			for _, want := range tt.want {
				selected := next()
				require.NotNil(t, selected)
				require.Equal(t, hostID(want).String(), selected.Info().HostID())
				selectedToken, ok := newConnRequest(selected, query).Murmur3Token()
				require.True(t, ok)
				require.Equal(t, token, selectedToken)
			}
			// then the hosts of the fallback policy, which have no token
			_, ok := newConnRequest(next(), query).Murmur3Token()
			require.False(t, ok)

			if tt.table == "" {
				require.Empty(t, locator.calls)
			} else {
				require.Equal(t, []locatorCall{{"ks", tt.table, token}}, locator.calls)
			}
		})
	}
}

// TestHostPolicy_TokenAware_ReplicaLocatorShuffle checks that shuffling does
// not change the slice of the locator.
func TestHostPolicy_TokenAware_ReplicaLocatorShuffle(t *testing.T) {
	policy, query := newBenchTokenAwarePolicy(t, ShuffleReplicas())
	want := []UUID{{15: 1}, {15: 2}, {15: 3}}
	locator := &testLocator{replicas: append([]UUID(nil), want...)}
	policy.(*tokenAwareHostPolicy).replicaLocator = locator
	for i := range want {
		policy.AddHost(&HostInfo{hostId: want[i].String(), connectAddress: net.IPv4(10, 0, 1, byte(i)), dataCenter: "local"})
	}
	query.qryOpts.getKeyspace = func() string { return "ks" }
	query.routingInfo.table = "tbl"

	first := map[string]bool{}
	for i := 0; i < 200; i++ {
		first[policy.Pick(query)().Info().HostID()] = true
	}
	require.Len(t, first, len(want))
	require.Equal(t, want, locator.replicas)
}

func TestDowngradingConsistencyRetryPolicySerial(t *testing.T) {
	tests := []struct {
		current, next, want Consistency
		retry               bool
	}{
		{Serial, Quorum, Serial, false},
		{LocalSerial, One, LocalSerial, false},
		{Serial, LocalSerial, LocalSerial, true},
		{Quorum, One, One, true},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%v to %v", tt.current, tt.next), func(t *testing.T) {
			q := newInternalQuery(&Query{initialConsistency: tt.current}, nil)
			q.metrics = &queryMetrics{attemptsCompleted: 1}
			policy := &DowngradingConsistencyRetryPolicy{ConsistencyLevelsToTry: []Consistency{tt.next}}
			require.Equal(t, tt.retry, policy.Attempt(q))
			require.Equal(t, tt.want, q.GetConsistency())
		})
	}
}

func pickedHostIDs(policy HostSelectionPolicy) []string {
	var ids []string
	next := policy.Pick(nil)
	for host := next(); host != nil; host = next() {
		ids = append(ids, host.Info().HostID())
	}
	return ids
}

func TestHostPolicyHostsSharingAddress(t *testing.T) {
	policies := map[string]func() HostSelectionPolicy{
		"round robin": RoundRobinHostPolicy,
		"dc aware":    func() HostSelectionPolicy { return DCAwareRoundRobinPolicy("dc1") },
		"rack aware":  func() HostSelectionPolicy { return RackAwareRoundRobinPolicy("dc1", "rack1") },
	}
	newHost := func(id string, port int) *HostInfo {
		return &HostInfo{hostId: id, connectAddress: net.IPv4(192, 0, 2, 1), port: port, dataCenter: "dc1", rack: "rack1"}
	}
	for name, newPolicy := range policies {
		t.Run(name, func(t *testing.T) {
			policy := newPolicy()
			policy.AddHost(newHost("a", 9042))
			policy.AddHost(newHost("b", 9043))
			require.ElementsMatch(t, []string{"a", "b"}, pickedHostIDs(policy))

			policy.HostDown(newHost("a", 9042))
			require.Equal(t, []string{"b"}, pickedHostIDs(policy))

			// b is replaced by a node with the same address, a ring refresh adds the new one first
			policy.AddHost(newHost("c", 9043))
			policy.RemoveHost(newHost("b", 9043))
			require.Equal(t, []string{"c"}, pickedHostIDs(policy))
		})
	}
}

func TestTokenAwarePolicyReplacedHost(t *testing.T) {
	newHost := func(id string) *HostInfo {
		return &HostInfo{hostId: id, connectAddress: net.IPv4(192, 0, 2, 1), port: 9042, tokens: []string{"0"}}
	}
	policy := TokenAwareHostPolicy(RoundRobinHostPolicy()).(*tokenAwareHostPolicy)
	policy.SetPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")
	policy.AddHost(newHost("old"))

	replacement := newHost("new")
	policy.AddHost(replacement)
	policy.RemoveHost(newHost("old"))
	policy.HostUp(replacement)

	owner, _ := policy.getMetadataReadOnly().tokenRing.GetHostForToken(murmur3Token(0))
	require.Equal(t, replacement, owner)
}

func TestHostMetricsHostsSharingAddress(t *testing.T) {
	a := &HostInfo{hostId: "a", connectAddress: net.IPv4(192, 0, 2, 1), port: 9042}
	b := &HostInfo{hostId: "b", connectAddress: net.IPv4(192, 0, 2, 1), port: 9043}
	metrics := newHostMetricsManager()
	metrics.attempt(time.Second, a)
	require.Equal(t, 1, metrics.attempt(time.Second, b).Attempts)
	require.Equal(t, 2, metrics.attempt(time.Second, a).Attempts)
}

func TestTokenAwarePolicyWithoutTokens(t *testing.T) {
	host := &HostInfo{hostId: "0", connectAddress: net.IPv4(192, 0, 2, 1), dataCenter: "dc1", rack: "rack1"}
	fallbacks := map[string]func() HostSelectionPolicy{
		"round robin": RoundRobinHostPolicy,
		"dc aware":    func() HostSelectionPolicy { return DCAwareRoundRobinPolicy("dc1") },
		"rack aware":  func() HostSelectionPolicy { return RackAwareRoundRobinPolicy("dc1", "rack1") },
	}
	for name, fallback := range fallbacks {
		t.Run(name, func(t *testing.T) {
			policy := TokenAwareHostPolicy(fallback())
			policy.AddHost(host)
			policy.SetPartitioner("org.apache.cassandra.dht.Murmur3Partitioner")

			query := newInternalQuery(&Query{routingKey: []byte("key")}, nil)
			require.NotPanics(t, func() {
				next := policy.Pick(query)
				require.Equal(t, host, next().Info())
				require.Nil(t, next())
			})
		})
	}
}

// The round-robin policies start a pick at a counter that passes the range of
// int: after 2^31 picks on 32-bit platforms, and after 2^63 on the others.
func TestHostPolicy_RoundRobinCounterBeyondInt(t *testing.T) {
	hosts := []*HostInfo{
		{hostId: "0", connectAddress: net.IPv4(10, 0, 0, 1), dataCenter: "local", rack: "local"},
		{hostId: "1", connectAddress: net.IPv4(10, 0, 0, 2), dataCenter: "local", rack: "local"},
		{hostId: "2", connectAddress: net.IPv4(10, 0, 0, 3), dataCenter: "local", rack: "local"},
	}
	roundRobin := RoundRobinHostPolicy().(*roundRobinHostPolicy)
	dcAware := DCAwareRoundRobinPolicy("local").(*dcAwareRR)
	rackAware := RackAwareRoundRobinPolicy("local", "local").(*rackAwareRR)
	tests := []struct {
		name    string
		policy  HostSelectionPolicy
		counter *uint64
	}{
		{name: "round robin", policy: roundRobin, counter: &roundRobin.lastUsedHostIdx},
		{name: "DC aware", policy: dcAware, counter: &dcAware.lastUsedHostIdx},
		{name: "rack aware", policy: rackAware, counter: &rackAware.lastUsedHostIdx},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, host := range hosts {
				tt.policy.AddHost(host)
			}
			for _, counter := range []uint64{1<<31 - 2, 1<<32 - 2, 1<<63 - 2, 1<<64 - 2} {
				atomic.StoreUint64(tt.counter, counter)
				for i := 0; i < 4; i++ {
					picked := 0
					next := tt.policy.Pick(nil)
					for host := next(); host != nil; host = next() {
						picked++
					}
					assert.Equal(t, len(hosts), picked, "pick %d with the counter set to %d", i, counter)
				}
			}
		})
	}
}
