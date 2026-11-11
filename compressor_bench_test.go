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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2/internal/streams"
	"github.com/apache/cassandra-gocql-driver/v2/lz4"
	"github.com/apache/cassandra-gocql-driver/v2/snappy"
)

type benchCodec struct {
	compressor Compressor
	// segments is set for compressors usable for native protocol v5 segment
	// compression, which the spec restricts to lz4.
	segments bool
}

var benchCodecs = []benchCodec{
	{compressor: lz4.LZ4Compressor{}, segments: true},
	{compressor: snappy.SnappyCompressor{}},
}

type benchPayload struct {
	name string
	data []byte
}

const benchSelectStatement = "SELECT id, name, email, created_at FROM ks.users WHERE id = ?"

// benchSelectParams are the parameters of a typical single-partition read.
// The issue this guards against (#1617) was a fan-out of ~20k such queries.
func benchSelectParams() *queryParams {
	return &queryParams{
		consistency:      LocalQuorum,
		values:           []queryValues{{value: bytes.Repeat([]byte{0xab}, 16)}},
		pageSize:         5000,
		defaultTimestamp: true,
	}
}

// benchQueryBody returns the uncompressed body of a v4 QUERY frame, which is
// what framer.finish compresses for every request.
func benchQueryBody(b *testing.B) []byte {
	f := newFramer(nil, protoVersion4, nil)
	if err := f.writeQueryFrame(1, benchSelectStatement, benchSelectParams(), nil); err != nil {
		b.Fatal(err)
	}
	return append([]byte(nil), f.buf[frameHeadSize:]...)
}

// benchRowsBody returns the body of a real ROWS result frame (~10 KiB).
func benchRowsBody(b *testing.B) []byte {
	data, err := readGzipData("testdata/frames/bench_parse_result.gz")
	if err != nil {
		b.Fatal(err)
	}
	return data
}

// benchSyntheticRows returns size bytes laid out like a ROWS result body: a
// random uuid, an increasing timestamp and a short text column per row. It is
// deterministic so runs before and after a change compress the same input.
func benchSyntheticRows(size int) []byte {
	words := strings.Fields("active pending archived user admin guest eu-west us-east ap-south " +
		"read write delete standard premium trial cassandra gocql driver")
	rnd := rand.New(rand.NewSource(1617))
	ts := int64(1_700_000_000_000)

	buf := make([]byte, 0, size+256)
	for len(buf) < size {
		uuid := make([]byte, 16)
		rnd.Read(uuid)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(uuid)))
		buf = append(buf, uuid...)

		ts += rnd.Int63n(1000)
		buf = binary.BigEndian.AppendUint32(buf, 8)
		buf = binary.BigEndian.AppendUint64(buf, uint64(ts))

		var text []byte
		for n := 1 + rnd.Intn(6); n > 0; n-- {
			text = append(text, words[rnd.Intn(len(words))]...)
			text = append(text, ' ')
		}
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(text)))
		buf = append(buf, text...)
	}
	return buf[:size]
}

// benchAppend benchmarks op twice: with a nil destination, as the framer
// passes today, and with a reused destination that already has capacity for
// the result, which isolates allocations made by the compressor itself.
func benchAppend(b *testing.B, name string, srcLen int, op func(dst []byte) ([]byte, error)) {
	b.Run(name+"/dst=nil", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(srcLen))
		for i := 0; i < b.N; i++ {
			if _, err := op(nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run(name+"/dst=reused", func(b *testing.B) {
		buf, err := op(nil)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.SetBytes(int64(srcLen))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := op(buf[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkCompressor measures each Compressor method on its own, so that the
// cost of the compressor's internal state is visible separately from the
// framer around it.
func BenchmarkCompressor(b *testing.B) {
	query := benchQueryBody(b)
	large := benchSyntheticRows(1 << 20)
	framePayloads := []benchPayload{
		{name: "query", data: query},
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-1MiB", data: large},
	}
	segmentPayloads := []benchPayload{
		{name: "query", data: query},
		{name: "rows-segment", data: large[:maxSegmentPayloadSize]},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		for _, p := range framePayloads {
			p := p
			compressed, err := c.AppendCompressedWithLength(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			prefix := "codec=" + c.Name() + "/payload=" + p.name
			benchAppend(b, prefix+"/op=compress-v4", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendCompressedWithLength(dst, p.data)
			})
			benchAppend(b, prefix+"/op=decompress-v4", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendDecompressedWithLength(dst, compressed)
			})
		}

		if !codec.segments {
			continue
		}
		for _, p := range segmentPayloads {
			p := p
			compressed, err := c.AppendCompressed(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			prefix := "codec=" + c.Name() + "/payload=" + p.name
			benchAppend(b, prefix+"/op=compress-v5", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendCompressed(dst, p.data)
			})
			benchAppend(b, prefix+"/op=decompress-v5", len(p.data), func(dst []byte) ([]byte, error) {
				return c.AppendDecompressed(dst, compressed, uint32(len(p.data)))
			})
		}
	}
}

// BenchmarkFramerCompressedWrite measures what a connection pays to build one
// compressed request frame: a framer from the connection's pool (as
// conn.execInternal takes one), the QUERY body, and compression of the body
// (v4) or of its segments (v5).
func BenchmarkFramerCompressedWrite(b *testing.B) {
	blob := benchSyntheticRows(1 << 20)
	type request struct {
		name      string
		statement string
		params    func() *queryParams
	}
	requests := []request{
		{name: "select", statement: benchSelectStatement, params: benchSelectParams},
		{
			name:      "insert-1MiB",
			statement: "INSERT INTO ks.blobs (id, data) VALUES (?, ?)",
			params: func() *queryParams {
				return &queryParams{
					consistency: LocalQuorum,
					values:      []queryValues{{value: blob[:16]}, {value: blob}},
				}
			},
		},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		versions := []byte{protoVersion4}
		if codec.segments {
			versions = append(versions, protoVersion5)
		}
		for _, version := range versions {
			for _, req := range requests {
				req, version := req, version
				params := req.params()
				pool := newFramerPool(requestFramers, fixedCompressor(c), version, nil)
				// build returns the request's uncompressed body size.
				build := func() (int, error) {
					f := pool.get()
					defer f.release()
					if err := f.writeQueryFrame(1, req.statement, params, nil); err != nil {
						return 0, err
					}
					if version > protoVersion4 {
						if err := f.prepareModernLayout(); err != nil {
							return 0, err
						}
					}
					return f.uncompressedBodySize, nil
				}
				name := fmt.Sprintf("codec=%s/proto=v%d/request=%s", c.Name(), version, req.name)
				b.Run(name, func(b *testing.B) {
					size, err := build()
					if err != nil {
						b.Fatal(err)
					}
					b.ReportAllocs()
					b.SetBytes(int64(size))
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := build(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}

// BenchmarkFramerCompressedRead measures what a connection pays to receive
// one compressed response: a framer from the connection's pool reading and
// decompressing the body through the connection's scratch buffer (v4, as
// conn.recv does), or reading and decompressing one segment (v5, as
// conn.recvSegment does).
func BenchmarkFramerCompressedRead(b *testing.B) {
	large := benchSyntheticRows(1 << 20)
	responses := []benchPayload{
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-1MiB", data: large},
	}
	segments := []benchPayload{
		{name: "rows-10KiB", data: benchRowsBody(b)},
		{name: "rows-segment", data: large[:maxSegmentPayloadSize]},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		for _, p := range responses {
			p := p
			compressed, err := c.AppendCompressedWithLength(nil, p.data)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("codec="+c.Name()+"/proto=v4/response="+p.name, func(b *testing.B) {
				r := bytes.NewReader(nil)
				var scratch scratchBuffer
				pool := newFramerPool(responseFramers, fixedCompressor(c), protoVersion4, nil)
				b.ReportAllocs()
				b.SetBytes(int64(len(p.data)))
				for i := 0; i < b.N; i++ {
					head := frameHeader{
						version: protoVersion4 | protoDirectionMask,
						flags:   flagCompress,
						op:      opResult,
						length:  len(compressed),
					}
					r.Reset(compressed)
					f := pool.get()
					if err := f.readFrame(r, &head, &scratch); err != nil {
						b.Fatal(err)
					}
					f.release()
				}
			})
		}

		if !codec.segments {
			continue
		}
		for _, p := range segments {
			p := p
			segment := encodeTestSegment(b, p.data, true, c)
			b.Run("codec="+c.Name()+"/proto=v5/response="+p.name, func(b *testing.B) {
				r := bytes.NewReader(nil)
				var segments segmentReader
				b.ReportAllocs()
				b.SetBytes(int64(len(p.data)))
				for i := 0; i < b.N; i++ {
					r.Reset(segment)
					if _, _, err := segments.read(r, c); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// benchRowsResultBody returns the body of a ROWS result with one blob column
// and the given number of rows, each value valueSize bytes long.
func benchRowsResultBody(rows, valueSize int) []byte {
	values := benchSyntheticRows(rows * valueSize)
	f := newFramer(nil, protoVersion4, nil)
	f.writeInt(resultKindRows)
	f.writeInt(int32(flagGlobalTableSpec))
	f.writeInt(1)
	f.writeString("ks")
	f.writeString("tbl")
	f.writeString("value")
	f.writeShort(uint16(TypeBlob))
	f.writeInt(int32(rows))
	for i := 0; i < rows; i++ {
		f.writeBytes(values[i*valueSize : (i+1)*valueSize])
	}
	return append([]byte(nil), f.buf...)
}

// benchQueryServer answers every QUERY on one connection with the same ROWS
// result. It encodes responses into reused buffers, so after warm-up it
// allocates nothing and the benchmark measures only the driver side. It has its
// own segment encoder for the same reason: the driver's encoder is the code
// under measurement.
type benchQueryServer struct {
	conn       net.Conn
	proto      byte
	compressor Compressor
	// response is a complete response frame (v4: with its body compressed;
	// v5: uncompressed, to be segmented) whose stream id is patched per request.
	response []byte

	header     [frameHeadSize]byte
	payload    []byte
	compressed []byte
	out        []byte
}

func newBenchQueryServer(conn net.Conn, proto byte, compressor Compressor, body []byte) (*benchQueryServer, error) {
	s := &benchQueryServer{conn: conn, proto: proto, compressor: compressor}
	frameCompressor := compressor
	if proto > protoVersion4 {
		frameCompressor = nil
	}
	f := newFramer(frameCompressor, proto, GlobalTypes)
	f.writeHeader(f.flags, opResult, 0)
	f.buf[0] |= protoDirectionMask
	f.buf = append(f.buf, body...)
	if err := f.finish(); err != nil {
		return nil, err
	}
	s.response = f.buf
	return s, nil
}

func (s *benchQueryServer) serve() error {
	for {
		stream, err := s.readRequest()
		if err != nil {
			return err
		}
		s.response[2], s.response[3] = byte(stream>>8), byte(stream)
		response := s.response
		if s.proto > protoVersion4 {
			if response, err = s.encodeSegments(s.response); err != nil {
				return err
			}
		}
		if _, err := s.conn.Write(response); err != nil {
			return err
		}
	}
}

// readRequest consumes one request and returns its stream id.
func (s *benchQueryServer) readRequest() (int, error) {
	if s.proto < protoVersion5 {
		head, err := readHeader(s.conn, s.header[:])
		if err != nil {
			return 0, err
		}
		s.payload = growBenchBuf(s.payload, head.length)
		_, err = io.ReadFull(s.conn, s.payload)
		return head.stream, err
	}

	// A v5 request is one self-contained segment: a 5 byte header with the
	// payload lengths, a 3 byte header CRC, the payload and a 4 byte CRC.
	if _, err := io.ReadFull(s.conn, s.header[:5+crc24Size]); err != nil {
		return 0, err
	}
	header := uint64(s.header[0]) | uint64(s.header[1])<<8 | uint64(s.header[2])<<16 |
		uint64(s.header[3])<<24 | uint64(s.header[4])<<32
	compressedLen := int(header & maxSegmentPayloadSize)
	uncompressedLen := int(header >> 17 & maxSegmentPayloadSize)
	s.compressed = growBenchBuf(s.compressed, compressedLen+crc32Size)
	if _, err := io.ReadFull(s.conn, s.compressed); err != nil {
		return 0, err
	}
	frame := s.compressed[:compressedLen]
	if uncompressedLen > 0 {
		var err error
		s.payload, err = s.compressor.AppendDecompressed(s.payload[:0], frame, uint32(uncompressedLen))
		if err != nil {
			return 0, err
		}
		frame = s.payload
	}
	if len(frame) < frameHeadSize {
		return 0, fmt.Errorf("short v5 request: %d bytes", len(frame))
	}
	return int(int16(frame[2])<<8 | int16(frame[3])), nil
}

// encodeSegments encodes frame as compressed v5 segments into s.out.
func (s *benchQueryServer) encodeSegments(frame []byte) ([]byte, error) {
	const selfContainedBit = 1 << 34
	selfContained := len(frame) <= maxSegmentPayloadSize
	out := s.out[:0]
	for len(frame) > 0 {
		n := len(frame)
		if n > maxSegmentPayloadSize {
			n = maxSegmentPayloadSize
		}
		chunk := frame[:n]
		frame = frame[n:]

		var err error
		s.compressed, err = s.compressor.AppendCompressed(s.compressed[:0], chunk)
		if err != nil {
			return nil, err
		}
		payload, uncompressedLen := s.compressed, n
		if len(payload) > n {
			payload, uncompressedLen = chunk, 0
		}
		header := uint64(len(payload)) | uint64(uncompressedLen)<<17
		if selfContained {
			header |= selfContainedBit
		}
		var h [8]byte
		binary.LittleEndian.PutUint64(h[:], header)
		crc := Crc24(h[:5])
		out = append(out, h[:5]...)
		out = append(out, byte(crc), byte(crc>>8), byte(crc>>16))
		out = append(out, payload...)
		out = binary.LittleEndian.AppendUint32(out, Crc32(payload))
	}
	s.out = out
	return out, nil
}

func growBenchBuf(b []byte, n int) []byte {
	if cap(b) < n {
		return make([]byte, n)
	}
	return b[:n]
}

// newBenchQueryConn connects a Conn to a benchQueryServer over loopback TCP and
// starts the connection's receive loop, as Conn.serve would after startup.
func newBenchQueryConn(b *testing.B, proto byte, compressor Compressor, body []byte) *Conn {
	b.Helper()
	server, client, err := tcpConnPair()
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Conn{
		r: &connReader{conn: client, r: bufio.NewReader(client)},
		w: &deadlineContextWriter{
			w: client, timeout: 10 * time.Second, semaphore: make(chan struct{}, 1), quit: make(chan struct{}),
		},
		version: proto, compressor: compressor, streams: streams.New(int(proto)),
		calls: make(map[int]*callReq), ctx: ctx, cancel: cancel,
		session: &Session{types: GlobalTypes}, requestTimeout: 10 * time.Second, host: &HostInfo{},
		logger: &defaultLogger{}, errorHandler: connErrorHandlerFn(func(*Conn, error, bool) {}),
	}
	c.initFramerPools()
	srv, err := newBenchQueryServer(server, proto, compressor, body)
	if err != nil {
		b.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.serve() }()
	received := make(chan error, 1)
	go func() {
		var err error
		for err == nil {
			err = c.recv(ctx, true)
		}
		received <- err
	}()
	b.Cleanup(func() {
		cancel()
		client.Close()
		server.Close()
		<-served
		<-received
	})
	return c
}

// benchQuery runs one SELECT on conn and reads every row of the result
// through an Iter, as an application would.
func benchQuery(conn *Conn) error {
	framer, err := conn.execWithMetrics(conn.ctx, &writeQueryFrame{
		statement: benchSelectStatement, params: *benchSelectParams(),
	}, nil, nil)
	if err != nil {
		return err
	}
	frame, err := framer.parseFrame()
	if err != nil {
		return err
	}
	rows, ok := frame.(*resultRowsFrame)
	if !ok {
		return fmt.Errorf("unexpected response %T: %v", frame, frame)
	}
	iter := &Iter{framer: framer, meta: rows.meta, numRows: rows.numRows}
	var value []byte
	for iter.Scan(&value) {
	}
	return iter.Close()
}

// BenchmarkConnCompressedQuery measures a whole compressed request/response
// round trip on one connection: building and compressing the request,
// receiving and decompressing the response, and reading every row through an
// Iter, from many goroutines at once as in the fan-out reported in #1617.
func BenchmarkConnCompressedQuery(b *testing.B) {
	responses := []struct {
		name string
		body []byte
	}{
		{name: "1row-64B", body: benchRowsResultBody(1, 64)},
		{name: "10rows-1KiB", body: benchRowsResultBody(10, 1024)},
		{name: "64rows-16KiB", body: benchRowsResultBody(64, 16*1024)},
	}

	for _, codec := range benchCodecs {
		c := codec.compressor
		versions := []byte{protoVersion4}
		if codec.segments {
			versions = append(versions, protoVersion5)
		}
		for _, version := range versions {
			for _, resp := range responses {
				version, resp := version, resp
				name := fmt.Sprintf("codec=%s/proto=v%d/response=%s", c.Name(), version, resp.name)
				b.Run(name, func(b *testing.B) {
					conn := newBenchQueryConn(b, version, c, resp.body)
					query := func() error { return benchQuery(conn) }
					if err := query(); err != nil {
						b.Fatal(err)
					}

					b.ReportAllocs()
					b.SetBytes(int64(len(resp.body)))
					b.SetParallelism(8)
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							if err := query(); err != nil {
								b.Error(err)
								return
							}
						}
					})
				})
			}
		}
	}
}

// BenchmarkConnCompressedFanOut reproduces the workload reported in #1617: a
// burst of 20,000 concurrent small queries on one connection, each returning
// about 2.5 KiB. Per burst it reports the bytes allocated and the garbage
// collections run, and over the whole run the peak size of the heap, of
// goroutine stacks, and of the memory the Go runtime held from the OS (heap,
// stacks and runtime metadata, an upper bound on its share of RSS).
func BenchmarkConnCompressedFanOut(b *testing.B) {
	const fanOut = 20000
	body := benchRowsResultBody(10, 256)

	for _, codec := range benchCodecs {
		c := codec.compressor
		versions := []byte{protoVersion4}
		if codec.segments {
			versions = append(versions, protoVersion5)
		}
		for _, version := range versions {
			version := version
			b.Run(fmt.Sprintf("codec=%s/proto=v%d", c.Name(), version), func(b *testing.B) {
				conn := newBenchQueryConn(b, version, c, body)
				if err := benchQuery(conn); err != nil {
					b.Fatal(err)
				}

				peaks := newRuntimeMemoryPeaks()
				before := readRuntimeCounters()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					var wg sync.WaitGroup
					wg.Add(fanOut)
					for j := 0; j < fanOut; j++ {
						go func() {
							defer wg.Done()
							if err := benchQuery(conn); err != nil {
								b.Error(err)
							}
						}()
					}
					wg.Wait()
				}
				b.StopTimer()
				after := readRuntimeCounters()
				heap, stacks, footprint := peaks.stop()

				b.ReportMetric(float64(after.allocBytes-before.allocBytes)/float64(b.N), "alloc-B/burst")
				b.ReportMetric(float64(after.gcCycles-before.gcCycles)/float64(b.N), "gcs/burst")
				b.ReportMetric(float64(heap), "peak-heap-B")
				b.ReportMetric(float64(stacks), "peak-stacks-B")
				b.ReportMetric(float64(footprint), "peak-footprint-B")
			})
		}
	}
}

type runtimeCounters struct {
	allocBytes uint64
	gcCycles   uint64
}

func readRuntimeCounters() runtimeCounters {
	samples := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/cycles/total:gc-cycles"}}
	metrics.Read(samples)
	return runtimeCounters{allocBytes: samples[0].Value.Uint64(), gcCycles: samples[1].Value.Uint64()}
}

// runtimeMemoryPeaks samples the runtime's memory use every millisecond and
// keeps the largest values seen.
type runtimeMemoryPeaks struct {
	done                    chan struct{}
	stopped                 chan struct{}
	heap, stacks, footprint uint64
}

func newRuntimeMemoryPeaks() *runtimeMemoryPeaks {
	p := &runtimeMemoryPeaks{done: make(chan struct{}), stopped: make(chan struct{})}
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
	}
	go func() {
		defer close(p.stopped)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			metrics.Read(samples)
			if heap := samples[0].Value.Uint64(); heap > p.heap {
				p.heap = heap
			}
			if stacks := samples[1].Value.Uint64(); stacks > p.stacks {
				p.stacks = stacks
			}
			if footprint := samples[2].Value.Uint64() - samples[3].Value.Uint64(); footprint > p.footprint {
				p.footprint = footprint
			}
			select {
			case <-p.done:
				return
			case <-ticker.C:
			}
		}
	}()
	return p
}

func (p *runtimeMemoryPeaks) stop() (heap, stacks, footprint uint64) {
	close(p.done)
	<-p.stopped
	return p.heap, p.stacks, p.footprint
}
