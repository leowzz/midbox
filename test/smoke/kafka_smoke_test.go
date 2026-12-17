package smoke

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// --- Self-contained Pure-Stdlib Kafka Wire Protocol Client ---

const (
	kAPIProduce                 int16 = 0
	kAPIFetch                   int16 = 1
	kAPIListOffsets             int16 = 2
	kAPIMetadata                int16 = 3
	kAPIOffsetCommit            int16 = 8
	kAPIOffsetFetch             int16 = 9
	kAPIFindCoordinator         int16 = 10
	kAPIJoinGroup               int16 = 11
	kAPIHeartbeat               int16 = 12
	kAPILeaveGroup              int16 = 13
	kAPISyncGroup               int16 = 14
	kAPIApiVersions             int16 = 18
	kAPICreateTopics            int16 = 19
	kAPIDeleteTopics            int16 = 20
	kAPIDeleteRecords           int16 = 21
	kAPIDescribeConfigs         int16 = 32
	kAPIAlterConfigs            int16 = 33
	kAPICreatePartitions        int16 = 37
	kAPIDeleteGroups            int16 = 42
	kAPIIncrementalAlterConfigs int16 = 44
	kAPIDescribeCluster         int16 = 60
)

var kafkaCRC32C = crc32.MakeTable(crc32.Castagnoli)

type kBuf struct {
	b []byte
}

func (w *kBuf) i8(v int8)      { w.b = append(w.b, byte(v)) }
func (w *kBuf) u8(v byte)      { w.b = append(w.b, v) }
func (w *kBuf) bool(v bool)    { if v { w.u8(1) } else { w.u8(0) } }
func (w *kBuf) i16(v int16)    { w.b = binary.BigEndian.AppendUint16(w.b, uint16(v)) }
func (w *kBuf) i32(v int32)    { w.b = binary.BigEndian.AppendUint32(w.b, uint32(v)) }
func (w *kBuf) i64(v int64)    { w.b = binary.BigEndian.AppendUint64(w.b, uint64(v)) }
func (w *kBuf) raw(p []byte)   { w.b = append(w.b, p...) }
func (w *kBuf) uvarint(v uint64) { w.b = binary.AppendUvarint(w.b, v) }
func (w *kBuf) varint(v int64)   { w.b = binary.AppendVarint(w.b, v) }

func (w *kBuf) str(s string) {
	w.i16(int16(len(s)))
	w.b = append(w.b, s...)
}

func (w *kBuf) nullStr(s *string) {
	if s == nil {
		w.i16(-1)
		return
	}
	w.str(*s)
}

func (w *kBuf) cstr(s string) {
	w.uvarint(uint64(len(s) + 1))
	w.b = append(w.b, s...)
}

func (w *kBuf) cNullStr(s *string) {
	if s == nil {
		w.uvarint(0)
		return
	}
	w.cstr(*s)
}

func (w *kBuf) cBytes(p []byte) {
	if p == nil {
		w.uvarint(0)
		return
	}
	w.uvarint(uint64(len(p) + 1))
	w.b = append(w.b, p...)
}

func (w *kBuf) arrLen(flex bool, n int) {
	if flex {
		if n < 0 {
			w.uvarint(0)
			return
		}
		w.uvarint(uint64(n + 1))
		return
	}
	w.i32(int32(n))
}

type kReader struct {
	b   []byte
	pos int
}

func (r *kReader) i8() int8 {
	v := int8(r.b[r.pos])
	r.pos++
	return v
}
func (r *kReader) bool() bool { return r.i8() != 0 }
func (r *kReader) i16() int16 {
	v := int16(binary.BigEndian.Uint16(r.b[r.pos : r.pos+2]))
	r.pos += 2
	return v
}
func (r *kReader) i32() int32 {
	v := int32(binary.BigEndian.Uint32(r.b[r.pos : r.pos+4]))
	r.pos += 4
	return v
}
func (r *kReader) i64() int64 {
	v := int64(binary.BigEndian.Uint64(r.b[r.pos : r.pos+8]))
	r.pos += 8
	return v
}
func (r *kReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b[r.pos:])
	r.pos += n
	return v
}
func (r *kReader) varint() int64 {
	v, n := binary.Varint(r.b[r.pos:])
	r.pos += n
	return v
}
func (r *kReader) raw(n int) []byte {
	out := r.b[r.pos : r.pos+n]
	r.pos += n
	return out
}
func (r *kReader) str() string {
	n := int(r.i16())
	if n <= 0 {
		return ""
	}
	return string(r.raw(n))
}
func (r *kReader) cstr() string {
	n := int(r.uvarint()) - 1
	if n <= 0 {
		return ""
	}
	return string(r.raw(n))
}
func (r *kReader) cNullStr() (string, bool) {
	n := int(r.uvarint())
	if n == 0 {
		return "", false
	}
	return string(r.raw(n - 1)), true
}
func (r *kReader) bytes() []byte {
	n := int(r.i32())
	if n <= 0 {
		return nil
	}
	return r.raw(n)
}
func (r *kReader) cBytes() []byte {
	n := int(r.uvarint()) - 1
	if n <= 0 {
		return nil
	}
	return r.raw(n)
}
func (r *kReader) arrLen(flex bool) int {
	if flex {
		return int(r.uvarint()) - 1
	}
	return int(r.i32())
}
func (r *kReader) skipTags() {
	cnt := int(r.uvarint())
	for i := 0; i < cnt; i++ {
		_ = r.uvarint() // tag
		sz := int(r.uvarint())
		r.pos += sz
	}
}

type kafkaRec struct {
	offset  int64
	ts      int64
	key     []byte
	val     []byte
	headers map[string]string
}

func buildKafkaBatchV2(recs []kafkaRec, useGzip bool) []byte {
	mode := 0
	if useGzip {
		mode = 1
	}
	return buildKafkaBatchV2Codec(recs, mode)
}

// mode: 0=none, 1=gzip, 2=snappy xerial, 20=snappy raw, 3=lz4, 4=zstd
func buildKafkaBatchV2Codec(recs []kafkaRec, mode int) []byte {
	baseTS := recs[0].ts
	maxTS := baseTS
	for _, r := range recs {
		if r.ts > maxTS {
			maxTS = r.ts
		}
	}
	var recBuf kBuf
	for i, rec := range recs {
		var item kBuf
		item.i8(0)
		item.varint(rec.ts - baseTS)
		item.varint(int64(i))
		if rec.key == nil {
			item.varint(-1)
		} else {
			item.varint(int64(len(rec.key)))
			item.raw(rec.key)
		}
		if rec.val == nil {
			item.varint(-1)
		} else {
			item.varint(int64(len(rec.val)))
			item.raw(rec.val)
		}
		item.varint(int64(len(rec.headers)))
		for k, v := range rec.headers {
			item.varint(int64(len(k)))
			item.raw([]byte(k))
			item.varint(int64(len(v)))
			item.raw([]byte(v))
		}
		recBuf.varint(int64(len(item.b)))
		recBuf.raw(item.b)
	}

	payload := recBuf.b
	var attrs uint16
	switch mode {
	case 1:
		var gz bytes.Buffer
		zw := gzip.NewWriter(&gz)
		_, _ = zw.Write(payload)
		_ = zw.Close()
		payload = gz.Bytes()
		attrs = 1
	case 2: // xerial snappy
		var out bytes.Buffer
		out.Write([]byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0x00})
		_ = binary.Write(&out, binary.BigEndian, uint32(1))
		_ = binary.Write(&out, binary.BigEndian, uint32(1))
		blk := snappy.Encode(nil, payload)
		_ = binary.Write(&out, binary.BigEndian, int32(len(blk)))
		out.Write(blk)
		payload = out.Bytes()
		attrs = 2
	case 20: // raw snappy
		payload = snappy.Encode(nil, payload)
		attrs = 2
	case 3: // lz4
		var buf bytes.Buffer
		lw := lz4.NewWriter(&buf)
		_, _ = lw.Write(payload)
		_ = lw.Close()
		payload = buf.Bytes()
		attrs = 3
	case 4: // zstd
		enc, _ := zstd.NewWriter(nil)
		payload = enc.EncodeAll(payload, nil)
		_ = enc.Close()
		attrs = 4
	}

	out := make([]byte, 61+len(payload))
	binary.BigEndian.PutUint64(out[0:8], 0)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(out)-12))
	binary.BigEndian.PutUint32(out[12:16], 0)
	out[16] = 2 // magic v2
	binary.BigEndian.PutUint16(out[21:23], attrs)
	binary.BigEndian.PutUint32(out[23:27], uint32(len(recs)-1))
	binary.BigEndian.PutUint64(out[27:35], uint64(baseTS))
	binary.BigEndian.PutUint64(out[35:43], uint64(maxTS))
	binary.BigEndian.PutUint64(out[43:51], ^uint64(0))
	binary.BigEndian.PutUint16(out[51:53], 0xFFFF)
	binary.BigEndian.PutUint32(out[53:57], 0xFFFFFFFF)
	binary.BigEndian.PutUint32(out[57:61], uint32(len(recs)))
	copy(out[61:], payload)

	crc := crc32.Checksum(out[21:], kafkaCRC32C)
	binary.BigEndian.PutUint32(out[17:21], crc)
	return out
}

func decodeKafkaBatchV2(data []byte) ([]kafkaRec, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var out []kafkaRec
	pos := 0
	for pos < len(data) {
		batchLen := int(binary.BigEndian.Uint32(data[pos+8 : pos+12]))
		frame := data[pos : pos+12+batchLen]
		pos += 12 + batchLen
		baseOffset := int64(binary.BigEndian.Uint64(frame[0:8]))
		baseTS := int64(binary.BigEndian.Uint64(frame[27:35]))
		recCount := int(binary.BigEndian.Uint32(frame[57:61]))
		r := &kReader{b: frame[61:]}
		for i := 0; i < recCount; i++ {
			recLen := int(r.varint())
			rr := &kReader{b: r.raw(recLen)}
			_ = rr.i8()
			tsDelta := rr.varint()
			offDelta := rr.varint()
			var key, val []byte
			if kLen := int(rr.varint()); kLen >= 0 {
				key = append([]byte(nil), rr.raw(kLen)...)
			}
			if vLen := int(rr.varint()); vLen >= 0 {
				val = append([]byte(nil), rr.raw(vLen)...)
			}
			hCnt := int(rr.varint())
			var hdrs map[string]string
			if hCnt > 0 {
				hdrs = make(map[string]string, hCnt)
				for h := 0; h < hCnt; h++ {
					hk := string(rr.raw(int(rr.varint())))
					hvLen := int(rr.varint())
					var hv string
					if hvLen >= 0 {
						hv = string(rr.raw(hvLen))
					}
					hdrs[hk] = hv
				}
			}
			out = append(out, kafkaRec{
				offset:  baseOffset + offDelta,
				ts:      baseTS + tsDelta,
				key:     key,
				val:     val,
				headers: hdrs,
			})
		}
	}
	return out, nil
}

type kafkaWireClient struct {
	t      *testing.T
	conn   net.Conn
	corrID int32
}

func dialKafkaErr(addr string) (*kafkaWireClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial kafka %s: %w", addr, err)
	}
	return &kafkaWireClient{conn: conn}, nil
}

func dialKafka(t *testing.T, addr string) *kafkaWireClient {
	t.Helper()
	cli, err := dialKafkaErr(addr)
	if err != nil {
		t.Fatal(err)
	}
	cli.t = t
	return cli
}

func (c *kafkaWireClient) close() { _ = c.conn.Close() }

func (c *kafkaWireClient) callErr(apiKey, apiVer int16, flex bool, clientID string, body []byte) (*kReader, error) {
	c.corrID++
	corr := c.corrID

	var hdr kBuf
	hdr.i16(apiKey)
	hdr.i16(apiVer)
	hdr.i32(corr)
	hdr.nullStr(&clientID)
	if flex {
		hdr.u8(0) // RequestHeader v2 TAG_BUFFER
	}
	hdr.raw(body)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(hdr.b)))
	_ = c.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(lenBuf[:]); err != nil {
		return nil, fmt.Errorf("kafka write len: %w", err)
	}
	if _, err := c.conn.Write(hdr.b); err != nil {
		return nil, fmt.Errorf("kafka write body: %w", err)
	}
	if _, err := io.ReadFull(c.conn, lenBuf[:]); err != nil {
		return nil, fmt.Errorf("kafka read resp len: %w", err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
	if _, err := io.ReadFull(c.conn, resp); err != nil {
		return nil, fmt.Errorf("kafka read resp body: %w", err)
	}
	gotCorr := int32(binary.BigEndian.Uint32(resp[0:4]))
	if gotCorr != corr {
		return nil, fmt.Errorf("kafka correlation mismatch: got %d want %d", gotCorr, corr)
	}
	r := &kReader{b: resp[4:]}
	// ResponseHeader v1 has TAG_BUFFER for flexible responses EXCEPT ApiVersions (KIP-482).
	if flex && apiKey != kAPIApiVersions {
		r.skipTags()
	}
	return r, nil
}

func (c *kafkaWireClient) call(apiKey, apiVer int16, flex bool, clientID string, body []byte) *kReader {
	c.t.Helper()
	r, err := c.callErr(apiKey, apiVer, flex, clientID, body)
	if err != nil {
		c.t.Fatal(err)
	}
	return r
}

func (c *kafkaWireClient) produceV9Err(topic string, partition int32, batch []byte) (int64, error) {
	var pw kBuf
	pw.cNullStr(nil)
	pw.i16(1)
	pw.i32(5000)
	pw.arrLen(true, 1)
	pw.cstr(topic)
	pw.arrLen(true, 1)
	pw.i32(partition)
	pw.cBytes(batch)
	pw.u8(0)
	pw.u8(0)
	pw.u8(0)

	r, err := c.callErr(kAPIProduce, 9, true, "smoke-prod", pw.b)
	if err != nil {
		return 0, err
	}
	_ = r.arrLen(true)
	_ = r.cstr()
	_ = r.arrLen(true)
	_ = r.i32()
	code := r.i16()
	baseOff := r.i64()
	if code != 0 {
		return 0, fmt.Errorf("Produce(%s/%d) error code=%d", topic, partition, code)
	}
	return baseOff, nil
}

func (c *kafkaWireClient) produceV9(topic string, partition int32, batch []byte) int64 {
	c.t.Helper()
	baseOff, err := c.produceV9Err(topic, partition, batch)
	if err != nil {
		c.t.Fatal(err)
	}
	return baseOff
}

func (c *kafkaWireClient) fetchV11(topic string, partition int32, offset int64, maxWaitMs, minBytes int32) (int64, []kafkaRec) {
	c.t.Helper()
	var fw kBuf
	fw.i32(-1)
	fw.i32(maxWaitMs)
	fw.i32(minBytes)
	fw.i32(1024 * 1024)
	fw.i8(0)
	fw.i32(0)
	fw.i32(-1)
	fw.arrLen(false, 1)
	fw.str(topic)
	fw.arrLen(false, 1)
	fw.i32(partition)
	fw.i32(-1)
	fw.i64(offset)
	fw.i64(0)
	fw.i32(512 * 1024)
	fw.arrLen(false, 0)
	fw.str("")

	r := c.call(kAPIFetch, 11, false, "smoke-cons", fw.b)
	_ = r.i32() // throttle
	topErr := r.i16()
	_ = r.i32() // session_id
	if topErr != 0 {
		c.t.Fatalf("Fetch v11 topErr=%d", topErr)
	}
	_ = r.arrLen(false)
	_ = r.str()
	_ = r.arrLen(false)
	_ = r.i32()
	pErr := r.i16()
	hwm := r.i64()
	_ = r.i64() // lso
	_ = r.i64() // log_start
	_ = r.arrLen(false)
	_ = r.i32() // preferred_read_replica
	rawBatch := r.bytes()
	if pErr != 0 {
		c.t.Fatalf("Fetch v11 partition err=%d", pErr)
	}
	recs, err := decodeKafkaBatchV2(rawBatch)
	if err != nil {
		c.t.Fatalf("decode fetched batch: %v", err)
	}
	return hwm, recs
}

func (c *kafkaWireClient) offsetFetchV7(groupID string) map[string]struct {
	offset int64
	meta   string
} {
	c.t.Helper()
	var w kBuf
	w.cstr(groupID)
	w.arrLen(true, -1) // null = all topics
	w.bool(false)
	w.u8(0)
	r := c.call(kAPIOffsetFetch, 7, true, "smoke-cons", w.b)
	_ = r.i32() // throttle
	tCnt := r.arrLen(true)
	out := make(map[string]struct {
		offset int64
		meta   string
	})
	for i := 0; i < tCnt; i++ {
		tName := r.cstr()
		pCnt := r.arrLen(true)
		for j := 0; j < pCnt; j++ {
			pIdx := r.i32()
			off := r.i64()
			_ = r.i32() // leader_epoch
			meta, _ := r.cNullStr()
			pErr := r.i16()
			r.skipTags()
			if pErr != 0 {
				c.t.Fatalf("OffsetFetch %s/%d err=%d", tName, pIdx, pErr)
			}
			out[fmt.Sprintf("%s/%d", tName, pIdx)] = struct {
				offset int64
				meta   string
			}{offset: off, meta: meta}
		}
		r.skipTags()
	}
	return out
}

func TestSmokeKafka(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "kafka", map[string]any{
		"num_partitions":     2,
		"auto_create_topics": true,
		"retention_mb":       64,
		"fsync":              "always",
	})

	t.Run("protocol/api_versions_topics_metadata", func(t *testing.T) {
		cli := dialKafka(t, addr)
		defer cli.close()

		// ApiVersions v3
		var av kBuf
		av.cstr("midbox-smoke")
		av.cstr("1.0")
		av.u8(0)
		r := cli.call(kAPIApiVersions, 3, true, "smoke", av.b)
		if code := r.i16(); code != 0 {
			t.Fatalf("ApiVersions v3 code=%d", code)
		}
		if n := r.arrLen(true); n < 10 {
			t.Fatalf("ApiVersions v3 expected >=10 APIs, got %d", n)
		}

		// CreateTopics v5
		var ct kBuf
		ct.arrLen(true, 1)
		ct.cstr("smoke-orders")
		ct.i32(2)
		ct.i16(1)
		ct.arrLen(true, 0)
		ct.arrLen(true, 0)
		ct.u8(0)
		ct.i32(5000)
		ct.bool(false)
		ct.u8(0)
		cr := cli.call(kAPICreateTopics, 5, true, "smoke-admin", ct.b)
		_ = cr.i32() // throttle
		if cr.arrLen(true) != 1 {
			t.Fatalf("CreateTopics expected 1 topic")
		}
		name := cr.cstr()
		code := cr.i16()
		_, _ = cr.cNullStr()
		parts := cr.i32()
		if name != "smoke-orders" || code != 0 || parts != 2 {
			t.Fatalf("CreateTopics unexpected: name=%s code=%d parts=%d", name, code, parts)
		}

		// Metadata v9
		var md kBuf
		md.arrLen(true, 1)
		md.cstr("smoke-orders")
		md.u8(0)
		md.bool(false)
		md.bool(false)
		md.bool(false)
		md.u8(0)
		mr := cli.call(kAPIMetadata, 9, true, "smoke", md.b)
		_ = mr.i32() // throttle
		if mr.arrLen(true) != 1 {
			t.Fatalf("Metadata expected 1 broker")
		}
		nodeID := mr.i32()
		host := mr.cstr()
		port := mr.i32()
		_, _ = mr.cNullStr()
		mr.skipTags()
		if nodeID != 1 || host != "127.0.0.1" || int(port) != env.ports["kafka"] {
			t.Fatalf("Metadata broker mismatch: id=%d host=%s port=%d", nodeID, host, port)
		}
		_, _ = mr.cNullStr() // cluster_id
		_ = mr.i32()         // controller_id
		if mr.arrLen(true) != 1 {
			t.Fatalf("Metadata expected 1 topic")
		}
		if tCode := mr.i16(); tCode != 0 {
			t.Fatalf("Metadata topic err=%d", tCode)
		}
		if tName := mr.cstr(); tName != "smoke-orders" {
			t.Fatalf("Metadata topic name=%q", tName)
		}
		_ = mr.bool()
		if pCnt := mr.arrLen(true); pCnt != 2 {
			t.Fatalf("Metadata expected 2 partitions, got %d", pCnt)
		}
	})

	t.Run("protocol/produce_fetch_gzip_minbytes0_longpoll_offsets", func(t *testing.T) {
		cli := dialKafka(t, addr)
		defer cli.close()

		now := time.Now().UnixMilli()
		bPlain := buildKafkaBatchV2([]kafkaRec{
			{ts: now, key: []byte("ord-1"), val: []byte(`{"step":"created"}`), headers: map[string]string{"src": "smoke"}},
			{ts: now + 5, key: []byte("ord-2"), val: []byte(`{"step":"paid"}`)},
		}, false)
		bGzip := buildKafkaBatchV2([]kafkaRec{
			{ts: now + 10, key: []byte("ord-3"), val: []byte("gzip-compressed-smoke-record-payload")},
		}, true)

		if off := cli.produceV9("smoke-orders", 0, bPlain); off != 0 {
			t.Fatalf("plain produce baseOffset=%d want 0", off)
		}
		if off := cli.produceV9("smoke-orders", 0, bGzip); off != 2 {
			t.Fatalf("gzip produce baseOffset=%d want 2", off)
		}

		// Fetch all 3 records
		hwm, recs := cli.fetchV11("smoke-orders", 0, 0, 500, 1)
		if hwm != 3 || len(recs) != 3 {
			t.Fatalf("Fetch v11 unexpected: hwm=%d len=%d", hwm, len(recs))
		}
		if string(recs[0].key) != "ord-1" || recs[0].headers["src"] != "smoke" || string(recs[2].val) != "gzip-compressed-smoke-record-payload" {
			t.Fatalf("fetched records mismatch: %+v", recs)
		}

		// Fetch with min_bytes=0 at LEO returns immediately even with large max_wait_ms
		t0 := time.Now()
		hwm0, recs0 := cli.fetchV11("smoke-orders", 0, 3, 2500, 0)
		if elapsed := time.Since(t0); elapsed > 500*time.Millisecond {
			t.Fatalf("Fetch min_bytes=0 blocked for %v", elapsed)
		}
		if hwm0 != 3 || len(recs0) != 0 {
			t.Fatalf("Fetch min_bytes=0 unexpected: hwm=%d len=%d", hwm0, len(recs0))
		}

		// Long-poll wake-on-append via second real TCP producer
		prodErrCh := make(chan error, 1)
		go func() {
			time.Sleep(50 * time.Millisecond)
			pCli, err := dialKafkaErr(addr)
			if err != nil {
				prodErrCh <- err
				return
			}
			defer pCli.close()
			_, err = pCli.produceV9Err("smoke-orders", 0, buildKafkaBatchV2([]kafkaRec{
				{ts: time.Now().UnixMilli(), key: []byte("ord-4"), val: []byte("wake-on-append")},
			}, false))
			prodErrCh <- err
		}()
		var prodErr error
		prodDrained := false
		defer func() {
			if !prodDrained {
				<-prodErrCh
			}
		}()

		tStart := time.Now()
		hwmWake, wakeRecs := cli.fetchV11("smoke-orders", 0, 3, 2500, 1)
		prodErr = <-prodErrCh
		prodDrained = true
		if prodErr != nil {
			t.Fatalf("background producer failed: %v", prodErr)
		}
		if elapsed := time.Since(tStart); elapsed > 1200*time.Millisecond {
			t.Fatalf("long-poll took %v; wake-on-append failed", elapsed)
		}
		if hwmWake != 4 || len(wakeRecs) != 1 || string(wakeRecs[0].val) != "wake-on-append" {
			t.Fatalf("long-poll result unexpected: hwm=%d recs=%+v", hwmWake, wakeRecs)
		}

		// ListOffsets v5: earliest (-2) == 0, latest (-1) == 4
		checkLO := func(ts, want int64) {
			var lw kBuf
			lw.i32(-1)
			lw.i8(0)
			lw.arrLen(false, 1)
			lw.str("smoke-orders")
			lw.arrLen(false, 1)
			lw.i32(0)
			lw.i32(-1)
			lw.i64(ts)
			lr := cli.call(kAPIListOffsets, 5, false, "smoke", lw.b)
			_ = lr.i32() // throttle
			_ = lr.arrLen(false)
			_ = lr.str()
			_ = lr.arrLen(false)
			_ = lr.i32()
			code := lr.i16()
			_ = lr.i64() // ts
			off := lr.i64()
			if code != 0 || off != want {
				t.Fatalf("ListOffsets(ts=%d) code=%d off=%d want=%d", ts, code, off, want)
			}
		}
		checkLO(-2, 0)
		checkLO(-1, 4)
	})

	t.Run("protocol/consumer_group_and_delete_topic", func(t *testing.T) {
		cli := dialKafka(t, addr)
		defer cli.close()

		// FindCoordinator v3
		var fc kBuf
		fc.cstr("smoke-group")
		fc.i8(0)
		fc.u8(0)
		fcr := cli.call(kAPIFindCoordinator, 3, true, "smoke-w1", fc.b)
		_ = fcr.i32()
		if code := fcr.i16(); code != 0 {
			t.Fatalf("FindCoordinator code=%d", code)
		}
		_, _ = fcr.cNullStr()
		if node := fcr.i32(); node != 1 {
			t.Fatalf("FindCoordinator node=%d want 1", node)
		}

		// JoinGroup v7
		var jg kBuf
		jg.cstr("smoke-group")
		jg.i32(30000)
		jg.i32(30000)
		jg.cstr("")
		jg.cNullStr(nil)
		jg.cstr("consumer")
		jg.arrLen(true, 1)
		jg.cstr("range")
		jg.cBytes([]byte("sub-meta"))
		jg.u8(0)
		jg.u8(0)
		jgr := cli.call(kAPIJoinGroup, 7, true, "smoke-w1", jg.b)
		_ = jgr.i32()
		if code := jgr.i16(); code != 0 {
			t.Fatalf("JoinGroup code=%d", code)
		}
		genID := jgr.i32()
		_, _ = jgr.cNullStr()
		_, _ = jgr.cNullStr()
		leaderID := jgr.cstr()
		memberID := jgr.cstr()
		if genID != 1 || leaderID != memberID || memberID == "" {
			t.Fatalf("JoinGroup unexpected: gen=%d leader=%q member=%q", genID, leaderID, memberID)
		}

		// SyncGroup v5
		protoType := "consumer"
		protoName := "range"
		var sg kBuf
		sg.cstr("smoke-group")
		sg.i32(genID)
		sg.cstr(memberID)
		sg.cNullStr(nil)
		sg.cNullStr(&protoType)
		sg.cNullStr(&protoName)
		sg.arrLen(true, 1)
		sg.cstr(memberID)
		sg.cBytes([]byte("assign-p0"))
		sg.u8(0)
		sg.u8(0)
		sgr := cli.call(kAPISyncGroup, 5, true, "smoke-w1", sg.b)
		_ = sgr.i32()
		if code := sgr.i16(); code != 0 {
			t.Fatalf("SyncGroup code=%d", code)
		}
		_, _ = sgr.cNullStr()
		_, _ = sgr.cNullStr()
		if assign := string(sgr.cBytes()); assign != "assign-p0" {
			t.Fatalf("SyncGroup assignment=%q", assign)
		}

		// Heartbeat v4
		var hb kBuf
		hb.cstr("smoke-group")
		hb.i32(genID)
		hb.cstr(memberID)
		hb.cNullStr(nil)
		hb.u8(0)
		hbr := cli.call(kAPIHeartbeat, 4, true, "smoke-w1", hb.b)
		_ = hbr.i32()
		if code := hbr.i16(); code != 0 {
			t.Fatalf("Heartbeat code=%d", code)
		}

		// OffsetCommit v8
		metaStr := "smoke-ckpt"
		var oc kBuf
		oc.cstr("smoke-group")
		oc.i32(genID)
		oc.cstr(memberID)
		oc.cNullStr(nil)
		oc.arrLen(true, 1)
		oc.cstr("smoke-orders")
		oc.arrLen(true, 1)
		oc.i32(0)
		oc.i64(2)
		oc.i32(-1)
		oc.cNullStr(&metaStr)
		oc.u8(0)
		oc.u8(0)
		oc.u8(0)
		ocr := cli.call(kAPIOffsetCommit, 8, true, "smoke-w1", oc.b)
		_ = ocr.i32()
		_ = ocr.arrLen(true)
		_ = ocr.cstr()
		_ = ocr.arrLen(true)
		_ = ocr.i32()
		if code := ocr.i16(); code != 0 {
			t.Fatalf("OffsetCommit code=%d", code)
		}

		// OffsetFetch v7
		offs := cli.offsetFetchV7("smoke-group")
		got, ok := offs["smoke-orders/0"]
		if !ok || got.offset != 2 || got.meta != "smoke-ckpt" {
			t.Fatalf("OffsetFetch unexpected: %+v", offs)
		}

		// LeaveGroup v4
		var lv kBuf
		lv.cstr("smoke-group")
		lv.arrLen(true, 1)
		lv.cstr(memberID)
		lv.cNullStr(nil)
		lv.u8(0)
		lv.u8(0)
		lvr := cli.call(kAPILeaveGroup, 4, true, "smoke-w1", lv.b)
		_ = lvr.i32()
		if code := lvr.i16(); code != 0 {
			t.Fatalf("LeaveGroup code=%d", code)
		}

		// Create & DeleteTopics v5
		var ct kBuf
		ct.arrLen(true, 1)
		ct.cstr("smoke-temp")
		ct.i32(1)
		ct.i16(1)
		ct.arrLen(true, 0)
		ct.arrLen(true, 0)
		ct.u8(0)
		ct.i32(5000)
		ct.bool(false)
		ct.u8(0)
		ctr := cli.call(kAPICreateTopics, 5, true, "smoke-admin", ct.b)
		_ = ctr.i32() // throttle
		if ctr.arrLen(true) != 1 {
			t.Fatalf("CreateTopics(smoke-temp) expected 1 entry")
		}
		ctName := ctr.cstr()
		ctCode := ctr.i16()
		if ctName != "smoke-temp" || ctCode != 0 {
			t.Fatalf("CreateTopics(smoke-temp) unexpected: name=%s code=%d", ctName, ctCode)
		}

		var dt kBuf
		dt.arrLen(true, 1)
		dt.cstr("smoke-temp")
		dt.i32(5000)
		dt.u8(0)
		dtr := cli.call(kAPIDeleteTopics, 5, true, "smoke-admin", dt.b)
		_ = dtr.i32()
		if dtr.arrLen(true) != 1 {
			t.Fatalf("DeleteTopics expected 1 entry")
		}
		dName := dtr.cstr()
		dCode := dtr.i16()
		if dName != "smoke-temp" || dCode != 0 {
			t.Fatalf("DeleteTopics unexpected: name=%s code=%d", dName, dCode)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "kafka", "seed_demo", nil)
		if seed["status"] != "seeded" || int(seed["seeded_messages"].(float64)) < 4 {
			t.Fatalf("kafka seed_demo unexpected: %+v", seed)
		}

		topics := env.inspect(t, "kafka", "topics", nil)
		if int(topics["total_topics"].(float64)) < 4 {
			t.Fatalf("kafka topics unexpected: %+v", topics)
		}

		prod := env.inspect(t, "kafka", "produce", map[string]any{
			"topic":     "smoke-orders",
			"partition": 1,
			"key":       "insp-k",
			"value":     `{"from":"inspector"}`,
		})
		if int(prod["offset"].(float64)) != 0 {
			t.Fatalf("kafka inspector produce unexpected: %+v", prod)
		}

		msgs := env.inspect(t, "kafka", "messages", map[string]any{
			"topic":     "smoke-orders",
			"partition": 1,
			"seek":      "earliest",
			"limit":     10,
		})
		arr := msgs["messages"].([]any)
		if len(arr) != 1 || arr[0].(map[string]any)["key"] != "insp-k" {
			t.Fatalf("kafka inspector messages unexpected: %+v", msgs)
		}

		groups := env.inspect(t, "kafka", "groups", nil)
		if int(groups["total"].(float64)) < 2 {
			t.Fatalf("kafka inspector groups unexpected: %+v", groups)
		}
	})

	t.Run("protocol/codecs_and_admin_apis", func(t *testing.T) {
		cli := dialKafka(t, addr)
		defer cli.close()

		// 1. DescribeCluster v1 (flex >= 0)
		var dc kBuf
		dc.bool(false) // include_cluster_authorized_operations
		dc.i8(1)       // endpoint_type = brokers
		dc.u8(0)
		dcr := cli.call(kAPIDescribeCluster, 1, true, "smoke-admin", dc.b)
		_ = dcr.i32() // throttle
		if code := dcr.i16(); code != 0 {
			t.Fatalf("DescribeCluster v1 code=%d", code)
		}
		_, _ = dcr.cNullStr()
		_ = dcr.i8() // endpoint_type
		clusterID := dcr.cstr()
		controllerID := dcr.i32()
		bCnt := dcr.arrLen(true)
		if clusterID != "midbox-kafka-cluster" || controllerID != 1 || bCnt != 1 {
			t.Fatalf("DescribeCluster unexpected: cluster=%q controller=%d brokers=%d", clusterID, controllerID, bCnt)
		}

		// 2. CreateTopics v5 with retention.ms config
		retVal := "300000"
		var ct kBuf
		ct.arrLen(true, 1)
		ct.cstr("smoke-admin-topic")
		ct.i32(1)
		ct.i16(1)
		ct.arrLen(true, 0)
		ct.arrLen(true, 1)
		ct.cstr("retention.ms")
		ct.cNullStr(&retVal)
		ct.u8(0)
		ct.u8(0)
		ct.i32(5000)
		ct.bool(false)
		ct.u8(0)
		ctr := cli.call(kAPICreateTopics, 5, true, "smoke-admin", ct.b)
		_ = ctr.i32()
		_ = ctr.arrLen(true)
		_ = ctr.cstr()
		if code := ctr.i16(); code != 0 {
			t.Fatalf("CreateTopics(smoke-admin-topic) code=%d", code)
		}

		// 3. Produce + Fetch with Snappy (xerial & raw), LZ4, and Zstd
		now := time.Now().UnixMilli()
		codecCases := []struct {
			label string
			mode  int
		}{
			{"snappy-xerial", 2},
			{"snappy-raw", 20},
			{"lz4", 3},
			{"zstd", 4},
		}
		for i, cc := range codecCases {
			batch := buildKafkaBatchV2Codec([]kafkaRec{
				{ts: now + int64(i), key: []byte(cc.label), val: []byte("smoke-codec-" + cc.label)},
			}, cc.mode)
			if off := cli.produceV9("smoke-admin-topic", 0, batch); off != int64(i) {
				t.Fatalf("produce %s off=%d want %d", cc.label, off, i)
			}
		}
		hwm, recs := cli.fetchV11("smoke-admin-topic", 0, 0, 500, 1)
		if hwm != 4 || len(recs) != 4 {
			t.Fatalf("fetch compressed records: hwm=%d len=%d", hwm, len(recs))
		}
		for i, cc := range codecCases {
			if string(recs[i].key) != cc.label || string(recs[i].val) != "smoke-codec-"+cc.label {
				t.Fatalf("codec rec[%d] mismatch: got (%q,%q)", i, recs[i].key, recs[i].val)
			}
		}

		// 4. CreatePartitions v3: grow 1 -> 3 and reject shrinking to 1
		var cp kBuf
		cp.arrLen(true, 1)
		cp.cstr("smoke-admin-topic")
		cp.i32(3)
		cp.arrLen(true, -1)
		cp.u8(0)
		cp.i32(5000)
		cp.bool(false)
		cp.u8(0)
		cpr := cli.call(kAPICreatePartitions, 3, true, "smoke-admin", cp.b)
		_ = cpr.i32()
		_ = cpr.arrLen(true)
		_ = cpr.cstr()
		if code := cpr.i16(); code != 0 {
			t.Fatalf("CreatePartitions grow code=%d", code)
		}

		var cpShrink kBuf
		cpShrink.arrLen(true, 1)
		cpShrink.cstr("smoke-admin-topic")
		cpShrink.i32(1)
		cpShrink.arrLen(true, -1)
		cpShrink.u8(0)
		cpShrink.i32(5000)
		cpShrink.bool(false)
		cpShrink.u8(0)
		cpsr := cli.call(kAPICreatePartitions, 3, true, "smoke-admin", cpShrink.b)
		_ = cpsr.i32()
		_ = cpsr.arrLen(true)
		_ = cpsr.cstr()
		if code := cpsr.i16(); code != 37 {
			t.Fatalf("CreatePartitions shrink code=%d want 37 (INVALID_PARTITIONS)", code)
		}

		// 5. AlterConfigs v2 + IncrementalAlterConfigs v1 + DescribeConfigs v4
		newRet := "180000"
		var ac kBuf
		ac.arrLen(true, 1)
		ac.i8(2) // TOPIC
		ac.cstr("smoke-admin-topic")
		ac.arrLen(true, 1)
		ac.cstr("retention.ms")
		ac.cNullStr(&newRet)
		ac.u8(0)
		ac.u8(0)
		ac.bool(false)
		ac.u8(0)
		acr := cli.call(kAPIAlterConfigs, 2, true, "smoke-admin", ac.b)
		_ = acr.i32()
		_ = acr.arrLen(true)
		if code := acr.i16(); code != 0 {
			t.Fatalf("AlterConfigs v2 code=%d", code)
		}

		incRet := "90000"
		var iac kBuf
		iac.arrLen(true, 1)
		iac.i8(2)
		iac.cstr("smoke-admin-topic")
		iac.arrLen(true, 1)
		iac.cstr("retention.ms")
		iac.i8(0) // SET
		iac.cNullStr(&incRet)
		iac.u8(0)
		iac.u8(0)
		iac.bool(false)
		iac.u8(0)
		iacr := cli.call(kAPIIncrementalAlterConfigs, 1, true, "smoke-admin", iac.b)
		_ = iacr.i32()
		_ = iacr.arrLen(true)
		if code := iacr.i16(); code != 0 {
			t.Fatalf("IncrementalAlterConfigs v1 code=%d", code)
		}

		var dcfg kBuf
		dcfg.arrLen(true, 1)
		dcfg.i8(2)
		dcfg.cstr("smoke-admin-topic")
		dcfg.arrLen(true, 1)
		dcfg.cstr("retention.ms")
		dcfg.u8(0)
		dcfg.bool(false)
		dcfg.bool(false)
		dcfg.u8(0)
		dcfgr := cli.call(kAPIDescribeConfigs, 4, true, "smoke-admin", dcfg.b)
		_ = dcfgr.i32()
		_ = dcfgr.arrLen(true)
		if code := dcfgr.i16(); code != 0 {
			t.Fatalf("DescribeConfigs v4 code=%d", code)
		}
		_, _ = dcfgr.cNullStr()
		_ = dcfgr.i8()
		_ = dcfgr.cstr()
		if n := dcfgr.arrLen(true); n != 1 {
			t.Fatalf("DescribeConfigs expected 1 entry, got %d", n)
		}
		cName := dcfgr.cstr()
		cVal, _ := dcfgr.cNullStr()
		if cName != "retention.ms" || cVal != "90000" {
			t.Fatalf("DescribeConfigs got %s=%s want retention.ms=90000", cName, cVal)
		}

		// 6. DeleteRecords v2: trim offset < 2 and reject offset > LEO
		var dr kBuf
		dr.arrLen(true, 1)
		dr.cstr("smoke-admin-topic")
		dr.arrLen(true, 1)
		dr.i32(0)
		dr.i64(2)
		dr.u8(0)
		dr.u8(0)
		dr.i32(5000)
		dr.u8(0)
		drr := cli.call(kAPIDeleteRecords, 2, true, "smoke-admin", dr.b)
		_ = drr.i32()
		_ = drr.arrLen(true)
		_ = drr.cstr()
		_ = drr.arrLen(true)
		_ = drr.i32()
		lwm := drr.i64()
		if code := drr.i16(); code != 0 || lwm != 2 {
			t.Fatalf("DeleteRecords(2) code=%d lwm=%d", code, lwm)
		}
		_, remRecs := cli.fetchV11("smoke-admin-topic", 0, 2, 500, 1)
		if len(remRecs) != 2 || remRecs[0].offset != 2 {
			t.Fatalf("Fetch after DeleteRecords unexpected: len=%d", len(remRecs))
		}

		// 7. DeleteGroups v2: create empty group via OffsetCommit, delete it, verify second delete returns 69
		var oc kBuf
		oc.cstr("smoke-del-group")
		oc.i32(-1)
		oc.cstr("")
		oc.cNullStr(nil)
		oc.arrLen(true, 1)
		oc.cstr("smoke-admin-topic")
		oc.arrLen(true, 1)
		oc.i32(0)
		oc.i64(2)
		oc.i32(-1)
		oc.cNullStr(nil)
		oc.u8(0)
		oc.u8(0)
		oc.u8(0)
		_ = cli.call(kAPIOffsetCommit, 8, true, "smoke-admin", oc.b)

		var dg kBuf
		dg.arrLen(true, 1)
		dg.cstr("smoke-del-group")
		dg.u8(0)
		dgr := cli.call(kAPIDeleteGroups, 2, true, "smoke-admin", dg.b)
		_ = dgr.i32()
		_ = dgr.arrLen(true)
		_ = dgr.cstr()
		if code := dgr.i16(); code != 0 {
			t.Fatalf("DeleteGroups(smoke-del-group) code=%d want 0", code)
		}

		dgr2 := cli.call(kAPIDeleteGroups, 2, true, "smoke-admin", dg.b)
		_ = dgr2.i32()
		_ = dgr2.arrLen(true)
		_ = dgr2.cstr()
		if code := dgr2.i16(); code != 69 {
			t.Fatalf("DeleteGroups second call code=%d want 69 (GROUP_ID_NOT_FOUND)", code)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		addr = env.restartService(t, "kafka")

		cli := dialKafka(t, addr)
		defer cli.close()

		hwm, recs := cli.fetchV11("smoke-orders", 0, 0, 500, 1)
		if hwm != 4 || len(recs) != 4 || string(recs[3].val) != "wake-on-append" {
			t.Fatalf("segmented log lost across restart: hwm=%d len=%d", hwm, len(recs))
		}

		offs := cli.offsetFetchV7("smoke-group")
		got, ok := offs["smoke-orders/0"]
		if !ok || got.offset != 2 || got.meta != "smoke-ckpt" {
			t.Fatalf("committed offsets lost across restart: %+v", offs)
		}
	})
}
