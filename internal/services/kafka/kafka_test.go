package kafka

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

func startTestBroker(t testing.TB, dataDir string, opts map[string]any) *Service {
	t.Helper()
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "test",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dataDir,
		Options: opts,
	})
	if err != nil {
		t.Fatalf("start kafka service: %v", err)
	}
	return svc
}

// wireClient is a minimal raw TCP Kafka wire client used to test real wire protocol compatibility.
type wireClient struct {
	conn   net.Conn
	corrID int32
}

func dialWire(t testing.TB, addr string) *wireClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &wireClient{conn: conn}
}

func (c *wireClient) close() {
	_ = c.conn.Close()
}

func (c *wireClient) roundTrip(t testing.TB, apiKey, apiVersion int16, clientID string, body []byte) []byte {
	t.Helper()
	c.corrID++
	corr := c.corrID
	flex := isFlexibleRequest(apiKey, apiVersion)

	w := newWireWriter(32 + len(body))
	w.writeInt16(apiKey)
	w.writeInt16(apiVersion)
	w.writeInt32(corr)
	w.writeNullableString(strPtr(clientID))
	if flex {
		w.writeByte(0) // RequestHeader v2 TAG_BUFFER
	}
	w.writeRaw(body)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(w.bytes())))
	if _, err := c.conn.Write(lenBuf[:]); err != nil {
		t.Fatalf("write length: %v", err)
	}
	if _, err := c.conn.Write(w.bytes()); err != nil {
		t.Fatalf("write request: %v", err)
	}

	if _, err := io.ReadFull(c.conn, lenBuf[:]); err != nil {
		t.Fatalf("read response length: %v", err)
	}
	respLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	resp := make([]byte, respLen)
	if _, err := io.ReadFull(c.conn, resp); err != nil {
		t.Fatalf("read response body: %v", err)
	}
	gotCorr := int32(binary.BigEndian.Uint32(resp[0:4]))
	if gotCorr != corr {
		t.Fatalf("correlation id mismatch: got %d want %d", gotCorr, corr)
	}
	return resp[4:]
}

func TestServiceMeta(t *testing.T) {
	svc := New()
	meta := svc.Meta()
	if meta.Type != "kafka" || meta.DisplayName != "Kafka" || meta.Category != "queue" ||
		meta.DefaultPort != 9092 || meta.Workbench != "stream" {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if len(meta.Options) != 5 {
		t.Fatalf("expected 5 options, got %d", len(meta.Options))
	}
}

func TestWireApiVersions(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// ApiVersions v3 (flexible request, ResponseHeader v0!)
	bw := newWireWriter(64)
	bw.writeCompactString("midbox-test")
	bw.writeCompactString("1.0.0")
	bw.writeByte(0)
	resp := cli.roundTrip(t, APIApiVersions, 3, "test-client", bw.bytes())

	r := newWireReader(resp)
	code, err := r.readInt16()
	if err != nil || code != ErrNone {
		t.Fatalf("ApiVersions v3 error_code=%d err=%v", code, err)
	}
	n, err := r.readArrayLen(true)
	if err != nil || n != len(supportedAPIs) {
		t.Fatalf("ApiVersions v3 count=%d want=%d err=%v", n, len(supportedAPIs), err)
	}
	for i := 0; i < n; i++ {
		_, _ = r.readInt16()
		_, _ = r.readInt16()
		_, _ = r.readInt16()
		if err := r.skipTaggedFields(); err != nil {
			t.Fatalf("api entry tags: %v", err)
		}
	}
	throttle, err := r.readInt32()
	if err != nil || throttle != 0 {
		t.Fatalf("throttle=%d err=%v", throttle, err)
	}
	if err := r.skipTaggedFields(); err != nil {
		t.Fatalf("root tags: %v", err)
	}

	// Unsupported ApiVersions v99 should gracefully downgrade with UNSUPPORTED_VERSION (35).
	respOld := cli.roundTrip(t, APIApiVersions, 99, "future-client", nil)
	rOld := newWireReader(respOld)
	codeOld, err := rOld.readInt16()
	if err != nil || codeOld != ErrUnsupportedVersion {
		t.Fatalf("ApiVersions v99 code=%d want=%d err=%v", codeOld, ErrUnsupportedVersion, err)
	}
}

func TestWireCreateDeleteTopicsAndMetadata(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{
		"num_partitions":     3,
		"auto_create_topics": true,
		"fsync":              "none",
	})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// CreateTopics v5 (flexible)
	cw := newWireWriter(128)
	cw.writeArrayLen(true, 1)
	cw.writeCompactString("orders")
	cw.writeInt32(4) // 4 partitions
	cw.writeInt16(1) // rf
	cw.writeArrayLen(true, 0)
	cw.writeArrayLen(true, 0)
	cw.writeByte(0) // topic tags
	cw.writeInt32(5000)
	cw.writeBool(false)
	cw.writeByte(0) // root tags

	resp := cli.roundTrip(t, APICreateTopics, 5, "admin", cw.bytes())
	r := newWireReader(resp)
	_ = r.skipTaggedFields() // ResponseHeader v1
	_, _ = r.readInt32()     // throttle
	cnt, _ := r.readArrayLen(true)
	if cnt != 1 {
		t.Fatalf("expected 1 topic resp, got %d", cnt)
	}
	name, _ := r.readCompactString()
	code, _ := r.readInt16()
	_, _, _ = r.readCompactNullableString()
	parts, _ := r.readInt32()
	if name != "orders" || code != ErrNone || parts != 4 {
		t.Fatalf("CreateTopics unexpected: name=%s code=%d parts=%d", name, code, parts)
	}

	// Metadata v9 (flexible) requesting both existing "orders" and auto-created "events"
	mw := newWireWriter(128)
	mw.writeArrayLen(true, 2)
	mw.writeCompactString("orders")
	mw.writeByte(0)
	mw.writeCompactString("events")
	mw.writeByte(0)
	mw.writeBool(true)  // allow_auto_topic_creation
	mw.writeBool(false) // include_cluster_authorized_operations
	mw.writeBool(false) // include_topic_authorized_operations
	mw.writeByte(0)

	mResp := cli.roundTrip(t, APIMetadata, 9, "producer", mw.bytes())
	mr := newWireReader(mResp)
	_ = mr.skipTaggedFields() // ResponseHeader v1
	_, _ = mr.readInt32()     // throttle
	bCnt, _ := mr.readArrayLen(true)
	if bCnt != 1 {
		t.Fatalf("expected 1 broker, got %d", bCnt)
	}
	nodeID, _ := mr.readInt32()
	host, _ := mr.readCompactString()
	port, _ := mr.readInt32()
	_, _, _ = mr.readCompactNullableString() // rack
	_ = mr.skipTaggedFields()
	if nodeID != 1 || host != "127.0.0.1" || int(port) != svc.opts.Port {
		t.Fatalf("unexpected broker metadata: id=%d host=%s port=%d", nodeID, host, port)
	}
	clusterID, _, _ := mr.readCompactNullableString()
	controllerID, _ := mr.readInt32()
	if clusterID != brokerClusterID || controllerID != 1 {
		t.Fatalf("unexpected cluster=%q controller=%d", clusterID, controllerID)
	}
	tCnt, _ := mr.readArrayLen(true)
	if tCnt != 2 {
		t.Fatalf("expected 2 topics, got %d", tCnt)
	}
	gotParts := map[string]int{}
	for i := 0; i < tCnt; i++ {
		tCode, _ := mr.readInt16()
		tName, _ := mr.readCompactString()
		_, _ = mr.readBool() // is_internal
		pCnt, _ := mr.readArrayLen(true)
		if tCode != ErrNone {
			t.Fatalf("topic %s error=%d", tName, tCode)
		}
		gotParts[tName] = pCnt
		for j := 0; j < pCnt; j++ {
			_, _ = mr.readInt16() // err
			_, _ = mr.readInt32() // part idx
			_, _ = mr.readInt32() // leader
			_, _ = mr.readInt32() // leader epoch
			rn, _ := mr.readArrayLen(true)
			for k := 0; k < rn; k++ {
				_, _ = mr.readInt32()
			}
			in, _ := mr.readArrayLen(true)
			for k := 0; k < in; k++ {
				_, _ = mr.readInt32()
			}
			on, _ := mr.readArrayLen(true)
			for k := 0; k < on; k++ {
				_, _ = mr.readInt32()
			}
			_ = mr.skipTaggedFields()
		}
		_, _ = mr.readInt32() // topic_authorized_operations
		_ = mr.skipTaggedFields()
	}
	if gotParts["orders"] != 4 || gotParts["events"] != 3 {
		t.Fatalf("unexpected topic partition counts: %+v", gotParts)
	}

	// DeleteTopics v5 (flexible)
	dw := newWireWriter(64)
	dw.writeArrayLen(true, 1)
	dw.writeCompactString("events")
	dw.writeInt32(5000)
	dw.writeByte(0)
	dResp := cli.roundTrip(t, APIDeleteTopics, 5, "admin", dw.bytes())
	dr := newWireReader(dResp)
	_ = dr.skipTaggedFields()
	_, _ = dr.readInt32()
	dCnt, _ := dr.readArrayLen(true)
	if dCnt != 1 {
		t.Fatalf("delete count=%d", dCnt)
	}
	dName, _ := dr.readCompactString()
	dCode, _ := dr.readInt16()
	if dName != "events" || dCode != ErrNone {
		t.Fatalf("delete failed: name=%s code=%d", dName, dCode)
	}
}

func makeGzipRecordBatchV2(recs []Record) []byte {
	plain := encodeRecordBatchV2(recs)
	// Compress records payload (bytes[61:]) with gzip and recompute header + CRC32C.
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(plain[61:])
	_ = zw.Close()

	out := make([]byte, 61+gz.Len())
	copy(out[:61], plain[:61])
	copy(out[61:], gz.Bytes())
	binary.BigEndian.PutUint32(out[8:12], uint32(len(out)-12))
	binary.BigEndian.PutUint16(out[21:23], 1) // attributes = gzip
	crc := crc32.Checksum(out[21:], crc32cTable)
	binary.BigEndian.PutUint32(out[17:21], crc)
	return out
}

func TestWireProduceFetchAndGzip(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	now := time.Now().UnixMilli()
	batch1 := encodeRecordBatchV2([]Record{
		{
			Offset:    0,
			Timestamp: now,
			Key:       []byte("k1"),
			Value:     []byte(`{"hello":"world"}`),
			Headers:   []Header{{Key: "trace", Value: []byte("abc-123")}},
		},
		{
			Offset:    1,
			Timestamp: now + 5,
			Key:       []byte("k2"),
			Value:     []byte(`{"hello":"kafka"}`),
		},
	})
	batch2 := makeGzipRecordBatchV2([]Record{
		{
			Offset:    0,
			Timestamp: now + 10,
			Key:       []byte("k3"),
			Value:     []byte("gzipped-payload-value-1234567890"),
			Headers:   []Header{{Key: "encoding", Value: []byte("gzip")}},
		},
	})

	produceBatch := func(batch []byte) int64 {
		pw := newWireWriter(256 + len(batch))
		pw.writeCompactNullableString(nil) // transactional_id
		pw.writeInt16(1)                   // acks
		pw.writeInt32(5000)                // timeout_ms
		pw.writeArrayLen(true, 1)
		pw.writeCompactString("stream-a")
		pw.writeArrayLen(true, 1)
		pw.writeInt32(0) // partition 0
		pw.writeCompactBytes(batch)
		pw.writeByte(0) // part tags
		pw.writeByte(0) // topic tags
		pw.writeByte(0) // root tags

		resp := cli.roundTrip(t, APIProduce, 9, "bench-prod", pw.bytes())
		r := newWireReader(resp)
		_ = r.skipTaggedFields() // ResponseHeader v1
		tCnt, _ := r.readArrayLen(true)
		if tCnt != 1 {
			t.Fatalf("produce topic count=%d", tCnt)
		}
		_, _ = r.readCompactString()
		pCnt, _ := r.readArrayLen(true)
		if pCnt != 1 {
			t.Fatalf("produce part count=%d", pCnt)
		}
		_, _ = r.readInt32()
		code, _ := r.readInt16()
		baseOff, _ := r.readInt64()
		if code != ErrNone {
			t.Fatalf("produce error code=%d", code)
		}
		return baseOff
	}

	if off := produceBatch(batch1); off != 0 {
		t.Fatalf("first baseOffset=%d want 0", off)
	}
	if off := produceBatch(batch2); off != 2 {
		t.Fatalf("second baseOffset=%d want 2", off)
	}

	// Fetch v11 from offset 0
	fw := newWireWriter(128)
	fw.writeInt32(-1)          // replica_id
	fw.writeInt32(500)         // max_wait_ms
	fw.writeInt32(1)           // min_bytes
	fw.writeInt32(1024 * 1024) // max_bytes
	fw.writeInt8(0)            // isolation_level
	fw.writeInt32(0)           // session_id
	fw.writeInt32(-1)          // session_epoch
	fw.writeArrayLen(false, 1)
	fw.writeString("stream-a")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)           // partition
	fw.writeInt32(-1)          // current_leader_epoch
	fw.writeInt64(0)           // fetch_offset
	fw.writeInt64(0)           // log_start_offset
	fw.writeInt32(512 * 1024)  // partition_max_bytes
	fw.writeArrayLen(false, 0) // forgotten_topics
	fw.writeString("")         // rack_id

	fResp := cli.roundTrip(t, APIFetch, 11, "consumer-1", fw.bytes())
	fr := newWireReader(fResp)
	_, _ = fr.readInt32() // throttle
	topErr, _ := fr.readInt16()
	_, _ = fr.readInt32() // session_id
	if topErr != ErrNone {
		t.Fatalf("fetch topErr=%d", topErr)
	}
	_, _ = fr.readArrayLen(false) // topics
	_, _ = fr.readString()
	_, _ = fr.readArrayLen(false) // partitions
	_, _ = fr.readInt32()         // part idx
	pErr, _ := fr.readInt16()
	hwm, _ := fr.readInt64()
	_, _ = fr.readInt64()         // last_stable_offset
	_, _ = fr.readInt64()         // log_start_offset
	_, _ = fr.readArrayLen(false) // aborted_txns
	_, _ = fr.readInt32()         // preferred_read_replica
	rawBatch, err := fr.readBytes()
	if err != nil || pErr != ErrNone || hwm != 3 {
		t.Fatalf("fetch err=%v pErr=%d hwm=%d", err, pErr, hwm)
	}
	recs, decCode, decErr := decodeRecords(rawBatch)
	if decErr != nil || decCode != ErrNone || len(recs) != 3 {
		t.Fatalf("decode fetched batch err=%v code=%d len=%d", decErr, decCode, len(recs))
	}
	if string(recs[0].Key) != "k1" || len(recs[0].Headers) != 1 || recs[0].Headers[0].Key != "trace" {
		t.Fatalf("unexpected rec[0]: %+v", recs[0])
	}
	if string(recs[2].Key) != "k3" || string(recs[2].Value) != "gzipped-payload-value-1234567890" {
		t.Fatalf("unexpected rec[2]: %+v", recs[2])
	}
}

func TestWireFetchLongPolling(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	_, _, err := svc.logs.CreateTopic("live", 1)
	if err != nil {
		t.Fatal(err)
	}

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	go func() {
		time.Sleep(60 * time.Millisecond)
		_, _, _, _ = svc.logs.Append("live", 0, []Record{{
			Timestamp: time.Now().UnixMilli(),
			Key:       []byte("wake"),
			Value:     []byte("instant-delivery"),
		}})
	}()

	start := time.Now()
	fw := newWireWriter(128)
	fw.writeInt32(-1)
	fw.writeInt32(2500) // long-poll up to 2.5s
	fw.writeInt32(1)
	fw.writeInt32(65536)
	fw.writeInt8(0)
	fw.writeArrayLen(false, 1)
	fw.writeString("live")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)
	fw.writeInt64(0)
	fw.writeInt32(65536)

	fResp := cli.roundTrip(t, APIFetch, 4, "long-poll", fw.bytes())
	elapsed := time.Since(start)
	if elapsed > 1000*time.Millisecond {
		t.Fatalf("long-poll took too long (%v); wake-on-append did not fire", elapsed)
	}

	fr := newWireReader(fResp)
	_, _ = fr.readInt32()         // throttle
	_, _ = fr.readArrayLen(false) // topics
	_, _ = fr.readString()
	_, _ = fr.readArrayLen(false) // parts
	_, _ = fr.readInt32()
	pErr, _ := fr.readInt16()
	hwm, _ := fr.readInt64()
	_, _ = fr.readInt64()         // lso
	_, _ = fr.readArrayLen(false) // aborted
	rawBatch, _ := fr.readBytes()
	recs, _, err := decodeRecords(rawBatch)
	if err != nil || pErr != ErrNone || hwm != 1 || len(recs) != 1 || string(recs[0].Value) != "instant-delivery" {
		t.Fatalf("long-poll unexpected result: err=%v pErr=%d hwm=%d recs=%+v", err, pErr, hwm, recs)
	}
}

func TestWireListOffsetsAndConsumerGroupLifecycle(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	_, _, _ = svc.logs.CreateTopic("jobs", 2)
	t0 := time.Now().UnixMilli()
	_, _, _, _ = svc.logs.Append("jobs", 0, []Record{
		{Timestamp: t0, Key: []byte("a"), Value: []byte("1")},
		{Timestamp: t0 + 1000, Key: []byte("b"), Value: []byte("2")},
		{Timestamp: t0 + 2000, Key: []byte("c"), Value: []byte("3")},
	})

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// ListOffsets v5 for earliest (-2), latest (-1), and timestamp (t0 + 500)
	checkOffset := func(ts int64, want int64) {
		lw := newWireWriter(128)
		lw.writeInt32(-1) // replica_id
		lw.writeInt8(0)   // isolation_level
		lw.writeArrayLen(false, 1)
		lw.writeString("jobs")
		lw.writeArrayLen(false, 1)
		lw.writeInt32(0)  // partition
		lw.writeInt32(-1) // leader_epoch
		lw.writeInt64(ts)
		resp := cli.roundTrip(t, APIListOffsets, 5, "cli", lw.bytes())
		r := newWireReader(resp)
		_, _ = r.readInt32() // throttle
		_, _ = r.readArrayLen(false)
		_, _ = r.readString()
		_, _ = r.readArrayLen(false)
		_, _ = r.readInt32()
		code, _ := r.readInt16()
		_, _ = r.readInt64()
		off, _ := r.readInt64()
		if code != ErrNone || off != want {
			t.Fatalf("ListOffsets(ts=%d) code=%d off=%d want=%d", ts, code, off, want)
		}
	}
	checkOffset(-2, 0)
	checkOffset(-1, 3)
	checkOffset(t0+500, 1)

	// FindCoordinator v3 (flexible)
	fcw := newWireWriter(64)
	fcw.writeCompactString("workers")
	fcw.writeInt8(0)
	fcw.writeByte(0)
	fcResp := cli.roundTrip(t, APIFindCoordinator, 3, "worker-1", fcw.bytes())
	fcr := newWireReader(fcResp)
	_ = fcr.skipTaggedFields()
	_, _ = fcr.readInt32()
	fcCode, _ := fcr.readInt16()
	_, _, _ = fcr.readCompactNullableString()
	fcNode, _ := fcr.readInt32()
	if fcCode != ErrNone || fcNode != 1 {
		t.Fatalf("FindCoordinator code=%d node=%d", fcCode, fcNode)
	}

	// JoinGroup v7 (flexible)
	jw := newWireWriter(128)
	jw.writeCompactString("workers")
	jw.writeInt32(30000) // session_timeout
	jw.writeInt32(30000) // rebalance_timeout
	jw.writeCompactString("")
	jw.writeCompactNullableString(nil) // group_instance_id
	jw.writeCompactString("consumer")
	jw.writeArrayLen(true, 1)
	jw.writeCompactString("range")
	jw.writeCompactBytes([]byte("meta-v1"))
	jw.writeByte(0)
	jw.writeByte(0)
	jResp := cli.roundTrip(t, APIJoinGroup, 7, "worker-1", jw.bytes())
	jr := newWireReader(jResp)
	_ = jr.skipTaggedFields()
	_, _ = jr.readInt32() // throttle
	jCode, _ := jr.readInt16()
	genID, _ := jr.readInt32()
	_, _, _ = jr.readCompactNullableString() // protocol_type
	_, _, _ = jr.readCompactNullableString() // protocol_name
	leaderID, _ := jr.readCompactString()
	memberID, _ := jr.readCompactString()
	if jCode != ErrNone || genID != 1 || leaderID != memberID || memberID == "" {
		t.Fatalf("JoinGroup unexpected: code=%d gen=%d leader=%q member=%q", jCode, genID, leaderID, memberID)
	}

	// SyncGroup v5 (flexible)
	sw := newWireWriter(128)
	sw.writeCompactString("workers")
	sw.writeInt32(genID)
	sw.writeCompactString(memberID)
	sw.writeCompactNullableString(nil)
	sw.writeCompactNullableString(strPtr("consumer"))
	sw.writeCompactNullableString(strPtr("range"))
	sw.writeArrayLen(true, 1)
	sw.writeCompactString(memberID)
	sw.writeCompactBytes([]byte("assign-p0-p1"))
	sw.writeByte(0)
	sw.writeByte(0)
	sResp := cli.roundTrip(t, APISyncGroup, 5, "worker-1", sw.bytes())
	sr := newWireReader(sResp)
	_ = sr.skipTaggedFields()
	_, _ = sr.readInt32()
	sCode, _ := sr.readInt16()
	_, _, _ = sr.readCompactNullableString()
	_, _, _ = sr.readCompactNullableString()
	assign, _ := sr.readCompactBytes()
	if sCode != ErrNone || string(assign) != "assign-p0-p1" {
		t.Fatalf("SyncGroup code=%d assign=%q", sCode, string(assign))
	}

	// Heartbeat v4 (flexible)
	hw := newWireWriter(64)
	hw.writeCompactString("workers")
	hw.writeInt32(genID)
	hw.writeCompactString(memberID)
	hw.writeCompactNullableString(nil)
	hw.writeByte(0)
	hResp := cli.roundTrip(t, APIHeartbeat, 4, "worker-1", hw.bytes())
	hr := newWireReader(hResp)
	_ = hr.skipTaggedFields()
	_, _ = hr.readInt32()
	hCode, _ := hr.readInt16()
	if hCode != ErrNone {
		t.Fatalf("Heartbeat code=%d", hCode)
	}

	// OffsetCommit v8 (flexible)
	ocw := newWireWriter(128)
	ocw.writeCompactString("workers")
	ocw.writeInt32(genID)
	ocw.writeCompactString(memberID)
	ocw.writeCompactNullableString(nil)
	ocw.writeArrayLen(true, 1)
	ocw.writeCompactString("jobs")
	ocw.writeArrayLen(true, 1)
	ocw.writeInt32(0)  // partition
	ocw.writeInt64(2)  // committed_offset
	ocw.writeInt32(-1) // leader_epoch
	ocw.writeCompactNullableString(strPtr("ok"))
	ocw.writeByte(0)
	ocw.writeByte(0)
	ocw.writeByte(0)
	ocResp := cli.roundTrip(t, APIOffsetCommit, 8, "worker-1", ocw.bytes())
	ocr := newWireReader(ocResp)
	_ = ocr.skipTaggedFields()
	_, _ = ocr.readInt32()
	_, _ = ocr.readArrayLen(true)
	_, _ = ocr.readCompactString()
	_, _ = ocr.readArrayLen(true)
	_, _ = ocr.readInt32()
	ocCode, _ := ocr.readInt16()
	if ocCode != ErrNone {
		t.Fatalf("OffsetCommit code=%d", ocCode)
	}

	// OffsetFetch v7 (flexible, null topics -> fetch all)
	ofw := newWireWriter(64)
	ofw.writeCompactString("workers")
	ofw.writeArrayLen(true, -1) // null = all topics
	ofw.writeBool(false)
	ofw.writeByte(0)
	ofResp := cli.roundTrip(t, APIOffsetFetch, 7, "worker-1", ofw.bytes())
	ofr := newWireReader(ofResp)
	_ = ofr.skipTaggedFields()
	_, _ = ofr.readInt32()
	otCnt, _ := ofr.readArrayLen(true)
	if otCnt != 1 {
		t.Fatalf("OffsetFetch topic count=%d", otCnt)
	}
	otName, _ := ofr.readCompactString()
	_, _ = ofr.readArrayLen(true)
	opIdx, _ := ofr.readInt32()
	opOff, _ := ofr.readInt64()
	_, _ = ofr.readInt32() // leader_epoch
	opMeta, _, _ := ofr.readCompactNullableString()
	opErr, _ := ofr.readInt16()
	if otName != "jobs" || opIdx != 0 || opOff != 2 || opMeta != "ok" || opErr != ErrNone {
		t.Fatalf("OffsetFetch unexpected: topic=%s p=%d off=%d meta=%q err=%d", otName, opIdx, opOff, opMeta, opErr)
	}

	// ListGroups v4 + DescribeGroups v5 + InitProducerId v4 + LeaveGroup v4
	lgw := newWireWriter(16)
	lgw.writeArrayLen(true, 0)
	lgw.writeByte(0)
	lgResp := cli.roundTrip(t, APIListGroups, 4, "admin", lgw.bytes())
	lgr := newWireReader(lgResp)
	_ = lgr.skipTaggedFields()
	_, _ = lgr.readInt32()
	lgErr, _ := lgr.readInt16()
	lgCnt, _ := lgr.readArrayLen(true)
	if lgErr != ErrNone || lgCnt != 1 {
		t.Fatalf("ListGroups err=%d cnt=%d", lgErr, lgCnt)
	}

	dgw := newWireWriter(32)
	dgw.writeArrayLen(true, 1)
	dgw.writeCompactString("workers")
	dgw.writeBool(false)
	dgw.writeByte(0)
	dgResp := cli.roundTrip(t, APIDescribeGroups, 5, "admin", dgw.bytes())
	dgr := newWireReader(dgResp)
	_ = dgr.skipTaggedFields()
	_, _ = dgr.readInt32()
	dgCnt, _ := dgr.readArrayLen(true)
	if dgCnt != 1 {
		t.Fatalf("DescribeGroups cnt=%d", dgCnt)
	}
	dgErr, _ := dgr.readInt16()
	dgID, _ := dgr.readCompactString()
	dgState, _ := dgr.readCompactString()
	if dgErr != ErrNone || dgID != "workers" || dgState != "Stable" {
		t.Fatalf("DescribeGroups err=%d id=%s state=%s", dgErr, dgID, dgState)
	}

	ipw := newWireWriter(32)
	ipw.writeCompactNullableString(nil)
	ipw.writeInt32(60000)
	ipw.writeInt64(-1)
	ipw.writeInt16(-1)
	ipw.writeByte(0)
	ipResp := cli.roundTrip(t, APIInitProducerID, 4, "prod", ipw.bytes())
	ipr := newWireReader(ipResp)
	_ = ipr.skipTaggedFields()
	_, _ = ipr.readInt32()
	ipErr, _ := ipr.readInt16()
	pid, _ := ipr.readInt64()
	if ipErr != ErrNone || pid <= 0 {
		t.Fatalf("InitProducerId err=%d pid=%d", ipErr, pid)
	}

	lvw := newWireWriter(64)
	lvw.writeCompactString("workers")
	lvw.writeArrayLen(true, 1)
	lvw.writeCompactString(memberID)
	lvw.writeCompactNullableString(nil)
	lvw.writeByte(0)
	lvw.writeByte(0)
	lvResp := cli.roundTrip(t, APILeaveGroup, 4, "worker-1", lvw.bytes())
	lvr := newWireReader(lvResp)
	_ = lvr.skipTaggedFields()
	_, _ = lvr.readInt32()
	lvErr, _ := lvr.readInt16()
	if lvErr != ErrNone {
		t.Fatalf("LeaveGroup err=%d", lvErr)
	}
}

func TestRestartRecoveryAndRetention(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{"fsync": "always", "retention_mb": 2})

	_, _, err := svc.logs.CreateTopic("durable", 2)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		_, _, code, err := svc.logs.Append("durable", 0, []Record{{
			Timestamp: time.Now().UnixMilli(),
			Key:       []byte(fmt.Sprintf("key-%03d", i)),
			Value:     []byte(fmt.Sprintf(`{"seq":%d,"payload":"0123456789abcdef0123456789abcdef"}`, i)),
		}})
		if code != ErrNone || err != nil {
			t.Fatalf("append %d: code=%d err=%v", i, code, err)
		}
	}
	svc.groups.CommitOffset("g-persist", "durable", 0, 123, "checkpoint")
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Simulate torn tail bytes appended to the log file before restart.
	logPath := filepath.Join(dir, "topics", "durable", "0", "00000000000000000000.log")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x4B, 0x01, 0x02, 0x03, 0x04})
	_ = f.Close()

	// Restart on the same DataDir and verify clean recovery + O(log N) lookup.
	svc2 := startTestBroker(t, dir, map[string]any{"fsync": "none", "retention_mb": 2})
	defer func() { _ = svc2.Stop(context.Background()) }()

	topic, ok := svc2.logs.GetTopic("durable")
	if !ok {
		t.Fatal("topic durable missing after restart")
	}
	base, next, _, _ := topic.Partitions[0].Watermarks()
	if base != 0 || next != 200 {
		t.Fatalf("watermarks after restart: base=%d next=%d want 0..200", base, next)
	}
	recs, _, _, code := topic.Partitions[0].Read(150, 1024*1024, 10)
	if code != ErrNone || len(recs) != 10 || recs[0].Offset != 150 || string(recs[0].Key) != "key-150" {
		t.Fatalf("lookup at offset 150 failed: code=%d len=%d rec0=%+v", code, len(recs), recs[0])
	}
	off, meta, found := svc2.groups.FetchOffset("g-persist", "durable", 0)
	if !found || off != 123 || meta != "checkpoint" {
		t.Fatalf("group offset not recovered: found=%v off=%d meta=%q", found, off, meta)
	}

	// Test segment rolling + retention truncation with small segment cap.
	svc2.logs.retentionBytes = 8 * 1024
	svc2.logs.segmentMaxBytes = 2 * 1024
	_, _, err = svc2.logs.CreateTopic("rolling", 1)
	if err != nil {
		t.Fatal(err)
	}
	bigVal := bytes.Repeat([]byte("x"), 512)
	for i := 0; i < 40; i++ {
		_, _, code, err := svc2.logs.Append("rolling", 0, []Record{{Value: bigVal}})
		if code != ErrNone || err != nil {
			t.Fatalf("rolling append %d failed: %v", i, err)
		}
	}
	rt, _ := svc2.logs.GetTopic("rolling")
	rBase, rNext, _, _ := rt.Partitions[0].Watermarks()
	if rBase == 0 || rNext != 40 {
		t.Fatalf("expected retention truncation to advance baseOffset > 0: base=%d next=%d", rBase, rNext)
	}
}

func TestInspectorActions(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	ctx := context.Background()

	if _, err := svc.Inspect(ctx, "seed_demo", nil); err != nil {
		t.Fatalf("seed_demo: %v", err)
	}
	ov, err := svc.Inspect(ctx, "overview", nil)
	if err != nil {
		t.Fatalf("overview: %v", err)
	}
	ovMap := ov.(map[string]any)
	if ovMap["topic_count"].(int) < 3 {
		t.Fatalf("unexpected overview: %+v", ovMap)
	}

	if _, err := svc.Inspect(ctx, "create_topic", map[string]any{"name": "custom.topic", "partitions": 2}); err != nil {
		t.Fatalf("create_topic: %v", err)
	}
	prod, err := svc.Inspect(ctx, "produce", map[string]any{
		"topic":     "custom.topic",
		"partition": -1,
		"key":       "user-1",
		"value":     `{"ok":true}`,
		"headers":   map[string]any{"x-env": "test"},
	})
	if err != nil {
		t.Fatalf("produce: %v", err)
	}
	if prod.(map[string]any)["offset"].(int64) != 0 {
		t.Fatalf("unexpected produce resp: %+v", prod)
	}

	msgsRes, err := svc.Inspect(ctx, "messages", map[string]any{
		"topic":     "custom.topic",
		"partition": -1,
		"seek":      "earliest",
		"limit":     20,
	})
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	msgs := msgsRes.(map[string]any)["messages"].([]inspectedMessage)
	if len(msgs) != 1 || msgs[0].Headers["x-env"] != "test" {
		t.Fatalf("unexpected inspected messages: %+v", msgs)
	}

	groupsRes, err := svc.Inspect(ctx, "groups", nil)
	if err != nil {
		t.Fatalf("groups: %v", err)
	}
	if groupsRes.(map[string]any)["total"].(int) < 1 {
		t.Fatalf("expected seeded consumer groups: %+v", groupsRes)
	}

	if _, err := svc.Inspect(ctx, "group_offsets", map[string]any{"group_id": "analytics-worker"}); err != nil {
		t.Fatalf("group_offsets: %v", err)
	}
	if _, err := svc.Inspect(ctx, "reset_offset", map[string]any{
		"group_id":  "analytics-worker",
		"topic":     "orders.events",
		"partition": -1,
		"mode":      "earliest",
	}); err != nil {
		t.Fatalf("reset_offset: %v", err)
	}
	if _, err := svc.Inspect(ctx, "delete_topic", map[string]any{"name": "custom.topic"}); err != nil {
		t.Fatalf("delete_topic: %v", err)
	}
}

func buildRawFrame(apiKey, apiVersion int16, corrID int32, clientID string, body []byte) []byte {
	flex := isFlexibleRequest(apiKey, apiVersion)
	w := newWireWriter(32 + len(body))
	w.writeInt16(apiKey)
	w.writeInt16(apiVersion)
	w.writeInt32(corrID)
	w.writeNullableString(strPtr(clientID))
	if flex {
		w.writeByte(0)
	}
	w.writeRaw(body)

	out := make([]byte, 4+len(w.bytes()))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(w.bytes())))
	copy(out[4:], w.bytes())
	return out
}

func TestWirePipelinedFlushBeforeLongPollAndAcks0(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	_, _, _ = svc.logs.CreateTopic("pipe", 1)

	conn, err := net.DialTimeout("tcp", svc.Addr(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	// Build request #1: ApiVersions v0 (corrID=1)
	req1 := buildRawFrame(APIApiVersions, 0, 1, "pipe-cli", nil)

	// Build request #2: Produce v0 with acks=0 (no response expected)
	rb := encodeRecordBatchV2([]Record{{Timestamp: time.Now().UnixMilli(), Value: []byte("fire-and-forget")}})
	pw := newWireWriter(128 + len(rb))
	pw.writeInt16(0)    // acks = 0
	pw.writeInt32(1000) // timeout
	pw.writeArrayLen(false, 1)
	pw.writeString("pipe")
	pw.writeArrayLen(false, 1)
	pw.writeInt32(0)
	pw.writeBytes(rb)
	req2 := buildRawFrame(APIProduce, 0, 2, "pipe-cli", pw.bytes())

	// Pipeline both in a single TCP Write!
	if _, err := conn.Write(append(req1, req2...)); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("pipelined req1 starved behind acks=0 Produce: %v", err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatal(err)
	}
	if corr := int32(binary.BigEndian.Uint32(resp[0:4])); corr != 1 {
		t.Fatalf("unexpected corr=%d want 1", corr)
	}

	// Now pipeline ApiVersions v0 (corrID=3) followed immediately by a 3s long-polling Fetch (corrID=4).
	req3 := buildRawFrame(APIApiVersions, 0, 3, "pipe-cli", nil)
	fw := newWireWriter(128)
	fw.writeInt32(-1)
	fw.writeInt32(3000) // 3s long-poll
	fw.writeInt32(1)
	fw.writeInt32(65536)
	fw.writeInt8(0)
	fw.writeArrayLen(false, 1)
	fw.writeString("pipe")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)
	fw.writeInt64(1) // at end of log
	fw.writeInt32(65536)
	req4 := buildRawFrame(APIFetch, 4, 4, "pipe-cli", fw.bytes())

	start := time.Now()
	if _, err := conn.Write(append(req3, req4...)); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("pipelined req3 starved behind long-poll Fetch: %v", err)
	}
	resp3 := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
	if _, err := io.ReadFull(conn, resp3); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("req3 delayed behind long-poll Fetch: %v", elapsed)
	}
	if corr := int32(binary.BigEndian.Uint32(resp3[0:4])); corr != 3 {
		t.Fatalf("unexpected corr=%d want 3", corr)
	}
}

func TestWireFetchMinBytesZeroNegativePartitionAndLegacyLeave(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	_, _, _ = svc.logs.CreateTopic("empty", 1)

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// Fetch with min_bytes=0 and max_wait_ms=2500 must return immediately without blocking.
	start := time.Now()
	fw := newWireWriter(128)
	fw.writeInt32(-1)
	fw.writeInt32(2500)
	fw.writeInt32(0) // min_bytes = 0
	fw.writeInt32(65536)
	fw.writeInt8(0)
	fw.writeArrayLen(false, 1)
	fw.writeString("empty")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)
	fw.writeInt64(0)
	fw.writeInt32(65536)
	_ = cli.roundTrip(t, APIFetch, 4, "nonblock", fw.bytes())
	if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
		t.Fatalf("Fetch(min_bytes=0) blocked for %v", elapsed)
	}

	// Produce with negative partition (-1) must return ErrUnknownTopicOrPartition.
	rb := encodeRecordBatchV2([]Record{{Timestamp: time.Now().UnixMilli(), Value: []byte("bad")}})
	pw := newWireWriter(128 + len(rb))
	pw.writeCompactNullableString(nil)
	pw.writeInt16(1)
	pw.writeInt32(1000)
	pw.writeArrayLen(true, 1)
	pw.writeCompactString("empty")
	pw.writeArrayLen(true, 1)
	pw.writeInt32(-1)
	pw.writeCompactBytes(rb)
	pw.writeByte(0)
	pw.writeByte(0)
	pw.writeByte(0)
	pResp := cli.roundTrip(t, APIProduce, 9, "bad-part", pw.bytes())
	pr := newWireReader(pResp)
	_ = pr.skipTaggedFields()
	_, _ = pr.readArrayLen(true)
	_, _ = pr.readCompactString()
	_, _ = pr.readArrayLen(true)
	_, _ = pr.readInt32()
	pCode, _ := pr.readInt16()
	if pCode != ErrUnknownTopicOrPartition {
		t.Fatalf("Produce(partition=-1) code=%d want %d", pCode, ErrUnknownTopicOrPartition)
	}

	// LeaveGroup v0 with unknown member must propagate ErrUnknownMemberID as top-level code.
	lw := newWireWriter(64)
	lw.writeString("nonexistent-group")
	lw.writeString("ghost-member")
	lResp := cli.roundTrip(t, APILeaveGroup, 0, "old-cli", lw.bytes())
	lr := newWireReader(lResp)
	lCode, _ := lr.readInt16()
	if lCode != ErrUnknownMemberID {
		t.Fatalf("LeaveGroup v0 unknown member code=%d want %d", lCode, ErrUnknownMemberID)
	}
}

func TestConcurrentDeleteTopicAppendAndFetchWake(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	// Test concurrent Append vs DeleteTopic: must never panic.
	for iter := 0; iter < 15; iter++ {
		name := fmt.Sprintf("race-topic-%d", iter)
		_, _, err := svc.logs.CreateTopic(name, 1)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; i < 40; i++ {
				_, _, _, _ = svc.logs.Append(name, 0, []Record{{Value: []byte("v")}})
			}
		}()
		time.Sleep(time.Millisecond)
		_ = svc.logs.DeleteTopic(name)
		<-done
	}

	// Long-polling Fetch must wake immediately when target topic is deleted.
	_, _, _ = svc.logs.CreateTopic("ephemeral", 1)
	cli := dialWire(t, svc.Addr())
	defer cli.close()

	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = svc.logs.DeleteTopic("ephemeral")
	}()

	start := time.Now()
	fw := newWireWriter(128)
	fw.writeInt32(-1)
	fw.writeInt32(3000)
	fw.writeInt32(1)
	fw.writeInt32(65536)
	fw.writeInt8(0)
	fw.writeArrayLen(false, 1)
	fw.writeString("ephemeral")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)
	fw.writeInt64(0)
	fw.writeInt32(65536)
	_ = cli.roundTrip(t, APIFetch, 4, "waiter", fw.bytes())
	if elapsed := time.Since(start); elapsed > 600*time.Millisecond {
		t.Fatalf("Fetch did not wake on DeleteTopic: %v", elapsed)
	}
}

func TestSyncGroupFollowerTimeoutAndStop(t *testing.T) {
	prevTimeout := syncWaitTimeout
	syncWaitTimeout = 120 * time.Millisecond
	defer func() { syncWaitTimeout = prevTimeout }()

	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	// Leader joins, then follower joins (generation advances to 2).
	leaderRes := svc.groups.JoinGroup("g-sync", "", nil, "c1", "127.0.0.1", "consumer", 30000, []JoinProtocol{{Name: "range"}})
	followerRes := svc.groups.JoinGroup("g-sync", "", nil, "c2", "127.0.0.1", "consumer", 30000, []JoinProtocol{{Name: "range"}})
	if leaderRes.MemberID == followerRes.MemberID {
		t.Fatal("expected distinct member ids")
	}

	// Follower calls SyncGroup without leader syncing -> must return ErrRebalanceInProgress after timeout, NOT ErrNone.
	code, _, _, _ := svc.groups.SyncGroup("g-sync", followerRes.GenerationID, followerRes.MemberID, nil, svc.stopCh)
	if code != ErrRebalanceInProgress {
		t.Fatalf("follower SyncGroup timeout code=%d want ErrRebalanceInProgress (%d)", code, ErrRebalanceInProgress)
	}

	// Now test Stop() interrupting a blocked follower SyncGroup immediately.
	syncWaitTimeout = 10 * time.Second
	groups := svc.groups
	stopCh := svc.stopCh
	done := make(chan int16, 1)
	go func() {
		c, _, _, _ := groups.SyncGroup("g-sync", followerRes.GenerationID, followerRes.MemberID, nil, stopCh)
		done <- c
	}()
	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Stop stalled on SyncGroup: %v", elapsed)
	}
	if c := <-done; c != ErrRebalanceInProgress {
		t.Fatalf("interrupted SyncGroup code=%d want ErrRebalanceInProgress", c)
	}
}

func TestConcurrentStartStopInspectMetrics(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	ctx := context.Background()

	stopPollers := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			select {
			case <-stopPollers:
				return
			default:
				_ = svc.Metrics()
				_, _ = svc.Inspect(ctx, "overview", nil)
				_, _ = svc.Inspect(ctx, "topics", nil)
			}
		}
	}()

	for i := 0; i < 6; i++ {
		if err := svc.Start(ctx, core.StartOptions{
			Project: "race",
			Host:    "127.0.0.1",
			Port:    0,
			DataDir: dir,
			Options: map[string]any{"fsync": "none"},
		}); err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		_, _ = svc.Inspect(ctx, "create_topic", map[string]any{"name": fmt.Sprintf("t%d", i), "partitions": 1})
		if err := svc.Stop(ctx); err != nil {
			t.Fatalf("stop %d: %v", i, err)
		}
	}
	close(stopPollers)
	<-pollDone
}

func TestCorruptHeaderRecoveryAndBatchBounds(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{"fsync": "always"})
	_, _, _ = svc.logs.CreateTopic("corrupt-hdr", 1)
	_, _, _, _ = svc.logs.Append("corrupt-hdr", 0, []Record{{Key: []byte("ok"), Value: []byte("good")}})
	_ = svc.Stop(context.Background())

	// Append a record header claiming hdrCount=1, hkLen=1, hvLen=0x7FFFFFFF (2 GiB) to test OOM safety.
	logPath := filepath.Join(dir, "topics", "corrupt-hdr", "0", "00000000000000000000.log")
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	torn := make([]byte, logRecordHdrSize+2+1+4)
	torn[0] = logRecordMagic
	binary.BigEndian.PutUint32(torn[21:25], 0xFFFFFFFF) // null key
	binary.BigEndian.PutUint32(torn[25:29], 0xFFFFFFFF) // null val
	binary.BigEndian.PutUint16(torn[29:31], 1)          // 1 header
	binary.BigEndian.PutUint16(torn[31:33], 1)          // hkLen = 1
	torn[33] = 'a'
	binary.BigEndian.PutUint32(torn[34:38], 0x7FFFFFFF) // bogus 2GiB hvLen
	_, _ = f.Write(torn)
	_ = f.Close()

	svc2 := startTestBroker(t, dir, map[string]any{"fsync": "none"})
	defer func() { _ = svc2.Stop(context.Background()) }()
	topic, ok := svc2.logs.GetTopic("corrupt-hdr")
	if !ok {
		t.Fatal("topic missing")
	}
	_, next, _, _ := topic.Partitions[0].Watermarks()
	if next != 1 {
		t.Fatalf("expected torn header tail truncated to nextOffset=1, got %d", next)
	}

	// Corrupt RecordBatch v2 with huge recordsCount must return ErrCorruptMessage without OOM.
	badBatch := make([]byte, 65)
	binary.BigEndian.PutUint32(badBatch[8:12], uint32(len(badBatch)-12))
	badBatch[16] = 2
	binary.BigEndian.PutUint32(badBatch[57:61], 500000000) // huge count
	crc := crc32.Checksum(badBatch[21:], crc32cTable)
	binary.BigEndian.PutUint32(badBatch[17:21], crc)
	if _, code, err := decodeRecords(badBatch); err == nil || code != ErrCorruptMessage {
		t.Fatalf("expected ErrCorruptMessage for bogus recordsCount, got code=%d err=%v", code, err)
	}
}

func BenchmarkProduceStorage(b *testing.B) {
	svc := startTestBroker(b, b.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	_, _, _ = svc.logs.CreateTopic("bench", 1)

	batch := make([]Record, 64)
	payload := bytes.Repeat([]byte("a"), 256)
	for i := range batch {
		batch[i] = Record{Key: []byte("k"), Value: payload}
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _, code, err := svc.logs.Append("bench", 0, batch)
		if code != ErrNone || err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*len(batch))/b.Elapsed().Seconds(), "msgs/sec")
}

func BenchmarkFetchStorage(b *testing.B) {
	svc := startTestBroker(b, b.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	t, _, _ := svc.logs.CreateTopic("bench-read", 1)
	payload := bytes.Repeat([]byte("b"), 256)
	batch := make([]Record, 100)
	for i := range batch {
		batch[i] = Record{Key: []byte("k"), Value: payload}
	}
	for i := 0; i < 100; i++ {
		_, _, _, _ = svc.logs.Append("bench-read", 0, batch)
	}
	pl := t.Partitions[0]

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		off := int64((i * 64) % 9900)
		recs, _, _, code := pl.Read(off, 64*1024, 64)
		if code != ErrNone || len(recs) == 0 {
			b.Fatalf("read failed: code=%d len=%d", code, len(recs))
		}
	}
}

func BenchmarkWireProduceFetch(b *testing.B) {
	svc := startTestBroker(b, b.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	_, _, _ = svc.logs.CreateTopic("wire-bench", 1)

	cli := dialWire(b, svc.Addr())
	defer cli.close()

	recs := make([]Record, 16)
	for i := range recs {
		recs[i] = Record{Offset: int64(i), Timestamp: 1700000000000, Key: []byte("key"), Value: bytes.Repeat([]byte("v"), 128)}
	}
	rb := encodeRecordBatchV2(recs)

	pw := newWireWriter(256 + len(rb))
	pw.writeCompactNullableString(nil)
	pw.writeInt16(1)
	pw.writeInt32(5000)
	pw.writeArrayLen(true, 1)
	pw.writeCompactString("wire-bench")
	pw.writeArrayLen(true, 1)
	pw.writeInt32(0)
	pw.writeCompactBytes(rb)
	pw.writeByte(0)
	pw.writeByte(0)
	pw.writeByte(0)
	prodBody := pw.bytes()

	b.ResetTimer()
	b.ReportAllocs()
	var nextFetch int64
	for i := 0; i < b.N; i++ {
		_ = cli.roundTrip(b, APIProduce, 9, "bench", prodBody)

		fw := newWireWriter(128)
		fw.writeInt32(-1)
		fw.writeInt32(0)
		fw.writeInt32(1)
		fw.writeInt32(1024 * 1024)
		fw.writeInt8(0)
		fw.writeArrayLen(false, 1)
		fw.writeString("wire-bench")
		fw.writeArrayLen(false, 1)
		fw.writeInt32(0)
		fw.writeInt64(nextFetch)
		fw.writeInt32(1024 * 1024)
		_ = cli.roundTrip(b, APIFetch, 4, "bench", fw.bytes())
		nextFetch += int64(len(recs))
	}
	b.ReportMetric(float64(b.N*len(recs))/b.Elapsed().Seconds(), "msgs/sec")
}

func TestPermissiveSASLHandshakeAndAuthenticate(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()
	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// 1. SaslHandshake v1 with PLAIN
	hw := newWireWriter(32)
	hw.writeString("PLAIN")
	hr := newWireReader(cli.roundTrip(t, APISaslHandshake, 1, "sasl-test", hw.bytes()))
	errCode, err := hr.readInt16()
	if err != nil || errCode != ErrNone {
		t.Fatalf("SaslHandshake v1 failed: code=%d err=%v", errCode, err)
	}
	nMechs, err := hr.readArrayLen(false)
	if err != nil || nMechs < 1 {
		t.Fatalf("SaslHandshake mechanisms missing: n=%d err=%v", nMechs, err)
	}

	// 2. SaslAuthenticate v2 (flexible) with arbitrary PLAIN credentials
	aw := newWireWriter(64)
	aw.writeCompactBytes([]byte("\x00any-user\x00any-secret"))
	aw.writeByte(0) // TAG_BUFFER
	ar := newWireReader(cli.roundTrip(t, APISaslAuthenticate, 2, "sasl-test", aw.bytes()))
	if err := ar.skipTaggedFields(); err != nil { // response header v1 TAG_BUFFER
		t.Fatalf("skip header tags: %v", err)
	}
	authErrCode, err := ar.readInt16()
	if err != nil || authErrCode != ErrNone {
		t.Fatalf("SaslAuthenticate v2 failed: code=%d err=%v", authErrCode, err)
	}
	if _, _, err := ar.readCompactNullableString(); err != nil {
		t.Fatalf("read error_message: %v", err)
	}
	if _, err := ar.readCompactBytes(); err != nil {
		t.Fatalf("read auth_bytes: %v", err)
	}
	if _, err := ar.readInt64(); err != nil {
		t.Fatalf("read session_lifetime_ms: %v", err)
	}

	// 3. SaslAuthenticate v0 (non-flexible) with arbitrary OAUTHBEARER token
	aw0 := newWireWriter(64)
	aw0.writeBytes([]byte("n,,\x01auth=Bearer arbitrary-jwt\x01\x01"))
	ar0 := newWireReader(cli.roundTrip(t, APISaslAuthenticate, 0, "sasl-test", aw0.bytes()))
	authErr0, err := ar0.readInt16()
	if err != nil || authErr0 != ErrNone {
		t.Fatalf("SaslAuthenticate v0 failed: code=%d err=%v", authErr0, err)
	}
}
