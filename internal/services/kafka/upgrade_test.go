package kafka

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// encodeRecordBatchV2WithCodec builds a valid Kafka RecordBatch v2 using the requested compression codec
// (0=none, 1=gzip, 2=snappy xerial, 20=snappy raw [mapped to codec 2], 3=lz4, 4=zstd).
func encodeRecordBatchV2WithCodec(t testing.TB, records []Record, mode int) []byte {
	t.Helper()
	raw := encodeRecordBatchV2(records)
	payload := raw[61:]

	var codec int16
	var compressed []byte

	switch mode {
	case 0:
		return raw
	case 1: // gzip
		codec = 1
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		if _, err := zw.Write(payload); err != nil {
			t.Fatalf("gzip write: %v", err)
		}
		if err := zw.Close(); err != nil {
			t.Fatalf("gzip close: %v", err)
		}
		compressed = buf.Bytes()
	case 2: // xerial snappy (multi-chunk when len > 16)
		codec = 2
		compressed = encodeXerialSnappy(payload, 16)
	case 20: // raw snappy block
		codec = 2
		compressed = snappy.Encode(nil, payload)
	case 3: // lz4
		codec = 3
		var buf bytes.Buffer
		lw := lz4.NewWriter(&buf)
		if _, err := lw.Write(payload); err != nil {
			t.Fatalf("lz4 write: %v", err)
		}
		if err := lw.Close(); err != nil {
			t.Fatalf("lz4 close: %v", err)
		}
		compressed = buf.Bytes()
	case 4: // zstd
		codec = 4
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatalf("zstd new writer: %v", err)
		}
		compressed = enc.EncodeAll(payload, nil)
		_ = enc.Close()
	default:
		codec = int16(mode)
		compressed = payload
	}

	out := make([]byte, 61+len(compressed))
	copy(out[:61], raw[:61])
	binary.BigEndian.PutUint32(out[8:12], uint32(len(out)-12))
	binary.BigEndian.PutUint16(out[21:23], uint16(codec))
	copy(out[61:], compressed)
	crc := crc32.Checksum(out[21:], crc32cTable)
	binary.BigEndian.PutUint32(out[17:21], crc)
	return out
}

func encodeXerialSnappy(src []byte, chunkSize int) []byte {
	var out bytes.Buffer
	out.Write(xerialSnappyMagic)
	_ = binary.Write(&out, binary.BigEndian, uint32(1)) // version
	_ = binary.Write(&out, binary.BigEndian, uint32(1)) // compat version
	if chunkSize <= 0 {
		chunkSize = len(src)
	}
	for pos := 0; pos < len(src); {
		end := pos + chunkSize
		if end > len(src) {
			end = len(src)
		}
		blk := snappy.Encode(nil, src[pos:end])
		_ = binary.Write(&out, binary.BigEndian, int32(len(blk)))
		out.Write(blk)
		pos = end
	}
	return out.Bytes()
}

func encodeLegacyCompressedV1(t testing.TB, records []Record, mode int) []byte {
	t.Helper()
	inner := encodeMessageSetLegacy(records, 1)
	var codec byte
	var val []byte
	switch mode {
	case 1:
		codec = 1
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(inner)
		_ = zw.Close()
		val = buf.Bytes()
	case 2:
		codec = 2
		val = encodeXerialSnappy(inner, 24)
	case 20:
		codec = 2
		val = snappy.Encode(nil, inner)
	case 3:
		codec = 3
		var buf bytes.Buffer
		lw := lz4.NewWriter(&buf)
		_, _ = lw.Write(inner)
		_ = lw.Close()
		val = buf.Bytes()
	case 4:
		codec = 4
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatalf("zstd writer: %v", err)
		}
		val = enc.EncodeAll(inner, nil)
		_ = enc.Close()
	default:
		t.Fatalf("unexpected mode %d", mode)
	}

	body := newWireWriter(len(val) + 32)
	body.writeByte(1) // magic v1
	body.writeByte(codec)
	body.writeInt64(records[0].Timestamp)
	body.writeBytes(nil)
	body.writeBytes(val)

	crc := crc32.ChecksumIEEE(body.buf)
	w := newWireWriter(len(body.buf) + 16)
	w.writeInt64(0)
	w.writeInt32(int32(4 + len(body.buf)))
	w.writeUint32(crc)
	w.writeRaw(body.buf)
	return w.bytes()
}

func TestCompressionCodecsRecordBatchAndLegacy(t *testing.T) {
	now := time.Now().UnixMilli()
	sample := []Record{
		{
			Offset:    0,
			Timestamp: now,
			Key:       []byte("k-1"),
			Value:     []byte(`{"event":"created","payload":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`),
			Headers:   []Header{{Key: "codec", Value: []byte("test")}},
		},
		{
			Offset:    1,
			Timestamp: now + 5,
			Key:       []byte("k-2"),
			Value:     []byte(`{"event":"updated","payload":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`),
		},
	}

	cases := []struct {
		name string
		mode int
	}{
		{"gzip", 1},
		{"snappy_xerial_multichunk", 2},
		{"snappy_raw", 20},
		{"lz4", 3},
		{"zstd", 4},
	}

	for _, tc := range cases {
		t.Run("v2/"+tc.name, func(t *testing.T) {
			frame := encodeRecordBatchV2WithCodec(t, sample, tc.mode)
			got, code, err := decodeRecords(frame)
			if err != nil || code != ErrNone {
				t.Fatalf("decode v2 %s failed: code=%d err=%v", tc.name, code, err)
			}
			if len(got) != len(sample) {
				t.Fatalf("len=%d want %d", len(got), len(sample))
			}
			for i := range sample {
				if string(got[i].Key) != string(sample[i].Key) || string(got[i].Value) != string(sample[i].Value) {
					t.Fatalf("rec[%d] mismatch: got (%q,%q)", i, got[i].Key, got[i].Value)
				}
			}
			if len(got[0].Headers) != 1 || got[0].Headers[0].Key != "codec" || string(got[0].Headers[0].Value) != "test" {
				t.Fatalf("headers lost: %+v", got[0].Headers)
			}
		})

		t.Run("legacy_v1/"+tc.name, func(t *testing.T) {
			frame := encodeLegacyCompressedV1(t, sample, tc.mode)
			got, code, err := decodeRecords(frame)
			if err != nil || code != ErrNone {
				t.Fatalf("decode legacy v1 %s failed: code=%d err=%v", tc.name, code, err)
			}
			if len(got) != len(sample) {
				t.Fatalf("len=%d want %d", len(got), len(sample))
			}
			for i := range sample {
				if string(got[i].Key) != string(sample[i].Key) || string(got[i].Value) != string(sample[i].Value) {
					t.Fatalf("legacy rec[%d] mismatch: got (%q,%q)", i, got[i].Key, got[i].Value)
				}
			}
		})
	}
}

func TestCompressionCodecsOOMAndErrors(t *testing.T) {
	// Unsupported codec 5 -> ErrUnsupportedCompression
	_, code, err := decompressPayload(5, []byte("abc"))
	if err == nil || code != ErrUnsupportedCompression {
		t.Fatalf("unsupported codec: code=%d err=%v", code, err)
	}

	// Truncated xerial header -> ErrCorruptMessage
	_, code, err = decompressPayload(2, append([]byte(nil), xerialSnappyMagic...))
	if err == nil || code != ErrCorruptMessage {
		t.Fatalf("truncated xerial: code=%d err=%v", code, err)
	}

	// Malicious raw snappy varint claiming 100 MiB (> maxFrameBytes) -> ErrRecordListTooLarge without allocating
	var hugeVarint [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hugeVarint[:], uint64(maxFrameBytes+1024))
	_, code, err = decompressPayload(2, hugeVarint[:n])
	if err == nil || code != ErrRecordListTooLarge {
		t.Fatalf("raw snappy OOM guard: code=%d err=%v", code, err)
	}

	// Malicious xerial snappy chunk claiming > maxFrameBytes -> ErrRecordListTooLarge
	var xerialBomb bytes.Buffer
	xerialBomb.Write(xerialSnappyMagic)
	_ = binary.Write(&xerialBomb, binary.BigEndian, uint32(1))
	_ = binary.Write(&xerialBomb, binary.BigEndian, uint32(1))
	_ = binary.Write(&xerialBomb, binary.BigEndian, int32(n))
	xerialBomb.Write(hugeVarint[:n])
	_, code, err = decompressPayload(2, xerialBomb.Bytes())
	if err == nil || code != ErrRecordListTooLarge {
		t.Fatalf("xerial snappy OOM guard: code=%d err=%v", code, err)
	}

	// Corrupt LZ4 / Zstd payloads -> ErrCorruptMessage
	_, code, err = decompressPayload(3, []byte{0xff, 0x00, 0x01, 0x02})
	if err == nil || code != ErrCorruptMessage {
		t.Fatalf("corrupt lz4: code=%d err=%v", code, err)
	}
	_, code, err = decompressPayload(4, []byte{0xff, 0x00, 0x01, 0x02})
	if err == nil || code != ErrCorruptMessage {
		t.Fatalf("corrupt zstd: code=%d err=%v", code, err)
	}
}

func TestWireProduceFetchAllCodecs(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	modes := []struct {
		name string
		mode int
	}{
		{"snappy-xerial", 2},
		{"snappy-raw", 20},
		{"lz4", 3},
		{"zstd", 4},
	}

	now := time.Now().UnixMilli()
	for i, m := range modes {
		batch := encodeRecordBatchV2WithCodec(t, []Record{
			{Offset: 0, Timestamp: now + int64(i), Key: []byte(m.name), Value: []byte("payload-" + m.name)},
		}, m.mode)
		pw := newWireWriter(256)
		pw.writeCompactNullableString(nil)
		pw.writeInt16(1)
		pw.writeInt32(5000)
		pw.writeArrayLen(true, 1)
		pw.writeCompactString("codecs-topic")
		pw.writeArrayLen(true, 1)
		pw.writeInt32(0)
		pw.writeCompactBytes(batch)
		pw.writeByte(0)
		pw.writeByte(0)
		pw.writeByte(0)
		resp := cli.roundTrip(t, APIProduce, 9, "codec-prod", pw.bytes())
		r := newWireReader(resp)
		_ = r.skipTaggedFields()
		_, _ = r.readArrayLen(true)
		_, _ = r.readCompactString()
		_, _ = r.readArrayLen(true)
		_, _ = r.readInt32()
		code, _ := r.readInt16()
		baseOff, _ := r.readInt64()
		if code != ErrNone || baseOff != int64(i) {
			t.Fatalf("produce %s: code=%d baseOff=%d want %d", m.name, code, baseOff, i)
		}
	}

	// Fetch all 4 records back
	fw := newWireWriter(128)
	fw.writeInt32(-1)
	fw.writeInt32(200)
	fw.writeInt32(1)
	fw.writeInt32(1024 * 1024)
	fw.writeInt8(0)
	fw.writeInt32(0)
	fw.writeInt32(-1)
	fw.writeArrayLen(false, 1)
	fw.writeString("codecs-topic")
	fw.writeArrayLen(false, 1)
	fw.writeInt32(0)
	fw.writeInt32(-1)
	fw.writeInt64(0)
	fw.writeInt64(0)
	fw.writeInt32(512 * 1024)
	fw.writeArrayLen(false, 0)
	fw.writeString("")
	fResp := cli.roundTrip(t, APIFetch, 11, "codec-cons", fw.bytes())
	fr := newWireReader(fResp)
	_, _ = fr.readInt32()
	_, _ = fr.readInt16()
	_, _ = fr.readInt32()
	_, _ = fr.readArrayLen(false)
	_, _ = fr.readString()
	_, _ = fr.readArrayLen(false)
	_, _ = fr.readInt32()
	pErr, _ := fr.readInt16()
	hwm, _ := fr.readInt64()
	_, _ = fr.readInt64()
	_, _ = fr.readInt64()
	_, _ = fr.readArrayLen(false)
	_, _ = fr.readInt32()
	rawBatch, _ := fr.readBytes()
	if pErr != ErrNone || hwm != 4 {
		t.Fatalf("fetch codecs: pErr=%d hwm=%d", pErr, hwm)
	}
	recs, decCode, decErr := decodeRecords(rawBatch)
	if decErr != nil || decCode != ErrNone || len(recs) != 4 {
		t.Fatalf("decode fetched: code=%d err=%v len=%d", decCode, decErr, len(recs))
	}
	for i, m := range modes {
		if string(recs[i].Key) != m.name || string(recs[i].Value) != "payload-"+m.name {
			t.Fatalf("rec[%d] got (%q,%q) want (%q,%q)", i, recs[i].Key, recs[i].Value, m.name, "payload-"+m.name)
		}
	}
}

func TestWireCreatePartitions(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{"fsync": "always"})
	defer func() { _ = svc.Stop(context.Background()) }()

	_, _, err := svc.logs.CreateTopic("growable", 2)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	callCreateParts := func(ver int16, topic string, count int32, validateOnly bool) (int16, string) {
		flex := isFlexibleRequest(APICreatePartitions, ver)
		w := newWireWriter(128)
		w.writeArrayLen(flex, 1)
		w.writeFlexString(flex, topic)
		w.writeInt32(count)
		w.writeArrayLen(flex, -1) // null assignments
		w.writeFlexTags(flex)
		w.writeInt32(5000)
		w.writeBool(validateOnly)
		w.writeFlexTags(flex)

		resp := cli.roundTrip(t, APICreatePartitions, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32() // throttle
		cnt, _ := r.readArrayLen(flex)
		if cnt != 1 {
			t.Fatalf("CreatePartitions v%d expected 1 result, got %d", ver, cnt)
		}
		name, _ := r.readFlexString(flex)
		code, _ := r.readInt16()
		msg, _, _ := r.readFlexNullableString(flex)
		_ = r.skipFlexTags(flex)
		_ = r.skipFlexTags(flex)
		if name != topic {
			t.Fatalf("name=%q want %q", name, topic)
		}
		return code, msg
	}

	// validate_only=true does not mutate
	if code, _ := callCreateParts(0, "growable", 4, true); code != ErrNone {
		t.Fatalf("validate_only grow failed: code=%d", code)
	}
	if topic, _ := svc.logs.GetTopic("growable"); topic.NumPartitions != 2 {
		t.Fatalf("validate_only mutated partitions to %d", topic.NumPartitions)
	}

	// Reject shrinking and equal count
	if code, _ := callCreateParts(3, "growable", 1, false); code != ErrInvalidPartitions {
		t.Fatalf("shrink code=%d want ErrInvalidPartitions(%d)", code, ErrInvalidPartitions)
	}
	if code, _ := callCreateParts(3, "growable", 2, false); code != ErrInvalidPartitions {
		t.Fatalf("same count code=%d want ErrInvalidPartitions(%d)", code, ErrInvalidPartitions)
	}
	if code, _ := callCreateParts(2, "missing-topic", 4, false); code != ErrUnknownTopicOrPartition {
		t.Fatalf("missing topic code=%d want ErrUnknownTopicOrPartition", code)
	}

	// Actual grow 2 -> 4 via v3 (flex)
	if code, msg := callCreateParts(3, "growable", 4, false); code != ErrNone {
		t.Fatalf("grow 2->4 failed: code=%d msg=%q", code, msg)
	}

	// Produce to new partition 3
	_, off, code, err := svc.logs.Append("growable", 3, []Record{{Key: []byte("p3"), Value: []byte("hello-p3")}})
	if err != nil || code != ErrNone || off != 0 {
		t.Fatalf("append to new partition 3: off=%d code=%d err=%v", off, code, err)
	}

	// Concurrent Metadata/Produce while growing 4 -> 6 (race detector verification)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _, _, _ = svc.logs.Append("growable", 0, []Record{{Value: []byte("race")}})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if tp, ok := svc.logs.GetTopic("growable"); ok {
				_ = tp.NumPartitions
				_ = len(tp.Partitions)
			}
		}
	}()
	if c, _ := callCreateParts(2, "growable", 6, false); c != ErrNone {
		t.Fatalf("concurrent grow 4->6 failed: code=%d", c)
	}
	wg.Wait()

	// Restart broker and verify 6 partitions & partition 3 record persist
	cli.close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	svc2 := startTestBroker(t, dir, map[string]any{"fsync": "always"})
	defer func() { _ = svc2.Stop(context.Background()) }()

	tp, ok := svc2.logs.GetTopic("growable")
	if !ok || tp.NumPartitions != 6 {
		t.Fatalf("after restart: ok=%v partitions=%d want 6", ok, tp.NumPartitions)
	}
	recs, _, _, rCode := tp.Partitions[3].Read(0, 1024, 10)
	if rCode != ErrNone || len(recs) != 1 || string(recs[0].Value) != "hello-p3" {
		t.Fatalf("after restart partition 3 records: code=%d recs=%+v", rCode, recs)
	}
}

func TestWireConfigsAdminAPIs(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{
		"num_partitions": 2,
		"retention_mb":   64,
		"retention_ms":   3600000,
		"fsync":          "none",
	})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	// 1. CreateTopics v5 with initial topic config retention.ms=120000
	ct := newWireWriter(256)
	ct.writeArrayLen(true, 1)
	ct.writeCompactString("cfg-topic")
	ct.writeInt32(2)
	ct.writeInt16(1)
	ct.writeArrayLen(true, 0) // assignments
	ct.writeArrayLen(true, 1) // configs
	ct.writeCompactString("retention.ms")
	ct.writeCompactNullableString(strPtr("120000"))
	ct.writeByte(0)
	ct.writeByte(0)
	ct.writeInt32(5000)
	ct.writeBool(false)
	ct.writeByte(0)
	ctResp := cli.roundTrip(t, APICreateTopics, 5, "admin", ct.bytes())
	ctr := newWireReader(ctResp)
	_ = ctr.skipTaggedFields()
	_, _ = ctr.readInt32()
	_, _ = ctr.readArrayLen(true)
	_, _ = ctr.readCompactString()
	if code, _ := ctr.readInt16(); code != ErrNone {
		t.Fatalf("CreateTopics with configs code=%d", code)
	}

	describeCfg := func(ver int16, resType int8, resName string, filterKeys []string) (int16, map[string]struct {
		val    string
		source int8
		isDef  bool
		doc    string
	}) {
		flex := isFlexibleRequest(APIDescribeConfigs, ver)
		w := newWireWriter(128)
		w.writeArrayLen(flex, 1)
		w.writeInt8(resType)
		w.writeFlexString(flex, resName)
		if filterKeys == nil {
			w.writeArrayLen(flex, -1)
		} else {
			w.writeArrayLen(flex, len(filterKeys))
			for _, k := range filterKeys {
				w.writeFlexString(flex, k)
			}
		}
		w.writeFlexTags(flex)
		if ver >= 1 {
			w.writeBool(true) // include_synonyms
		}
		if ver >= 3 {
			w.writeBool(true) // include_documentation
		}
		w.writeFlexTags(flex)

		resp := cli.roundTrip(t, APIDescribeConfigs, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32() // throttle
		cnt, _ := r.readArrayLen(flex)
		if cnt != 1 {
			t.Fatalf("DescribeConfigs v%d count=%d", ver, cnt)
		}
		code, _ := r.readInt16()
		_, _, _ = r.readFlexNullableString(flex)
		_, _ = r.readInt8()
		_, _ = r.readFlexString(flex)
		cc, _ := r.readArrayLen(flex)
		out := make(map[string]struct {
			val    string
			source int8
			isDef  bool
			doc    string
		}, cc)
		for i := 0; i < cc; i++ {
			k, _ := r.readFlexString(flex)
			v, _, _ := r.readFlexNullableString(flex)
			_, _ = r.readBool() // read_only
			var isDef bool
			var src int8
			if ver == 0 {
				isDef, _ = r.readBool()
			} else {
				src, _ = r.readInt8()
			}
			_, _ = r.readBool() // is_sensitive
			if ver >= 1 {
				sc, _ := r.readArrayLen(flex)
				for sIdx := 0; sIdx < sc; sIdx++ {
					_, _ = r.readFlexString(flex)
					_, _, _ = r.readFlexNullableString(flex)
					_, _ = r.readInt8()
					_ = r.skipFlexTags(flex)
				}
			}
			var doc string
			if ver >= 3 {
				_, _ = r.readInt8() // config_type
				doc, _, _ = r.readFlexNullableString(flex)
			}
			_ = r.skipFlexTags(flex)
			out[k] = struct {
				val    string
				source int8
				isDef  bool
				doc    string
			}{val: v, source: src, isDef: isDef, doc: doc}
		}
		return code, out
	}

	// 2. DescribeConfigs v0 (is_default), v1 (synonyms), v4 (flex + docs)
	code0, cfgs0 := describeCfg(0, configResourceTopic, "cfg-topic", nil)
	if code0 != ErrNone || cfgs0["retention.ms"].val != "120000" || cfgs0["retention.ms"].isDef {
		t.Fatalf("DescribeConfigs v0 unexpected: code=%d retention.ms=%+v", code0, cfgs0["retention.ms"])
	}
	if cfgs0["cleanup.policy"].val != "delete" || !cfgs0["cleanup.policy"].isDef {
		t.Fatalf("DescribeConfigs v0 cleanup.policy=%+v", cfgs0["cleanup.policy"])
	}

	code4, cfgs4 := describeCfg(4, configResourceTopic, "cfg-topic", []string{"retention.ms", "num.partitions"})
	if code4 != ErrNone || len(cfgs4) != 2 || cfgs4["retention.ms"].source != configSourceDynamicTopic || cfgs4["num.partitions"].val != "2" || cfgs4["retention.ms"].doc == "" {
		t.Fatalf("DescribeConfigs v4 filtered unexpected: code=%d cfgs=%+v", code4, cfgs4)
	}

	// Broker config via DescribeConfigs v4
	bCode, bCfgs := describeCfg(4, configResourceBroker, "1", nil)
	if bCode != ErrNone || bCfgs["num.partitions"].val != "2" || bCfgs["retention.ms"].val != "3600000" {
		t.Fatalf("DescribeConfigs broker unexpected: code=%d cfgs=%+v", bCode, bCfgs)
	}

	// Unknown topic
	if uCode, _ := describeCfg(4, configResourceTopic, "no-such-topic", nil); uCode != ErrUnknownTopicOrPartition {
		t.Fatalf("DescribeConfigs unknown topic code=%d", uCode)
	}

	// 3. AlterConfigs v2 (flex): validate_only + invalid + real update
	alterCfg := func(ver int16, topic string, kv map[string]*string, validateOnly bool) int16 {
		flex := isFlexibleRequest(APIAlterConfigs, ver)
		w := newWireWriter(256)
		w.writeArrayLen(flex, 1)
		w.writeInt8(configResourceTopic)
		w.writeFlexString(flex, topic)
		w.writeArrayLen(flex, len(kv))
		for k, v := range kv {
			w.writeFlexString(flex, k)
			w.writeFlexNullableString(flex, v)
			w.writeFlexTags(flex)
		}
		w.writeFlexTags(flex)
		w.writeBool(validateOnly)
		w.writeFlexTags(flex)
		resp := cli.roundTrip(t, APIAlterConfigs, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32()
		_, _ = r.readArrayLen(flex)
		code, _ := r.readInt16()
		return code
	}

	if c := alterCfg(2, "cfg-topic", map[string]*string{"retention.ms": strPtr("not-a-number")}, false); c != ErrInvalidConfig {
		t.Fatalf("AlterConfigs invalid config code=%d want %d", c, ErrInvalidConfig)
	}
	if c := alterCfg(2, "cfg-topic", map[string]*string{"retention.ms": strPtr("999999")}, true); c != ErrNone {
		t.Fatalf("AlterConfigs validate_only code=%d", c)
	}
	if _, cfgs := describeCfg(4, configResourceTopic, "cfg-topic", []string{"retention.ms"}); cfgs["retention.ms"].val != "120000" {
		t.Fatalf("AlterConfigs validate_only mutated config: %+v", cfgs)
	}
	if c := alterCfg(2, "cfg-topic", map[string]*string{
		"retention.ms":    strPtr("60000"),
		"retention.bytes": strPtr("10485760"),
	}, false); c != ErrNone {
		t.Fatalf("AlterConfigs real code=%d", c)
	}

	// 4. IncrementalAlterConfigs v1 (flex): SET + DELETE
	incAlter := func(ver int16, topic string, ops []ConfigAlterOp, validateOnly bool) int16 {
		flex := isFlexibleRequest(APIIncrementalAlterConfigs, ver)
		w := newWireWriter(256)
		w.writeArrayLen(flex, 1)
		w.writeInt8(configResourceTopic)
		w.writeFlexString(flex, topic)
		w.writeArrayLen(flex, len(ops))
		for _, op := range ops {
			w.writeFlexString(flex, op.Name)
			w.writeInt8(op.Op)
			w.writeFlexNullableString(flex, op.Value)
			w.writeFlexTags(flex)
		}
		w.writeFlexTags(flex)
		w.writeBool(validateOnly)
		w.writeFlexTags(flex)
		resp := cli.roundTrip(t, APIIncrementalAlterConfigs, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32()
		_, _ = r.readArrayLen(flex)
		code, _ := r.readInt16()
		return code
	}

	if c := incAlter(1, "cfg-topic", []ConfigAlterOp{
		{Name: "retention.ms", Op: ConfigOpSet, Value: strPtr("45000")},
		{Name: "cleanup.policy", Op: ConfigOpSet, Value: strPtr("compact")},
		{Name: "cleanup.policy", Op: ConfigOpAppend, Value: strPtr("delete")},
		{Name: "retention.bytes", Op: ConfigOpDelete},
	}, false); c != ErrNone {
		t.Fatalf("IncrementalAlterConfigs code=%d", c)
	}

	_, cfgsAfter := describeCfg(4, configResourceTopic, "cfg-topic", nil)
	if cfgsAfter["retention.ms"].val != "45000" || cfgsAfter["cleanup.policy"].val != "compact,delete" {
		t.Fatalf("after IncrementalAlterConfigs: %+v", cfgsAfter)
	}
	if cfgsAfter["retention.bytes"].source != configSourceDefault {
		t.Fatalf("deleted retention.bytes should revert to default, got %+v", cfgsAfter["retention.bytes"])
	}

	// 5. Verify persistence across broker restart
	cli.close()
	_ = svc.Stop(context.Background())

	svc2 := startTestBroker(t, dir, map[string]any{
		"num_partitions": 2,
		"retention_mb":   64,
		"retention_ms":   3600000,
		"fsync":          "none",
	})
	defer func() { _ = svc2.Stop(context.Background()) }()

	tp, ok := svc2.logs.GetTopic("cfg-topic")
	if !ok || tp.Configs["retention.ms"] != "45000" || tp.Configs["cleanup.policy"] != "compact,delete" {
		t.Fatalf("persisted topic configs lost across restart: ok=%v cfg=%+v", ok, tp.Configs)
	}
}

func TestWireDeleteGroups(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	// Create an active group (non-empty) and an empty group with committed offsets.
	joinRes := svc.groups.JoinGroup("active-grp", "", nil, "c1", "127.0.0.1", "consumer", 30000, []JoinProtocol{{Name: "range"}})
	if joinRes.ErrorCode != ErrNone {
		t.Fatalf("join failed: %d", joinRes.ErrorCode)
	}
	svc.groups.CommitOffset("empty-grp", "orders", 0, 5, "ckpt")

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	deleteGroups := func(ver int16, gids []string) map[string]int16 {
		flex := isFlexibleRequest(APIDeleteGroups, ver)
		w := newWireWriter(128)
		w.writeArrayLen(flex, len(gids))
		for _, g := range gids {
			w.writeFlexString(flex, g)
		}
		w.writeFlexTags(flex)
		resp := cli.roundTrip(t, APIDeleteGroups, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32() // throttle
		n, _ := r.readArrayLen(flex)
		out := make(map[string]int16, n)
		for i := 0; i < n; i++ {
			gid, _ := r.readFlexString(flex)
			code, _ := r.readInt16()
			_ = r.skipFlexTags(flex)
			out[gid] = code
		}
		return out
	}

	// v2 (flex): non-empty rejected with 68, unknown rejected with 69, empty deleted with 0
	res := deleteGroups(2, []string{"active-grp", "missing-grp", "empty-grp"})
	if res["active-grp"] != ErrNonEmptyGroup {
		t.Fatalf("active-grp code=%d want ErrNonEmptyGroup(%d)", res["active-grp"], ErrNonEmptyGroup)
	}
	if res["missing-grp"] != ErrGroupIDNotFound {
		t.Fatalf("missing-grp code=%d want ErrGroupIDNotFound(%d)", res["missing-grp"], ErrGroupIDNotFound)
	}
	if res["empty-grp"] != ErrNone {
		t.Fatalf("empty-grp code=%d want ErrNone", res["empty-grp"])
	}

	// Leave active-grp so it becomes Empty, then delete via v0 (non-flex)
	svc.groups.LeaveGroup("active-grp", []string{joinRes.MemberID})
	res2 := deleteGroups(0, []string{"active-grp"})
	if res2["active-grp"] != ErrNone {
		t.Fatalf("active-grp after leave code=%d want ErrNone", res2["active-grp"])
	}

	// Verify offsets.json persistence across restart
	cli.close()
	_ = svc.Stop(context.Background())

	svc2 := startTestBroker(t, dir, map[string]any{"fsync": "none"})
	defer func() { _ = svc2.Stop(context.Background()) }()
	if cnt := svc2.groups.GroupCount(); cnt != 0 {
		t.Fatalf("expected 0 groups after restart, got %d", cnt)
	}
}

func TestWireDeleteRecords(t *testing.T) {
	dir := t.TempDir()
	svc := startTestBroker(t, dir, map[string]any{"fsync": "always"})
	defer func() { _ = svc.Stop(context.Background()) }()

	// Create topic with tiny segment.bytes so we get multiple sealed segments.
	tp, code, err := svc.logs.CreateTopicWithConfigs("trim-topic", 1, map[string]string{
		"segment.bytes": "256",
	})
	if err != nil || code != ErrNone {
		t.Fatalf("create topic: code=%d err=%v", code, err)
	}

	payload := bytes.Repeat([]byte("x"), 100)
	for i := 0; i < 10; i++ {
		_, _, appCode, appErr := svc.logs.Append("trim-topic", 0, []Record{
			{Timestamp: time.Now().UnixMilli(), Key: []byte(fmt.Sprintf("k-%d", i)), Value: payload},
		})
		if appErr != nil || appCode != ErrNone {
			t.Fatalf("append %d: code=%d err=%v", i, appCode, appErr)
		}
	}

	pl := tp.Partitions[0]
	pl.mu.RLock()
	segCountBefore := len(pl.segments)
	pl.mu.RUnlock()
	if segCountBefore < 3 {
		t.Fatalf("expected >= 3 segments before DeleteRecords, got %d", segCountBefore)
	}

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	deleteRecords := func(ver int16, topic string, part int32, offset int64) (int64, int16) {
		flex := isFlexibleRequest(APIDeleteRecords, ver)
		w := newWireWriter(128)
		w.writeArrayLen(flex, 1)
		w.writeFlexString(flex, topic)
		w.writeArrayLen(flex, 1)
		w.writeInt32(part)
		w.writeInt64(offset)
		w.writeFlexTags(flex)
		w.writeFlexTags(flex)
		w.writeInt32(5000)
		w.writeFlexTags(flex)
		resp := cli.roundTrip(t, APIDeleteRecords, ver, "admin", w.bytes())
		r := newWireReader(resp)
		_ = r.skipFlexTags(flex)
		_, _ = r.readInt32() // throttle
		_, _ = r.readArrayLen(flex)
		_, _ = r.readFlexString(flex)
		_, _ = r.readArrayLen(flex)
		_, _ = r.readInt32()
		lwm, _ := r.readInt64()
		errCode, _ := r.readInt16()
		return lwm, errCode
	}

	// Reject offset > LEO (10)
	if lwm, c := deleteRecords(2, "trim-topic", 0, 11); c != ErrOffsetOutOfRange || lwm != -1 {
		t.Fatalf("offset > LEO: lwm=%d code=%d want -1, ErrOffsetOutOfRange", lwm, c)
	}

	// Delete up to offset 6 via v2 (flex) -> drops sealed segments below 6 and sets lowWatermark=6
	lwm, c := deleteRecords(2, "trim-topic", 0, 6)
	if c != ErrNone || lwm != 6 {
		t.Fatalf("DeleteRecords(6): lwm=%d code=%d", lwm, c)
	}

	pl.mu.RLock()
	segCountAfter := len(pl.segments)
	pl.mu.RUnlock()
	if segCountAfter >= segCountBefore {
		t.Fatalf("expected sealed segments dropped: before=%d after=%d", segCountBefore, segCountAfter)
	}

	// Reading below lowWatermark returns ErrOffsetOutOfRange; reading at 6 returns 4 records (6..9)
	if _, _, _, rc := pl.Read(5, 1024*1024, 10); rc != ErrOffsetOutOfRange {
		t.Fatalf("read below lowWatermark: code=%d want ErrOffsetOutOfRange", rc)
	}
	recs, base, next, rc := pl.Read(6, 1024*1024, 10)
	if rc != ErrNone || base != 6 || next != 10 || len(recs) != 4 || recs[0].Offset != 6 {
		t.Fatalf("read at lowWatermark: code=%d base=%d next=%d len=%d", rc, base, next, len(recs))
	}

	// Restart broker and confirm lowWatermark=6 persisted
	cli.close()
	_ = svc.Stop(context.Background())

	svc2 := startTestBroker(t, dir, map[string]any{"fsync": "always"})
	defer func() { _ = svc2.Stop(context.Background()) }()

	tp2, _ := svc2.logs.GetTopic("trim-topic")
	base2, next2, _, _ := tp2.Partitions[0].Watermarks()
	if base2 != 6 || next2 != 10 {
		t.Fatalf("after restart watermarks: base=%d next=%d want 6, 10", base2, next2)
	}

	// DeleteRecords with offset=-1 via v0 (non-flex) advances lowWatermark to LEO (10)
	cli2 := dialWire(t, svc2.Addr())
	defer cli2.close()
	w := newWireWriter(128)
	w.writeArrayLen(false, 1)
	w.writeString("trim-topic")
	w.writeArrayLen(false, 1)
	w.writeInt32(0)
	w.writeInt64(-1)
	w.writeInt32(5000)
	resp := cli2.roundTrip(t, APIDeleteRecords, 0, "admin", w.bytes())
	r := newWireReader(resp)
	_, _ = r.readInt32()
	_, _ = r.readArrayLen(false)
	_, _ = r.readString()
	_, _ = r.readArrayLen(false)
	_, _ = r.readInt32()
	lwmEnd, _ := r.readInt64()
	endCode, _ := r.readInt16()
	if endCode != ErrNone || lwmEnd != 10 {
		t.Fatalf("DeleteRecords(-1): lwm=%d code=%d want 10, 0", lwmEnd, endCode)
	}
}

func TestWireDescribeCluster(t *testing.T) {
	svc := startTestBroker(t, t.TempDir(), map[string]any{"fsync": "none"})
	defer func() { _ = svc.Stop(context.Background()) }()

	cli := dialWire(t, svc.Addr())
	defer cli.close()

	for _, ver := range []int16{0, 1} {
		t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
			w := newWireWriter(32)
			w.writeBool(false) // include_cluster_authorized_operations
			if ver >= 1 {
				w.writeInt8(1) // endpoint_type = brokers
			}
			w.writeByte(0) // root tags

			resp := cli.roundTrip(t, APIDescribeCluster, ver, "admin", w.bytes())
			r := newWireReader(resp)
			if err := r.skipTaggedFields(); err != nil {
				t.Fatalf("header tags: %v", err)
			}
			_, _ = r.readInt32() // throttle
			code, _ := r.readInt16()
			_, _, _ = r.readCompactNullableString()
			if ver >= 1 {
				ep, _ := r.readInt8()
				if ep != 1 {
					t.Fatalf("endpoint_type=%d want 1", ep)
				}
			}
			clusterID, _ := r.readCompactString()
			controllerID, _ := r.readInt32()
			bCnt, _ := r.readArrayLen(true)
			if code != ErrNone || clusterID != brokerClusterID || controllerID != brokerNodeID || bCnt != 1 {
				t.Fatalf("DescribeCluster v%d mismatch: code=%d cluster=%q controller=%d brokers=%d", ver, code, clusterID, controllerID, bCnt)
			}
			bID, _ := r.readInt32()
			host, _ := r.readCompactString()
			port, _ := r.readInt32()
			_, _, _ = r.readCompactNullableString()
			_ = r.skipTaggedFields()
			_, _ = r.readInt32() // authorized ops
			_ = r.skipTaggedFields()
			if bID != brokerNodeID || host != "127.0.0.1" || int(port) != svc.opts.Port {
				t.Fatalf("broker mismatch: id=%d host=%q port=%d want %d", bID, host, port, svc.opts.Port)
			}
		})
	}
}

func TestTimeBasedRetention(t *testing.T) {
	dir := t.TempDir()
	// Broker default retention_ms = 60000 (60s)
	svc := startTestBroker(t, dir, map[string]any{
		"retention_ms": 60000,
		"fsync":        "none",
	})
	defer func() { _ = svc.Stop(context.Background()) }()

	// Topic 1: inherits broker default retention_ms=60000
	tDefault, _, err := svc.logs.CreateTopicWithConfigs("ret-default", 1, map[string]string{
		"segment.bytes": "200",
	})
	if err != nil {
		t.Fatalf("create ret-default: %v", err)
	}
	// Topic 2: per-topic retention.ms = -1 (disabled, overrides broker default)
	tDisabled, _, err := svc.logs.CreateTopicWithConfigs("ret-disabled", 1, map[string]string{
		"segment.bytes": "200",
		"retention.ms":  "-1",
	})
	if err != nil {
		t.Fatalf("create ret-disabled: %v", err)
	}
	// Topic 3: per-topic shorter retention.ms = 10000 (10s)
	tShort, _, err := svc.logs.CreateTopicWithConfigs("ret-short", 1, map[string]string{
		"segment.bytes": "200",
		"retention.ms":  "10000",
	})
	if err != nil {
		t.Fatalf("create ret-short: %v", err)
	}

	now := time.Now()
	oldTs := now.Add(-120 * time.Second).UnixMilli()   // 120s old (expired for both 60s and 10s)
	midTs := now.Add(-30 * time.Second).UnixMilli()    // 30s old (expired for 10s, kept for 60s)
	freshTs := now.Add(-1 * time.Second).UnixMilli()   // 1s old (active head segment)
	blob := bytes.Repeat([]byte("a"), 220)

	appendThreeSegs := func(topic string) {
		for _, ts := range []int64{oldTs, midTs, freshTs} {
			if _, _, code, err := svc.logs.Append(topic, 0, []Record{{Timestamp: ts, Value: blob}}); err != nil || code != ErrNone {
				t.Fatalf("append %s: code=%d err=%v", topic, code, err)
			}
		}
	}
	appendThreeSegs("ret-default")
	appendThreeSegs("ret-disabled")
	appendThreeSegs("ret-short")

	// Enforce time retention deterministically at `now`
	svc.logs.EnforceTimeRetention(now)

	// ret-default (60s): oldTs segment dropped, midTs and freshTs kept -> baseOffset == 1, 2 segments
	baseDef, nextDef, _, _ := tDefault.Partitions[0].Watermarks()
	if baseDef != 1 || nextDef != 3 {
		t.Fatalf("ret-default watermarks=(%d,%d) want (1,3)", baseDef, nextDef)
	}

	// ret-disabled (-1): nothing dropped -> baseOffset == 0, 3 segments
	baseDis, nextDis, _, _ := tDisabled.Partitions[0].Watermarks()
	if baseDis != 0 || nextDis != 3 {
		t.Fatalf("ret-disabled watermarks=(%d,%d) want (0,3)", baseDis, nextDis)
	}

	// ret-short (10s): oldTs and midTs dropped, active head (freshTs) kept -> baseOffset == 2, 1 segment
	baseShort, nextShort, _, _ := tShort.Partitions[0].Watermarks()
	if baseShort != 2 || nextShort != 3 {
		t.Fatalf("ret-short watermarks=(%d,%d) want (2,3)", baseShort, nextShort)
	}

	// Verify old .log files were physically deleted from disk for ret-short
	partDir := filepath.Join(dir, "topics", "ret-short", "0")
	entries, err := os.ReadDir(partDir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	logFiles := 0
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".log" {
			logFiles++
		}
	}
	if logFiles != 1 {
		t.Fatalf("expected 1 remaining .log file in %s, got %d", partDir, logFiles)
	}

	// Even when active head segment is also older than retention_ms, active head must stay intact!
	svc.logs.EnforceTimeRetention(now.Add(10 * time.Minute))
	baseStill, nextStill, _, _ := tShort.Partitions[0].Watermarks()
	if baseStill != 2 || nextStill != 3 {
		t.Fatalf("active head segment must not be dropped: got (%d,%d)", baseStill, nextStill)
	}
}
