package mongo

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// --- Wire Protocol Test Client Helpers ---

type wireClient struct {
	conn   net.Conn
	r      *bufio.Reader
	reqSeq int32
}

func dialWire(t testing.TB, addr string) *wireClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return &wireClient{conn: conn, r: bufio.NewReader(conn)}
}

func (c *wireClient) Close() { _ = c.conn.Close() }

func (c *wireClient) opQuery(t testing.TB, fullColl string, query Doc) Doc {
	t.Helper()
	c.reqSeq++
	qBytes, err := MarshalBSON(query)
	if err != nil {
		t.Fatalf("marshal opQuery: %v", err)
	}
	// 16 header + 4 flags + cstring(fullColl) + 4 skip + 4 return + qBytes
	payload := make([]byte, 0, 16+4+len(fullColl)+1+8+len(qBytes))
	payload = append(payload, make([]byte, 16)...)
	payload = binary.LittleEndian.AppendUint32(payload, 0) // flags
	payload = append(payload, fullColl...)
	payload = append(payload, 0)
	payload = binary.LittleEndian.AppendUint32(payload, 0)          // skip
	payload = binary.LittleEndian.AppendUint32(payload, 0xffffffff) // return -1
	payload = append(payload, qBytes...)

	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(payload[4:8], uint32(c.reqSeq))
	binary.LittleEndian.PutUint32(payload[8:12], 0)
	binary.LittleEndian.PutUint32(payload[12:16], uint32(OpQuery))

	if _, err := c.conn.Write(payload); err != nil {
		t.Fatalf("write opQuery: %v", err)
	}

	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		t.Fatalf("read opReply header: %v", err)
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	respTo := int32(binary.LittleEndian.Uint32(hdr[8:12]))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != OpReply {
		t.Fatalf("expected OP_REPLY (1), got %d", opCode)
	}
	if respTo != c.reqSeq {
		t.Fatalf("expected responseTo=%d, got %d", c.reqSeq, respTo)
	}
	body := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, body); err != nil {
		t.Fatalf("read opReply body: %v", err)
	}
	// 4 flags + 8 cursorID + 4 startingFrom + 4 numberReturned = 20 bytes
	doc, err := UnmarshalBSON(body[20:])
	if err != nil {
		t.Fatalf("unmarshal opReply doc: %v", err)
	}
	return doc
}

func (c *wireClient) opMsg(t testing.TB, db string, body Doc) Doc {
	t.Helper()
	return c.opMsgWithSeq(t, db, body, "", nil)
}

func (c *wireClient) opMsgWithSeq(t testing.TB, db string, body Doc, seqIdent string, seqDocs []Doc) Doc {
	t.Helper()
	c.reqSeq++
	fullBody := body.Clone()
	if !fullBody.Has("$db") {
		fullBody.Set("$db", db)
	}
	bBytes, err := MarshalBSON(fullBody)
	if err != nil {
		t.Fatalf("marshal opMsg body: %v", err)
	}

	frame := make([]byte, 21, 21+len(bBytes)+64)
	frame = append(frame, bBytes...)

	if seqIdent != "" && len(seqDocs) > 0 {
		frame = append(frame, 1) // section kind 1
		seqStart := len(frame)
		frame = append(frame, 0, 0, 0, 0) // placeholder for seq size
		frame = append(frame, seqIdent...)
		frame = append(frame, 0)
		for _, sd := range seqDocs {
			frame, err = AppendBSONDoc(frame, sd)
			if err != nil {
				t.Fatalf("marshal seq doc: %v", err)
			}
		}
		binary.LittleEndian.PutUint32(frame[seqStart:seqStart+4], uint32(len(frame)-seqStart))
	}

	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(frame[4:8], uint32(c.reqSeq))
	binary.LittleEndian.PutUint32(frame[8:12], 0)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(OpMsg))
	binary.LittleEndian.PutUint32(frame[16:20], 0) // flagBits
	frame[20] = 0                                  // kind 0

	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("write opMsg: %v", err)
	}

	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		t.Fatalf("read opMsg reply header: %v", err)
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != OpMsg {
		t.Fatalf("expected OP_MSG (2013), got %d", opCode)
	}
	payload := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		t.Fatalf("read opMsg reply payload: %v", err)
	}
	// skip 4 flagBits + 1 section kind
	doc, err := UnmarshalBSON(payload[5:])
	if err != nil {
		t.Fatalf("unmarshal opMsg reply: %v", err)
	}
	return doc
}

func startTestService(t testing.TB, dir string) *Service {
	t.Helper()
	svc := New().(*Service)
	err := svc.Start(context.Background(), core.StartOptions{
		Project: "testproj",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{
			"default_db":  "test",
			"fsync":       "no",
			"max_bson_mb": 16,
		},
	})
	if err != nil {
		t.Fatalf("start mongo service: %v", err)
	}
	t.Cleanup(func() {
		_ = svc.Stop(context.Background())
	})
	return svc
}

func assertOK(t testing.TB, res Doc) {
	t.Helper()
	okVal, _ := res.Get("ok")
	f, _ := asFloat64(okVal)
	if f != 1 {
		t.Fatalf("expected ok=1, got %+v", res)
	}
}

// --- 1. BSON Codec & Extended JSON Tests ---

func TestBSONRoundTripAllTypesAndOrder(t *testing.T) {
	oid := NewObjectID()
	now := time.Date(2026, 4, 15, 12, 30, 45, 123000000, time.UTC)
	dec128 := Decimal128{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	orig := Doc{
		{Key: "dbl", Value: float64(3.14159)},
		{Key: "str", Value: "hello midbox"},
		{Key: "doc", Value: Doc{{Key: "z", Value: int32(1)}, {Key: "a", Value: "ordered"}}},
		{Key: "arr", Value: []any{"x", int32(42), true, nil}},
		{Key: "bin", Value: Binary{Subtype: 0x04, Data: []byte{0xde, 0xad, 0xbe, 0xef}}},
		{Key: "oid", Value: oid},
		{Key: "bool", Value: true},
		{Key: "dt", Value: now},
		{Key: "nil", Value: nil},
		{Key: "rx", Value: Regex{Pattern: "^foo.*bar$", Options: "im"}},
		{Key: "i32", Value: int32(-12345)},
		{Key: "ts", Value: Timestamp{T: 1700000000, I: 7}},
		{Key: "i64", Value: int64(9007199254740993)},
		{Key: "dec", Value: dec128},
		{Key: "min", Value: MinKey{}},
		{Key: "max", Value: MaxKey{}},
	}

	raw, err := MarshalBSON(orig)
	if err != nil {
		t.Fatalf("MarshalBSON: %v", err)
	}
	got, err := UnmarshalBSON(raw)
	if err != nil {
		t.Fatalf("UnmarshalBSON: %v", err)
	}

	if len(got) != len(orig) {
		t.Fatalf("len mismatch: got %d want %d", len(got), len(orig))
	}
	for i := range orig {
		if got[i].Key != orig[i].Key {
			t.Fatalf("key order broken at %d: got %q want %q", i, got[i].Key, orig[i].Key)
		}
		if !EqualBSON(got[i].Value, orig[i].Value) {
			t.Fatalf("value mismatch at %q: got %#v want %#v", orig[i].Key, got[i].Value, orig[i].Value)
		}
	}

	// Extended JSON round-trip preserves ObjectID, DateTime, Regex, Binary, Timestamp
	ext := DocToExtJSON(orig)
	rt, err := AnyToDoc(ext)
	if err != nil {
		t.Fatalf("AnyToDoc(ext): %v", err)
	}
	if v, _ := rt.Get("oid"); v != oid {
		t.Fatalf("extJSON oid mismatch: got %#v want %#v", v, oid)
	}
	if v, _ := rt.Get("dt"); !EqualBSON(v, now) {
		t.Fatalf("extJSON dt mismatch: got %#v want %#v", v, now)
	}
	if v, _ := rt.Get("rx"); !EqualBSON(v, Regex{Pattern: "^foo.*bar$", Options: "im"}) {
		t.Fatalf("extJSON rx mismatch: got %#v", v)
	}
}

// --- 2. Wire Protocol Handshake (OP_QUERY + OP_MSG) ---

func TestWireHandshakeAndAdminCommands(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	// Legacy OP_QUERY isMaster handshake (used by mongo-go-driver / pymongo / Node driver)
	rep := c.opQuery(t, "admin.$cmd", Doc{
		{Key: "isMaster", Value: int32(1)},
		{Key: "helloOk", Value: true},
	})
	assertOK(t, rep)
	if !rep.Bool("ismaster", false) || !rep.Bool("isWritablePrimary", false) || !rep.Bool("helloOk", false) {
		t.Fatalf("unexpected isMaster reply: %+v", rep)
	}
	if rep.Int64("maxWireVersion", 0) < 13 {
		t.Fatalf("maxWireVersion too low: %+v", rep)
	}

	// OP_MSG hello, ping, buildInfo, getParameter, hostInfo, whatsmyuri, endSessions
	for _, cmd := range []Doc{
		{{Key: "hello", Value: int32(1)}},
		{{Key: "ping", Value: int32(1)}},
		{{Key: "buildInfo", Value: int32(1)}},
		{{Key: "getParameter", Value: int32(1)}, {Key: "featureCompatibilityVersion", Value: int32(1)}},
		{{Key: "hostInfo", Value: int32(1)}},
		{{Key: "whatsmyuri", Value: int32(1)}},
		{{Key: "endSessions", Value: []any{}}},
	} {
		r := c.opMsg(t, "admin", cmd)
		assertOK(t, r)
	}
}

// --- 3. OP_MSG Section 1 Batches, CRUD & Rich Query Filters ---

func TestWireCRUDSection1AndQueryOperators(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	// Insert batch via OP_MSG section kind 1 ("documents" sequence)
	ins := c.opMsgWithSeq(t, "shop", Doc{{Key: "insert", Value: "users"}}, "documents", []Doc{
		{
			{Key: "_id", Value: "u1"},
			{Key: "name", Value: "Alice"},
			{Key: "age", Value: int32(28)},
			{Key: "role", Value: "admin"},
			{Key: "tags", Value: []any{"go", "db", "ops"}},
			{Key: "profile", Value: Doc{{Key: "city", Value: "Seattle"}, {Key: "score", Value: int32(95)}}},
			{Key: "orders", Value: []any{
				Doc{{Key: "item", Value: "book"}, {Key: "qty", Value: int32(2)}},
				Doc{{Key: "item", Value: "pen"}, {Key: "qty", Value: int32(10)}},
			}},
		},
		{
			{Key: "_id", Value: "u2"},
			{Key: "name", Value: "Bob"},
			{Key: "age", Value: int32(35)},
			{Key: "role", Value: "dev"},
			{Key: "tags", Value: []any{"rust", "db"}},
			{Key: "profile", Value: Doc{{Key: "city", Value: "Berlin"}, {Key: "score", Value: int32(80)}}},
			{Key: "orders", Value: []any{
				Doc{{Key: "item", Value: "book"}, {Key: "qty", Value: int32(5)}},
			}},
		},
		{
			{Key: "_id", Value: "u3"},
			{Key: "name", Value: "Charlie"},
			{Key: "age", Value: int32(22)},
			{Key: "role", Value: "dev"},
			{Key: "tags", Value: []any{"ts"}},
			{Key: "profile", Value: Doc{{Key: "city", Value: "Tokyo"}}},
		},
	})
	assertOK(t, ins)
	if ins.Int64("n", 0) != 3 {
		t.Fatalf("expected n=3 inserted, got %+v", ins)
	}

	findIDs := func(filter, sortSpec, proj Doc, skip, limit int32) []Doc {
		cmd := Doc{{Key: "find", Value: "users"}, {Key: "filter", Value: filter}}
		if len(sortSpec) > 0 {
			cmd = append(cmd, Elem{Key: "sort", Value: sortSpec})
		}
		if len(proj) > 0 {
			cmd = append(cmd, Elem{Key: "projection", Value: proj})
		}
		if skip > 0 {
			cmd = append(cmd, Elem{Key: "skip", Value: skip})
		}
		if limit > 0 {
			cmd = append(cmd, Elem{Key: "limit", Value: limit})
		}
		r := c.opMsg(t, "shop", cmd)
		assertOK(t, r)
		cur, _ := r.SubDoc("cursor")
		fb, _ := cur.Array("firstBatch")
		out := make([]Doc, len(fb))
		for i, item := range fb {
			out[i] = item.(Doc)
		}
		return out
	}

	// Dot notation + $gte
	res := findIDs(Doc{{Key: "profile.score", Value: Doc{{Key: "$gte", Value: int32(90)}}}}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u1" {
		t.Fatalf("dot notation $gte failed: %+v", res)
	}

	// Array element matching + $all + $size
	res = findIDs(Doc{
		{Key: "tags", Value: Doc{{Key: "$all", Value: []any{"go", "db"}}, {Key: "$size", Value: int32(3)}}},
	}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u1" {
		t.Fatalf("$all+$size failed: %+v", res)
	}

	// $elemMatch on subdocument array
	res = findIDs(Doc{
		{Key: "orders", Value: Doc{{Key: "$elemMatch", Value: Doc{
			{Key: "item", Value: "book"},
			{Key: "qty", Value: Doc{{Key: "$gt", Value: int32(3)}}},
		}}}},
	}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u2" {
		t.Fatalf("$elemMatch failed: %+v", res)
	}

	// $regex with $options i
	res = findIDs(Doc{
		{Key: "name", Value: Doc{{Key: "$regex", Value: "^ali"}, {Key: "$options", Value: "i"}}},
	}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u1" {
		t.Fatalf("$regex failed: %+v", res)
	}

	// $exists + $type + $nor + $not + $in / $nin
	res = findIDs(Doc{
		{Key: "profile.score", Value: Doc{{Key: "$exists", Value: false}}},
	}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u3" {
		t.Fatalf("$exists:false failed: %+v", res)
	}
	res = findIDs(Doc{
		{Key: "age", Value: Doc{{Key: "$type", Value: "int"}, {Key: "$not", Value: Doc{{Key: "$lt", Value: int32(30)}}}}},
	}, nil, nil, 0, 0)
	if len(res) != 1 || res[0].String("_id", "") != "u2" {
		t.Fatalf("$type+$not failed: %+v", res)
	}
	res = findIDs(Doc{
		{Key: "$or", Value: []any{
			Doc{{Key: "role", Value: "admin"}},
			Doc{{Key: "age", Value: Doc{{Key: "$lt", Value: int32(25)}}}},
		}},
	}, Doc{{Key: "age", Value: int32(-1)}}, Doc{{Key: "_id", Value: int32(0)}, {Key: "name", Value: int32(1)}}, 0, 0)
	if len(res) != 2 || res[0].String("name", "") != "Alice" || res[0].Has("_id") {
		t.Fatalf("$or + sort + projection failed: %+v", res)
	}

	// count & distinct
	cnt := c.opMsg(t, "shop", Doc{{Key: "count", Value: "users"}, {Key: "query", Value: Doc{{Key: "role", Value: "dev"}}}})
	assertOK(t, cnt)
	if cnt.Int64("n", 0) != 2 {
		t.Fatalf("expected count=2, got %+v", cnt)
	}
	dist := c.opMsg(t, "shop", Doc{{Key: "distinct", Value: "users"}, {Key: "key", Value: "role"}})
	assertOK(t, dist)
	vals, _ := dist.Array("values")
	if len(vals) != 2 {
		t.Fatalf("expected 2 distinct roles, got %+v", vals)
	}
}

// --- 4. Update Operators & findAndModify ---

func TestWireUpdateOperatorsAndFindAndModify(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	c.opMsg(t, "app", Doc{
		{Key: "insert", Value: "accounts"},
		{Key: "documents", Value: []any{
			Doc{
				{Key: "_id", Value: "a1"},
				{Key: "balance", Value: int32(100)},
				{Key: "rate", Value: float64(2.0)},
				{Key: "low", Value: int32(50)},
				{Key: "high", Value: int32(10)},
				{Key: "oldName", Value: "legacy"},
				{Key: "temp", Value: "dropme"},
				{Key: "tags", Value: []any{"a", "b"}},
			},
		}},
	})

	// Update via OP_MSG section 1 ("updates") testing $set, $unset, $inc, $mul, $push, $addToSet, $rename, $min, $max
	upd := c.opMsgWithSeq(t, "app", Doc{{Key: "update", Value: "accounts"}}, "updates", []Doc{
		{
			{Key: "q", Value: Doc{{Key: "_id", Value: "a1"}}},
			{Key: "u", Value: Doc{
				{Key: "$set", Value: Doc{{Key: "meta.tier", Value: "gold"}}},
				{Key: "$unset", Value: Doc{{Key: "temp", Value: ""}}},
				{Key: "$inc", Value: Doc{{Key: "balance", Value: int32(25)}}},
				{Key: "$mul", Value: Doc{{Key: "rate", Value: float64(1.5)}}},
				{Key: "$min", Value: Doc{{Key: "low", Value: int32(20)}}},
				{Key: "$max", Value: Doc{{Key: "high", Value: int32(99)}}},
				{Key: "$rename", Value: Doc{{Key: "oldName", Value: "newName"}}},
				{Key: "$push", Value: Doc{{Key: "tags", Value: "c"}}},
				{Key: "$addToSet", Value: Doc{{Key: "tags", Value: "b"}}}, // already exists
			}},
		},
		// Upsert new doc
		{
			{Key: "q", Value: Doc{{Key: "_id", Value: "a2"}}},
			{Key: "u", Value: Doc{{Key: "$set", Value: Doc{{Key: "balance", Value: int32(500)}}}}},
			{Key: "upsert", Value: true},
		},
	})
	assertOK(t, upd)
	if upd.Int64("n", 0) != 2 || upd.Int64("nModified", 0) != 1 {
		t.Fatalf("unexpected update result: %+v", upd)
	}

	// Pull "a" from tags
	c.opMsg(t, "app", Doc{
		{Key: "update", Value: "accounts"},
		{Key: "updates", Value: []any{Doc{
			{Key: "q", Value: Doc{{Key: "_id", Value: "a1"}}},
			{Key: "u", Value: Doc{{Key: "$pull", Value: Doc{{Key: "tags", Value: "a"}}}}},
		}}},
	})

	// Verify a1
	found := c.opMsg(t, "app", Doc{{Key: "find", Value: "accounts"}, {Key: "filter", Value: Doc{{Key: "_id", Value: "a1"}}}})
	cur, _ := found.SubDoc("cursor")
	fb, _ := cur.Array("firstBatch")
	doc := fb[0].(Doc)
	if doc.Int64("balance", 0) != 125 || doc.Int64("low", 0) != 20 || doc.Int64("high", 0) != 99 {
		t.Fatalf("numeric update mismatch: %+v", doc)
	}
	if doc.Has("temp") || doc.Has("oldName") || doc.String("newName", "") != "legacy" {
		t.Fatalf("unset/rename mismatch: %+v", doc)
	}
	tags, _ := doc.Array("tags")
	if len(tags) != 2 || tags[0] != "b" || tags[1] != "c" {
		t.Fatalf("array ops mismatch: %+v", tags)
	}

	// findAndModify returning new doc
	fam := c.opMsg(t, "app", Doc{
		{Key: "findAndModify", Value: "accounts"},
		{Key: "query", Value: Doc{{Key: "_id", Value: "a2"}}},
		{Key: "update", Value: Doc{{Key: "$inc", Value: Doc{{Key: "balance", Value: int32(50)}}}}},
		{Key: "new", Value: true},
	})
	assertOK(t, fam)
	valDoc, _ := fam.SubDoc("value")
	if valDoc.Int64("balance", 0) != 550 {
		t.Fatalf("findAndModify balance mismatch: %+v", valDoc)
	}

	// Delete via OP_MSG section 1
	del := c.opMsgWithSeq(t, "app", Doc{{Key: "delete", Value: "accounts"}}, "deletes", []Doc{
		{{Key: "q", Value: Doc{{Key: "_id", Value: "a2"}}}, {Key: "limit", Value: int32(1)}},
	})
	assertOK(t, del)
	if del.Int64("n", 0) != 1 {
		t.Fatalf("expected 1 deleted, got %+v", del)
	}
}

func TestWireDDLStatsAndMultiUpdate(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	assertOK(t, c.opMsg(t, "ddl", Doc{{Key: "create", Value: "events"}}))
	assertOK(t, c.opMsg(t, "ddl", Doc{
		{Key: "insert", Value: "events"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "e1"}, {Key: "kind", Value: "click"}, {Key: "n", Value: int32(1)}},
			Doc{{Key: "_id", Value: "e2"}, {Key: "kind", Value: "click"}, {Key: "n", Value: int32(2)}},
			Doc{{Key: "_id", Value: "e3"}, {Key: "kind", Value: "view"}, {Key: "n", Value: int32(3)}},
		}},
	}))

	// multi: true update
	mu := c.opMsg(t, "ddl", Doc{
		{Key: "update", Value: "events"},
		{Key: "updates", Value: []any{Doc{
			{Key: "q", Value: Doc{{Key: "kind", Value: "click"}}},
			{Key: "u", Value: Doc{{Key: "$inc", Value: Doc{{Key: "n", Value: int32(10)}}}}},
			{Key: "multi", Value: true},
		}}},
	})
	assertOK(t, mu)
	if mu.Int64("n", 0) != 2 || mu.Int64("nModified", 0) != 2 {
		t.Fatalf("expected multi update n=2 nModified=2, got %+v", mu)
	}

	// listDatabases, listCollections, collStats, dbStats
	ld := c.opMsg(t, "admin", Doc{{Key: "listDatabases", Value: int32(1)}})
	assertOK(t, ld)
	dbs, _ := ld.Array("databases")
	if len(dbs) != 1 || dbs[0].(Doc).String("name", "") != "ddl" {
		t.Fatalf("unexpected listDatabases: %+v", dbs)
	}

	lc := c.opMsg(t, "ddl", Doc{{Key: "listCollections", Value: int32(1)}})
	assertOK(t, lc)
	cs := c.opMsg(t, "ddl", Doc{{Key: "collStats", Value: "events"}})
	assertOK(t, cs)
	if cs.Int64("count", 0) != 3 {
		t.Fatalf("unexpected collStats: %+v", cs)
	}
	ds := c.opMsg(t, "ddl", Doc{{Key: "dbStats", Value: int32(1)}})
	assertOK(t, ds)
	if ds.Int64("objects", 0) != 3 {
		t.Fatalf("unexpected dbStats: %+v", ds)
	}

	assertOK(t, c.opMsg(t, "ddl", Doc{{Key: "drop", Value: "events"}}))
	assertOK(t, c.opMsg(t, "ddl", Doc{{Key: "dropDatabase", Value: int32(1)}}))
}

// --- 5. Aggregation Pipeline ($match, $unwind, $group, $addFields, $lookup, $sort, $limit, $skip, $count) ---

func TestWireAggregationPipeline(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	c.opMsg(t, "bi", Doc{
		{Key: "insert", Value: "customers"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "c1"}, {Key: "name", Value: "Acme"}},
			Doc{{Key: "_id", Value: "c2"}, {Key: "name", Value: "Globex"}},
		}},
	})
	c.opMsg(t, "bi", Doc{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "o1"}, {Key: "custId", Value: "c1"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: int32(100)}, {Key: "tags", Value: []any{"web", "vip"}}},
			Doc{{Key: "_id", Value: "o2"}, {Key: "custId", Value: "c1"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: int32(200)}, {Key: "tags", Value: []any{"api"}}},
			Doc{{Key: "_id", Value: "o3"}, {Key: "custId", Value: "c2"}, {Key: "status", Value: "paid"}, {Key: "amount", Value: int32(50)}, {Key: "tags", Value: []any{"web"}}},
			Doc{{Key: "_id", Value: "o4"}, {Key: "custId", Value: "c2"}, {Key: "status", Value: "cancelled"}, {Key: "amount", Value: int32(999)}, {Key: "tags", Value: []any{"web"}}},
		}},
	})

	// $match -> $group ($sum, $avg, $min, $max, $push, $first, $last) -> $lookup -> $addFields -> $sort
	agg := c.opMsg(t, "bi", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "status", Value: "paid"}}}},
			Doc{{Key: "$group", Value: Doc{
				{Key: "_id", Value: "$custId"},
				{Key: "total", Value: Doc{{Key: "$sum", Value: "$amount"}}},
				{Key: "avg", Value: Doc{{Key: "$avg", Value: "$amount"}}},
				{Key: "min", Value: Doc{{Key: "$min", Value: "$amount"}}},
				{Key: "max", Value: Doc{{Key: "$max", Value: "$amount"}}},
				{Key: "ids", Value: Doc{{Key: "$push", Value: "$_id"}}},
				{Key: "firstOrder", Value: Doc{{Key: "$first", Value: "$_id"}}},
				{Key: "lastOrder", Value: Doc{{Key: "$last", Value: "$_id"}}},
			}}},
			Doc{{Key: "$lookup", Value: Doc{
				{Key: "from", Value: "customers"},
				{Key: "localField", Value: "_id"},
				{Key: "foreignField", Value: "_id"},
				{Key: "as", Value: "customer"},
			}}},
			Doc{{Key: "$addFields", Value: Doc{{Key: "hasCustomer", Value: Doc{{Key: "$gt", Value: []any{Doc{{Key: "$size", Value: "$customer"}}, int32(0)}}}}}}},
			Doc{{Key: "$sort", Value: Doc{{Key: "total", Value: int32(-1)}}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, agg)
	cur, _ := agg.SubDoc("cursor")
	batch, _ := cur.Array("firstBatch")
	if len(batch) != 2 {
		t.Fatalf("expected 2 grouped rows, got %d: %+v", len(batch), batch)
	}
	top := batch[0].(Doc)
	if top.String("_id", "") != "c1" || top.Int64("total", 0) != 300 || top.Int64("min", 0) != 100 || top.Int64("max", 0) != 200 {
		t.Fatalf("group top row mismatch: %+v", top)
	}
	if top.String("firstOrder", "") != "o1" || top.String("lastOrder", "") != "o2" || !top.Bool("hasCustomer", false) {
		t.Fatalf("first/last/lookup mismatch: %+v", top)
	}

	// $unwind + $count
	unw := c.opMsg(t, "bi", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "status", Value: "paid"}}}},
			Doc{{Key: "$unwind", Value: "$tags"}},
			Doc{{Key: "$count", Value: "tagCount"}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, unw)
	uCur, _ := unw.SubDoc("cursor")
	uBatch, _ := uCur.Array("firstBatch")
	if len(uBatch) != 1 || uBatch[0].(Doc).Int64("tagCount", 0) != 4 {
		t.Fatalf("$unwind+$count mismatch: %+v", uBatch)
	}
}

// --- 6. Secondary Unique & Compound Indexes ---

func TestWireIndexesAndUniqueEnforcement(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	ci := c.opMsg(t, "idxdb", Doc{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: []any{
			Doc{{Key: "key", Value: Doc{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_unique"}, {Key: "unique", Value: true}},
			Doc{{Key: "key", Value: Doc{{Key: "org", Value: int32(1)}, {Key: "dept", Value: int32(1)}}}, {Key: "name", Value: "org_dept"}},
		}},
	})
	assertOK(t, ci)
	if ci.Int64("numIndexesAfter", 0) != 3 {
		t.Fatalf("expected 3 indexes (_id_ + 2), got %+v", ci)
	}

	c.opMsg(t, "idxdb", Doc{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "1"}, {Key: "email", Value: "a@x.io"}, {Key: "org", Value: "acme"}, {Key: "dept", Value: "eng"}},
		}},
	})

	// Duplicate unique email must fail with E11000
	dup := c.opMsg(t, "idxdb", Doc{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "2"}, {Key: "email", Value: "a@x.io"}, {Key: "org", Value: "acme"}, {Key: "dept", Value: "ops"}},
		}},
	})
	we, hasWE := dup.Array("writeErrors")
	if !hasWE || len(we) != 1 || we[0].(Doc).Int64("code", 0) != 11000 {
		t.Fatalf("expected E11000 writeError, got %+v", dup)
	}

	// Compound index lookup
	res := c.opMsg(t, "idxdb", Doc{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: Doc{{Key: "org", Value: "acme"}, {Key: "dept", Value: "eng"}}},
	})
	assertOK(t, res)
	cur, _ := res.SubDoc("cursor")
	fb, _ := cur.Array("firstBatch")
	if len(fb) != 1 || fb[0].(Doc).String("_id", "") != "1" {
		t.Fatalf("compound index query mismatch: %+v", fb)
	}

	// listIndexes & dropIndexes
	li := c.opMsg(t, "idxdb", Doc{{Key: "listIndexes", Value: "users"}})
	assertOK(t, li)
	lCur, _ := li.SubDoc("cursor")
	lBatch, _ := lCur.Array("firstBatch")
	if len(lBatch) != 3 {
		t.Fatalf("expected 3 listed indexes, got %d", len(lBatch))
	}

	di := c.opMsg(t, "idxdb", Doc{{Key: "dropIndexes", Value: "users"}, {Key: "index", Value: "email_unique"}})
	assertOK(t, di)
}

// --- 7. Server-Side Cursors (find -> getMore -> killCursors) ---

func TestWireCursorGetMoreAndKill(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	docs := make([]any, 7)
	for i := 0; i < 7; i++ {
		docs[i] = Doc{{Key: "_id", Value: int32(i + 1)}, {Key: "seq", Value: int32(i + 1)}}
	}
	c.opMsg(t, "curdb", Doc{{Key: "insert", Value: "items"}, {Key: "documents", Value: docs}})

	r1 := c.opMsg(t, "curdb", Doc{
		{Key: "find", Value: "items"},
		{Key: "sort", Value: Doc{{Key: "seq", Value: int32(1)}}},
		{Key: "batchSize", Value: int32(2)},
	})
	assertOK(t, r1)
	cur1, _ := r1.SubDoc("cursor")
	cid := cur1.Int64("id", 0)
	if cid == 0 {
		t.Fatalf("expected non-zero cursor id")
	}
	fb, _ := cur1.Array("firstBatch")
	if len(fb) != 2 {
		t.Fatalf("expected firstBatch=2, got %d", len(fb))
	}

	// getMore 2 docs
	r2 := c.opMsg(t, "curdb", Doc{
		{Key: "getMore", Value: cid},
		{Key: "collection", Value: "items"},
		{Key: "batchSize", Value: int32(2)},
	})
	assertOK(t, r2)
	cur2, _ := r2.SubDoc("cursor")
	nb, _ := cur2.Array("nextBatch")
	if len(nb) != 2 || nb[0].(Doc).Int64("seq", 0) != 3 || cur2.Int64("id", 0) != cid {
		t.Fatalf("unexpected getMore batch: %+v", cur2)
	}

	// killCursors before exhaustion
	kr := c.opMsg(t, "curdb", Doc{
		{Key: "killCursors", Value: "items"},
		{Key: "cursors", Value: []any{cid}},
	})
	assertOK(t, kr)
	killed, _ := kr.Array("cursorsKilled")
	if len(killed) != 1 {
		t.Fatalf("expected cursor killed, got %+v", kr)
	}

	// Subsequent getMore should fail with CursorNotFound (43)
	r3 := c.opMsg(t, "curdb", Doc{{Key: "getMore", Value: cid}, {Key: "collection", Value: "items"}})
	if r3.Int64("code", 0) != 43 {
		t.Fatalf("expected CursorNotFound (43), got %+v", r3)
	}
}

// --- 8. Restart Persistence (WAL Replay + Snapshot Compaction) ---

func TestPersistenceWALAndSnapshotCompaction(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: insert + unique index + stop
	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "always"},
	}); err != nil {
		t.Fatal(err)
	}
	_, _, _, err := svc1.store.CreateIndex("persist", "users", IndexDef{
		Name: "email_1", Key: Doc{{Key: "email", Value: int32(1)}}, Unique: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc1.store.InsertOne("persist", "users", Doc{{Key: "_id", Value: "u1"}, {Key: "email", Value: "one@test.dev"}}); err != nil {
		t.Fatal(err)
	}
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Phase 2: restart (WAL replay), verify doc & unique index, compact snapshot, write one more doc, stop
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "always"},
	}); err != nil {
		t.Fatal(err)
	}
	docs, total, err := svc2.store.Find("persist", "users", FindOptions{})
	if err != nil || total != 1 || docs[0].String("email", "") != "one@test.dev" {
		t.Fatalf("WAL recovery failed: total=%d docs=%+v err=%v", total, docs, err)
	}
	// Unique constraint survived WAL recovery
	if _, err := svc2.store.InsertOne("persist", "users", Doc{{Key: "_id", Value: "u_dup"}, {Key: "email", Value: "one@test.dev"}}); err == nil {
		t.Fatalf("expected unique index error after WAL replay")
	}
	if err := svc2.store.Compact(); err != nil {
		t.Fatalf("compact snapshot: %v", err)
	}
	if _, err := svc2.store.InsertOne("persist", "users", Doc{{Key: "_id", Value: "u2"}, {Key: "email", Value: "two@test.dev"}}); err != nil {
		t.Fatal(err)
	}
	if err := svc2.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Phase 3: restart (snapshot + incremental WAL), verify both docs and index
	svc3 := New().(*Service)
	if err := svc3.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatal(err)
	}
	defer svc3.Stop(context.Background())

	docs, total, err = svc3.store.Find("persist", "users", FindOptions{Sort: Doc{{Key: "_id", Value: int32(1)}}})
	if err != nil || total != 2 {
		t.Fatalf("snapshot+WAL recovery failed: total=%d err=%v", total, err)
	}
	if docs[0].String("_id", "") != "u1" || docs[1].String("_id", "") != "u2" {
		t.Fatalf("unexpected recovered docs: %+v", docs)
	}
	if len(svc3.store.ListIndexes("persist", "users")) != 2 {
		t.Fatalf("expected 2 indexes after snapshot recovery")
	}
}

// --- 9. core.Inspector Coverage ---

func TestInspectorActions(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	ctx := context.Background()

	mustInspect := func(action string, params map[string]any) map[string]any {
		t.Helper()
		res, err := svc.Inspect(ctx, action, params)
		if err != nil {
			t.Fatalf("Inspect(%q) failed: %v", action, err)
		}
		return res.(map[string]any)
	}

	mustInspect("seed_demo", map[string]any{"db": "demo"})
	ov := mustInspect("overview", nil)
	if ov["documents"].(int64) < 10 {
		t.Fatalf("expected seeded documents, got %+v", ov)
	}
	mustInspect("databases", nil)
	mustInspect("collections", map[string]any{"db": "demo"})
	mustInspect("create_collection", map[string]any{"db": "demo", "collection": "notes"})

	ins := mustInspect("insert_doc", map[string]any{
		"db": "demo", "collection": "notes",
		"document": `{"_id":"n1","title":"hello","views":1}`,
	})
	if ins["inserted_id"] != "n1" {
		t.Fatalf("unexpected insert_doc: %+v", ins)
	}

	mustInspect("update_doc", map[string]any{
		"db": "demo", "collection": "notes", "id": "n1",
		"update": `{"$inc":{"views":5}}`,
	})
	found := mustInspect("find", map[string]any{
		"db": "demo", "collection": "notes", "filter": `{"_id":"n1"}`,
	})
	if found["total"].(int64) != 1 {
		t.Fatalf("unexpected find: %+v", found)
	}

	mustInspect("create_index", map[string]any{
		"db": "demo", "collection": "notes", "key": `{"title":1}`, "unique": true,
	})
	idxs := mustInspect("indexes", map[string]any{"db": "demo", "collection": "notes"})
	if len(idxs["indexes"].([]map[string]any)) != 2 {
		t.Fatalf("expected 2 indexes, got %+v", idxs)
	}
	mustInspect("drop_index", map[string]any{"db": "demo", "collection": "notes", "name": "title_1"})

	agg := mustInspect("aggregate", map[string]any{
		"db": "demo", "collection": "orders",
		"pipeline": `[{"$group":{"_id":"$status","total":{"$sum":"$total"}}}]`,
	})
	if agg["count"].(int) < 1 {
		t.Fatalf("unexpected aggregate: %+v", agg)
	}

	cmdRes := mustInspect("command", map[string]any{"db": "demo", "command": `{"dbStats":1}`})
	if !cmdRes["ok"].(bool) {
		t.Fatalf("command dbStats failed: %+v", cmdRes)
	}

	mustInspect("delete_doc", map[string]any{"db": "demo", "collection": "notes", "id": "n1"})
	mustInspect("drop_collection", map[string]any{"db": "demo", "collection": "notes"})
}

// --- 9b. Verifier-Driven Regression & Concurrency Tests ---

func TestWALTornTailTruncatedAndSubsequentWritesSurvive(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: write u1 and stop
	svc1 := New().(*Service)
	if err := svc1.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "always"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc1.store.InsertOne("db", "items", Doc{{Key: "_id", Value: "u1"}, {Key: "v", Value: int32(1)}}); err != nil {
		t.Fatal(err)
	}
	if err := svc1.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Simulate crash leaving torn bytes at tail of mongo.wal
	walPath := filepath.Join(dir, "mongo.wal")
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{walOpInsert, 0x99, 0x00, 0x00, 0x00, 0xde, 0xad}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	// Phase 2: restart (truncates torn tail), write u2, stop
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "always"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc2.store.InsertOne("db", "items", Doc{{Key: "_id", Value: "u2"}, {Key: "v", Value: int32(2)}}); err != nil {
		t.Fatal(err)
	}
	if err := svc2.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Phase 3: restart again — BOTH u1 and u2 must survive!
	svc3 := New().(*Service)
	if err := svc3.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatal(err)
	}
	defer svc3.Stop(context.Background())

	docs, total, err := svc3.store.Find("db", "items", FindOptions{Sort: Doc{{Key: "_id", Value: int32(1)}}})
	if err != nil || total != 2 || docs[0].String("_id", "") != "u1" || docs[1].String("_id", "") != "u2" {
		t.Fatalf("torn tail recovery lost post-recovery writes: total=%d docs=%+v err=%v", total, docs, err)
	}
}

func TestConcurrentCompactAndWritesNoDataLoss(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatal(err)
	}

	const writers = 4
	const perWriter = 40
	var wg sync.WaitGroup
	stopCompact := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCompact:
				return
			default:
				_ = svc.store.Compact()
			}
		}
	}()

	var wwg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wwg.Add(1)
		go func(wid int) {
			defer wwg.Done()
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("w%d_%03d", wid, i)
				if _, err := svc.store.InsertOne("compdb", "docs", Doc{{Key: "_id", Value: id}, {Key: "w", Value: int32(wid)}}); err != nil {
					t.Errorf("insert %s: %v", id, err)
				}
			}
		}(w)
	}
	wwg.Wait()
	close(stopCompact)
	wg.Wait()

	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify zero writes were dropped across concurrent compactions
	svc2 := New().(*Service)
	if err := svc2.Start(context.Background(), core.StartOptions{
		Host: "127.0.0.1", Port: 0, DataDir: dir, Options: map[string]any{"fsync": "no"},
	}); err != nil {
		t.Fatal(err)
	}
	defer svc2.Stop(context.Background())

	_, total, err := svc2.store.Find("compdb", "docs", FindOptions{})
	if err != nil || total != writers*perWriter {
		t.Fatalf("expected %d docs after concurrent compact+writes, got %d (err=%v)", writers*perWriter, total, err)
	}
}

func TestSecondaryIndexInRegexAndArrayEqualityAndCompoundMultikey(t *testing.T) {
	store := newStore(nil)
	_, _, _, _ = store.CreateIndex("db", "docs", IndexDef{Name: "email_1", Key: Doc{{Key: "email", Value: int32(1)}}})
	_, _, _, _ = store.CreateIndex("db", "docs", IndexDef{Name: "tags_1", Key: Doc{{Key: "tags", Value: int32(1)}}})
	_, _, _, _ = store.CreateIndex("db", "docs", IndexDef{
		Name: "tags_status",
		Key:  Doc{{Key: "tags", Value: int32(1)}, {Key: "status", Value: int32(1)}},
	})

	_, _ = store.InsertOne("db", "docs", Doc{
		{Key: "_id", Value: "u1"},
		{Key: "email", Value: "alice@midbox.dev"},
		{Key: "tags", Value: []any{"go", "infra"}},
		{Key: "status", Value: "paid"},
	})
	_, _ = store.InsertOne("db", "docs", Doc{
		{Key: "_id", Value: "u2"},
		{Key: "email", Value: "bob@midbox.dev"},
		{Key: "tags", Value: []any{"rust"}},
		{Key: "status", Value: "pending"},
	})

	// 1. _id $in with Regex
	docs, _, err := store.Find("db", "docs", FindOptions{
		Filter: Doc{{Key: "_id", Value: Doc{{Key: "$in", Value: []any{Regex{Pattern: "^u1$"}}}}}},
	})
	if err != nil || len(docs) != 1 || docs[0].String("_id", "") != "u1" {
		t.Fatalf("_id $in regex failed: %+v err=%v", docs, err)
	}

	// 2. secondary index $in with Regex
	docs, _, err = store.Find("db", "docs", FindOptions{
		Filter: Doc{{Key: "email", Value: Doc{{Key: "$in", Value: []any{Regex{Pattern: "^alice", Options: "i"}}}}}},
	})
	if err != nil || len(docs) != 1 || docs[0].String("_id", "") != "u1" {
		t.Fatalf("secondary index $in regex failed: %+v err=%v", docs, err)
	}

	// 3. exact array equality on single-field indexed array
	docs, _, err = store.Find("db", "docs", FindOptions{
		Filter: Doc{{Key: "tags", Value: []any{"go", "infra"}}},
	})
	if err != nil || len(docs) != 1 || docs[0].String("_id", "") != "u1" {
		t.Fatalf("exact array equality on indexed tags failed: %+v err=%v", docs, err)
	}

	// 4. compound index with multikey array element match
	docs, _, err = store.Find("db", "docs", FindOptions{
		Filter: Doc{{Key: "tags", Value: "infra"}, {Key: "status", Value: "paid"}},
	})
	if err != nil || len(docs) != 1 || docs[0].String("_id", "") != "u1" {
		t.Fatalf("compound multikey index match failed: %+v err=%v", docs, err)
	}
}

func TestWireBatchSizeZeroNegativeLimitAndUpdatePipeline(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	c.opMsg(t, "edge", Doc{
		{Key: "insert", Value: "nums"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int32(10)}},
			Doc{{Key: "_id", Value: int32(2)}, {Key: "v", Value: int32(20)}},
			Doc{{Key: "_id", Value: int32(3)}, {Key: "v", Value: int32(30)}},
		}},
	})

	// Explicit batchSize: 0 returns empty firstBatch + non-zero cursor id, drained by getMore
	f0 := c.opMsg(t, "edge", Doc{
		{Key: "find", Value: "nums"},
		{Key: "sort", Value: Doc{{Key: "_id", Value: int32(1)}}},
		{Key: "batchSize", Value: int32(0)},
	})
	assertOK(t, f0)
	cur0, _ := f0.SubDoc("cursor")
	fb0, _ := cur0.Array("firstBatch")
	cid0 := cur0.Int64("id", 0)
	if len(fb0) != 0 || cid0 == 0 {
		t.Fatalf("expected empty firstBatch and non-zero cursor id for batchSize:0, got %+v", cur0)
	}
	gm := c.opMsg(t, "edge", Doc{{Key: "getMore", Value: cid0}, {Key: "collection", Value: "nums"}})
	assertOK(t, gm)
	gmCur, _ := gm.SubDoc("cursor")
	nb, _ := gmCur.Array("nextBatch")
	if len(nb) != 3 || gmCur.Int64("id", 0) != 0 {
		t.Fatalf("expected 3 docs drained by getMore, got %+v", gmCur)
	}

	// Negative limit (-2) returns exactly 2 docs with singleBatch (cursor.id == 0)
	fNeg := c.opMsg(t, "edge", Doc{
		{Key: "find", Value: "nums"},
		{Key: "sort", Value: Doc{{Key: "_id", Value: int32(1)}}},
		{Key: "limit", Value: int32(-2)},
	})
	assertOK(t, fNeg)
	curNeg, _ := fNeg.SubDoc("cursor")
	fbNeg, _ := curNeg.Array("firstBatch")
	if len(fbNeg) != 2 || curNeg.Int64("id", 0) != 0 {
		t.Fatalf("expected 2 docs and cursor id=0 for limit:-2, got %+v", curNeg)
	}

	// Aggregation-pipeline update works properly
	uPipe := c.opMsg(t, "edge", Doc{
		{Key: "update", Value: "nums"},
		{Key: "updates", Value: []any{Doc{
			{Key: "q", Value: Doc{{Key: "_id", Value: int32(1)}}},
			{Key: "u", Value: []any{
				Doc{{Key: "$set", Value: Doc{{Key: "doubled", Value: Doc{{Key: "$multiply", Value: []any{"$v", int32(2)}}}}}}},
			}},
		}}},
	})
	assertOK(t, uPipe)
	if uPipe.Int64("nModified", 0) != 1 {
		t.Fatalf("expected pipeline update nModified=1, got %+v", uPipe)
	}
	check := c.opMsg(t, "edge", Doc{{Key: "find", Value: "nums"}, {Key: "filter", Value: Doc{{Key: "_id", Value: int32(1)}}}})
	cCur, _ := check.SubDoc("cursor")
	cBatch, _ := cCur.Array("firstBatch")
	if cBatch[0].(Doc).Int64("doubled", 0) != 20 {
		t.Fatalf("expected doubled=20 after pipeline update, got %+v", cBatch[0])
	}

	// Missing 'u' returns BadValue error
	uBad := c.opMsg(t, "edge", Doc{
		{Key: "update", Value: "nums"},
		{Key: "updates", Value: []any{Doc{{Key: "q", Value: Doc{{Key: "_id", Value: int32(1)}}}}}},
	})
	if okV, _ := uBad.Get("ok"); okV != float64(0) {
		t.Fatalf("expected ok=0 when update spec missing u, got %+v", uBad)
	}
}

func TestPipelinedOpMsgWithMoreToComeFlushesFirstResponse(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	conn, err := net.DialTimeout("tcp", svc.Addr(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	encodeClientOpMsg := func(reqID int32, flags uint32, body Doc) []byte {
		bBytes, err := MarshalBSON(body)
		if err != nil {
			t.Fatal(err)
		}
		frame := make([]byte, 21, 21+len(bBytes))
		frame = append(frame, bBytes...)
		binary.LittleEndian.PutUint32(frame[0:4], uint32(len(frame)))
		binary.LittleEndian.PutUint32(frame[4:8], uint32(reqID))
		binary.LittleEndian.PutUint32(frame[8:12], 0)
		binary.LittleEndian.PutUint32(frame[12:16], uint32(OpMsg))
		binary.LittleEndian.PutUint32(frame[16:20], flags)
		frame[20] = 0
		return frame
	}

	// Send req #1 (ping, expects reply) + req #2 (insert with MoreToCome, no reply) in one write!
	f1 := encodeClientOpMsg(1, 0, Doc{{Key: "ping", Value: int32(1)}, {Key: "$db", Value: "admin"}})
	f2 := encodeClientOpMsg(2, opMsgFlagMoreToCome, Doc{
		{Key: "insert", Value: "pipe"},
		{Key: "documents", Value: []any{Doc{{Key: "_id", Value: "p1"}}}},
		{Key: "$db", Value: "pipedb"},
	})
	combined := append(f1, f2...)
	if _, err := conn.Write(combined); err != nil {
		t.Fatal(err)
	}

	// Reply to req #1 MUST arrive immediately without stalling behind MoreToCome req #2
	var hdr [16]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		t.Fatalf("pipelined response starved/timed out: %v", err)
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	respTo := int32(binary.LittleEndian.Uint32(hdr[8:12]))
	if respTo != 1 {
		t.Fatalf("expected responseTo=1, got %d", respTo)
	}
	payload := make([]byte, msgLen-16)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatal(err)
	}
	rep, err := UnmarshalBSON(payload[5:])
	if err != nil {
		t.Fatal(err)
	}
	assertOK(t, rep)
}

func TestConcurrentStartStopInspectMetricsRace(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	opts := core.StartOptions{
		Project: "raceproj",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{"fsync": "no"},
	}

	if err := svc.Start(context.Background(), opts); err != nil {
		t.Fatal(err)
	}

	stopWorkers := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stopWorkers:
					return
				default:
					_ = svc.Metrics()
					_, _ = svc.Inspect(context.Background(), "overview", nil)
					_, _ = svc.Inspect(context.Background(), "insert_doc", map[string]any{
						"db":         "racedb",
						"collection": "items",
						"document":   fmt.Sprintf(`{"worker": %d}`, id),
					})
					_, _ = svc.ExecuteCommand("racedb", Doc{{Key: "ping", Value: int32(1)}}, "race")
				}
			}
		}(i)
	}

	for cycle := 0; cycle < 3; cycle++ {
		time.Sleep(15 * time.Millisecond)
		if err := svc.Stop(context.Background()); err != nil {
			t.Fatalf("Stop cycle %d: %v", cycle, err)
		}
		if err := svc.Start(context.Background(), opts); err != nil {
			t.Fatalf("Start cycle %d: %v", cycle, err)
		}
	}

	close(stopWorkers)
	wg.Wait()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// --- 10. Benchmarks ---

func BenchmarkInsert(b *testing.B) {
	store := newStore(nil)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := store.InsertOne("bench", "docs", Doc{
			{Key: "name", Value: "item"},
			{Key: "seq", Value: int32(i)},
			{Key: "tags", Value: []any{"a", "b"}},
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFindByID(b *testing.B) {
	store := newStore(nil)
	const n = 10000
	for i := 0; i < n; i++ {
		_, _ = store.InsertOne("bench", "docs", Doc{
			{Key: "_id", Value: int32(i)},
			{Key: "email", Value: fmt.Sprintf("u%d@midbox.dev", i)},
			{Key: "score", Value: int32(i % 100)},
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, _, err := store.Find("bench", "docs", FindOptions{
			Filter: Doc{{Key: "_id", Value: int32(i % n)}},
		})
		if err != nil || len(docs) != 1 {
			b.Fatalf("find failed: len=%d err=%v", len(docs), err)
		}
	}
}

func BenchmarkFindBySecondaryIndex(b *testing.B) {
	store := newStore(nil)
	_, _, _, _ = store.CreateIndex("bench", "docs", IndexDef{
		Name: "email_1", Key: Doc{{Key: "email", Value: int32(1)}}, Unique: true,
	})
	const n = 10000
	emails := make([]string, n)
	for i := 0; i < n; i++ {
		emails[i] = fmt.Sprintf("u%d@midbox.dev", i)
		_, _ = store.InsertOne("bench", "docs", Doc{
			{Key: "_id", Value: int32(i)},
			{Key: "email", Value: emails[i]},
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, _, err := store.Find("bench", "docs", FindOptions{
			Filter: Doc{{Key: "email", Value: emails[i%n]}},
		})
		if err != nil || len(docs) != 1 {
			b.Fatalf("indexed find failed: len=%d err=%v", len(docs), err)
		}
	}
}

func BenchmarkWireInsertFind(b *testing.B) {
	svc := startTestService(b, "")
	c := dialWire(b, svc.Addr())
	defer c.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int32(i)
		c.opMsg(b, "bench", Doc{
			{Key: "insert", Value: "items"},
			{Key: "documents", Value: []any{Doc{{Key: "_id", Value: id}, {Key: "v", Value: "ok"}}}},
		})
		c.opMsg(b, "bench", Doc{
			{Key: "find", Value: "items"},
			{Key: "filter", Value: Doc{{Key: "_id", Value: id}}},
		})
	}
}

func TestPermissiveAuthCommands(t *testing.T) {
	svc := startTestService(t, t.TempDir())
	c := dialWire(t, svc.Addr())
	defer c.Close()

	// getnonce succeeds
	nonceResp := c.opMsg(t, "admin", Doc{{Key: "getnonce", Value: int32(1)}})
	assertOK(t, nonceResp)
	if nonceResp.String("nonce", "") == "" {
		t.Fatalf("getnonce missing nonce: %+v", nonceResp)
	}

	// legacy authenticate with arbitrary credentials succeeds
	authResp := c.opMsg(t, "admin", Doc{
		{Key: "authenticate", Value: int32(1)},
		{Key: "user", Value: "prod-user"},
		{Key: "nonce", Value: "0000000000000000"},
		{Key: "key", Value: "arbitrary-digest"},
	})
	assertOK(t, authResp)

	// saslStart (PLAIN) with arbitrary payload completes immediately
	saslResp := c.opMsg(t, "admin", Doc{
		{Key: "saslStart", Value: int32(1)},
		{Key: "mechanism", Value: "PLAIN"},
		{Key: "payload", Value: Binary{Subtype: 0, Data: []byte("\x00any-user\x00any-pass")}},
	})
	assertOK(t, saslResp)
	if !saslResp.Bool("done", false) {
		t.Fatalf("saslStart expected done=true: %+v", saslResp)
	}

	// saslContinue succeeds
	contResp := c.opMsg(t, "admin", Doc{
		{Key: "saslContinue", Value: int32(1)},
		{Key: "conversationId", Value: int32(1)},
		{Key: "payload", Value: Binary{Subtype: 0, Data: []byte{}}},
	})
	assertOK(t, contResp)
	if !contResp.Bool("done", false) {
		t.Fatalf("saslContinue expected done=true: %+v", contResp)
	}
}
