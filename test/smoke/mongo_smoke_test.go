package smoke

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/leo/midbox/internal/services/mongo"
)

// --- Real TCP MongoDB Wire Client (OP_QUERY + OP_MSG over net.Conn) ---

type mongoWireClient struct {
	t      *testing.T
	conn   net.Conn
	r      *bufio.Reader
	reqSeq int32
}

func dialMongo(t *testing.T, addr string) *mongoWireClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial mongo %s: %v", addr, err)
	}
	return &mongoWireClient{t: t, conn: conn, r: bufio.NewReader(conn)}
}

func (c *mongoWireClient) close() { _ = c.conn.Close() }

func (c *mongoWireClient) opQuery(fullColl string, query mongo.Doc) mongo.Doc {
	c.t.Helper()
	c.reqSeq++
	qBytes, err := mongo.MarshalBSON(query)
	if err != nil {
		c.t.Fatalf("marshal opQuery: %v", err)
	}
	frame := make([]byte, 16, 16+4+len(fullColl)+1+8+len(qBytes))
	frame = binary.LittleEndian.AppendUint32(frame, 0)
	frame = append(frame, fullColl...)
	frame = append(frame, 0)
	frame = binary.LittleEndian.AppendUint32(frame, 0)
	frame = binary.LittleEndian.AppendUint32(frame, 0xffffffff)
	frame = append(frame, qBytes...)

	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(frame[4:8], uint32(c.reqSeq))
	binary.LittleEndian.PutUint32(frame[8:12], 0)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(mongo.OpQuery))

	_ = c.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(frame); err != nil {
		c.t.Fatalf("write opQuery: %v", err)
	}
	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		c.t.Fatalf("read opReply hdr: %v", err)
	}
	msgLen := int(binary.LittleEndian.Uint32(hdr[0:4]))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != mongo.OpReply {
		c.t.Fatalf("expected OP_REPLY (1), got %d", opCode)
	}
	body := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, body); err != nil {
		c.t.Fatalf("read opReply body: %v", err)
	}
	doc, err := mongo.UnmarshalBSON(body[20:])
	if err != nil {
		c.t.Fatalf("unmarshal opReply: %v", err)
	}
	return doc
}

func (c *mongoWireClient) opMsg(db string, body mongo.Doc) mongo.Doc {
	c.t.Helper()
	return c.opMsgSeq(db, body, "", nil)
}

func (c *mongoWireClient) opMsgSeq(db string, body mongo.Doc, seqIdent string, seqDocs []mongo.Doc) mongo.Doc {
	c.t.Helper()
	c.reqSeq++
	full := body.Clone()
	if !full.Has("$db") {
		full.Set("$db", db)
	}
	bBytes, err := mongo.MarshalBSON(full)
	if err != nil {
		c.t.Fatalf("marshal opMsg: %v", err)
	}

	frame := make([]byte, 21, 21+len(bBytes)+128)
	frame = append(frame, bBytes...)

	if seqIdent != "" && len(seqDocs) > 0 {
		frame = append(frame, 1) // Section Kind 1: Document Sequence
		seqStart := len(frame)
		frame = append(frame, 0, 0, 0, 0)
		frame = append(frame, seqIdent...)
		frame = append(frame, 0)
		for _, sd := range seqDocs {
			frame, err = mongo.AppendBSONDoc(frame, sd)
			if err != nil {
				c.t.Fatalf("append seq doc: %v", err)
			}
		}
		binary.LittleEndian.PutUint32(frame[seqStart:seqStart+4], uint32(len(frame)-seqStart))
	}

	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(frame)))
	binary.LittleEndian.PutUint32(frame[4:8], uint32(c.reqSeq))
	binary.LittleEndian.PutUint32(frame[8:12], 0)
	binary.LittleEndian.PutUint32(frame[12:16], uint32(mongo.OpMsg))
	binary.LittleEndian.PutUint32(frame[16:20], 0)
	frame[20] = 0 // Section Kind 0

	_ = c.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(frame); err != nil {
		c.t.Fatalf("write opMsg: %v", err)
	}
	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		c.t.Fatalf("read opMsg hdr: %v", err)
	}
	msgLen := int(binary.LittleEndian.Uint32(hdr[0:4]))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != mongo.OpMsg {
		c.t.Fatalf("expected OP_MSG (2013), got %d", opCode)
	}
	payload := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		c.t.Fatalf("read opMsg body: %v", err)
	}
	doc, err := mongo.UnmarshalBSON(payload[5:])
	if err != nil {
		c.t.Fatalf("unmarshal opMsg: %v", err)
	}
	return doc
}

func (c *mongoWireClient) opCompressedMsg(db string, body mongo.Doc, compressorID uint8) mongo.Doc {
	c.t.Helper()
	c.reqSeq++
	full := body.Clone()
	if !full.Has("$db") {
		full.Set("$db", db)
	}
	bBytes, err := mongo.MarshalBSON(full)
	if err != nil {
		c.t.Fatalf("marshal opCompressedMsg: %v", err)
	}
	inner := make([]byte, 5, 5+len(bBytes))
	binary.LittleEndian.PutUint32(inner[0:4], 0)
	inner[4] = 0
	inner = append(inner, bBytes...)

	frame, err := mongo.EncodeOpCompressed(c.reqSeq, 0, mongo.OpMsg, compressorID, inner)
	if err != nil {
		c.t.Fatalf("EncodeOpCompressed: %v", err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.conn.Write(frame); err != nil {
		c.t.Fatalf("write opCompressedMsg: %v", err)
	}
	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		c.t.Fatalf("read opMsg hdr: %v", err)
	}
	msgLen := int(binary.LittleEndian.Uint32(hdr[0:4]))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != mongo.OpMsg {
		c.t.Fatalf("expected OP_MSG (2013), got %d", opCode)
	}
	payload := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		c.t.Fatalf("read opMsg body: %v", err)
	}
	doc, err := mongo.UnmarshalBSON(payload[5:])
	if err != nil {
		c.t.Fatalf("unmarshal opMsg: %v", err)
	}
	return doc
}

func assertMongoOK(t *testing.T, doc mongo.Doc) {
	t.Helper()
	v, _ := doc.Get("ok")
	switch n := v.(type) {
	case float64:
		if n == 1 {
			return
		}
	case int32:
		if n == 1 {
			return
		}
	case int64:
		if n == 1 {
			return
		}
	}
	t.Fatalf("expected mongo ok=1, got %+v", doc)
}

func TestSmokeMongo(t *testing.T) {
	env := startEnv(t)
	addr := env.startService(t, "mongo", map[string]any{
		"default_db":  "smoke",
		"fsync":       "always",
		"max_bson_mb": 16,
	})

	t.Run("protocol/handshake_and_admin", func(t *testing.T) {
		c := dialMongo(t, addr)
		defer c.close()

		rep := c.opQuery("admin.$cmd", mongo.Doc{
			{Key: "isMaster", Value: int32(1)},
			{Key: "helloOk", Value: true},
		})
		assertMongoOK(t, rep)
		if !rep.Bool("ismaster", false) || !rep.Bool("isWritablePrimary", false) {
			t.Fatalf("isMaster unexpected: %+v", rep)
		}

		for _, cmd := range []mongo.Doc{
			{{Key: "hello", Value: int32(1)}},
			{{Key: "ping", Value: int32(1)}},
			{{Key: "buildInfo", Value: int32(1)}},
		} {
			assertMongoOK(t, c.opMsg("admin", cmd))
		}
	})

	t.Run("protocol/crud_query_cursors_updates", func(t *testing.T) {
		c := dialMongo(t, addr)
		defer c.close()

		// Insert batch via OP_MSG section kind 1
		ins := c.opMsgSeq("smoke", mongo.Doc{{Key: "insert", Value: "users"}}, "documents", []mongo.Doc{
			{{Key: "_id", Value: "u1"}, {Key: "name", Value: "Alice"}, {Key: "age", Value: int32(28)}, {Key: "role", Value: "admin"}, {Key: "score", Value: int32(100)}, {Key: "tags", Value: []any{"go"}}},
			{{Key: "_id", Value: "u2"}, {Key: "name", Value: "Bob"}, {Key: "age", Value: int32(34)}, {Key: "role", Value: "dev"}, {Key: "score", Value: int32(80)}, {Key: "tags", Value: []any{"rust"}}},
			{{Key: "_id", Value: "u3"}, {Key: "name", Value: "Alina"}, {Key: "age", Value: int32(23)}, {Key: "role", Value: "dev"}, {Key: "score", Value: int32(90)}, {Key: "tags", Value: []any{"ts"}}},
			{{Key: "_id", Value: "u4"}, {Key: "name", Value: "Dave"}, {Key: "age", Value: int32(41)}, {Key: "role", Value: "ops"}, {Key: "score", Value: int32(70)}, {Key: "tags", Value: []any{"k8s"}}},
		})
		assertMongoOK(t, ins)
		if ins.Int64("n", 0) != 4 {
			t.Fatalf("insert n=%d want 4", ins.Int64("n", 0))
		}

		// Find with $gt, $in, $regex, sort, projection, skip, limit
		f := c.opMsg("smoke", mongo.Doc{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: mongo.Doc{
				{Key: "age", Value: mongo.Doc{{Key: "$gt", Value: int32(20)}}},
				{Key: "role", Value: mongo.Doc{{Key: "$in", Value: []any{"admin", "dev"}}}},
				{Key: "name", Value: mongo.Doc{{Key: "$regex", Value: "^Al"}, {Key: "$options", Value: "i"}}},
			}},
			{Key: "sort", Value: mongo.Doc{{Key: "age", Value: int32(-1)}}},
			{Key: "projection", Value: mongo.Doc{{Key: "_id", Value: int32(0)}, {Key: "name", Value: int32(1)}, {Key: "age", Value: int32(1)}}},
			{Key: "skip", Value: int32(1)},
			{Key: "limit", Value: int32(1)},
		})
		assertMongoOK(t, f)
		cur, _ := f.SubDoc("cursor")
		fb, _ := cur.Array("firstBatch")
		if len(fb) != 1 || fb[0].(mongo.Doc).String("name", "") != "Alina" || fb[0].(mongo.Doc).Has("_id") {
			t.Fatalf("find filter/sort/proj/skip/limit unexpected: %+v", fb)
		}

		// batchSize: 0 -> getMore -> killCursors
		f0 := c.opMsg("smoke", mongo.Doc{
			{Key: "find", Value: "users"},
			{Key: "sort", Value: mongo.Doc{{Key: "_id", Value: int32(1)}}},
			{Key: "batchSize", Value: int32(0)},
		})
		assertMongoOK(t, f0)
		cur0, _ := f0.SubDoc("cursor")
		fb0, _ := cur0.Array("firstBatch")
		cid := cur0.Int64("id", 0)
		if len(fb0) != 0 || cid == 0 {
			t.Fatalf("batchSize:0 expected empty firstBatch & non-zero cursor id, got %+v", cur0)
		}

		gm := c.opMsg("smoke", mongo.Doc{
			{Key: "getMore", Value: cid},
			{Key: "collection", Value: "users"},
			{Key: "batchSize", Value: int32(2)},
		})
		assertMongoOK(t, gm)
		gmCur, _ := gm.SubDoc("cursor")
		nb, _ := gmCur.Array("nextBatch")
		if len(nb) != 2 || gmCur.Int64("id", 0) != cid {
			t.Fatalf("getMore unexpected: %+v", gmCur)
		}

		kr := c.opMsg("smoke", mongo.Doc{
			{Key: "killCursors", Value: "users"},
			{Key: "cursors", Value: []any{cid}},
		})
		assertMongoOK(t, kr)
		killed, _ := kr.Array("cursorsKilled")
		if len(killed) != 1 {
			t.Fatalf("killCursors unexpected: %+v", kr)
		}
		deadGM := c.opMsg("smoke", mongo.Doc{{Key: "getMore", Value: cid}, {Key: "collection", Value: "users"}})
		if deadGM.Int64("code", 0) != 43 {
			t.Fatalf("expected CursorNotFound(43) after killCursors, got %+v", deadGM)
		}

		// Update: $set, $inc, $push, upsert, and aggregation-pipeline update
		upd := c.opMsgSeq("smoke", mongo.Doc{{Key: "update", Value: "users"}}, "updates", []mongo.Doc{
			{
				{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "u1"}}},
				{Key: "u", Value: mongo.Doc{
					{Key: "$set", Value: mongo.Doc{{Key: "tier", Value: "gold"}}},
					{Key: "$inc", Value: mongo.Doc{{Key: "score", Value: int32(15)}}},
					{Key: "$push", Value: mongo.Doc{{Key: "tags", Value: "mongo"}}},
				}},
			},
			{
				{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "u5"}}},
				{Key: "u", Value: mongo.Doc{{Key: "$set", Value: mongo.Doc{{Key: "name", Value: "Eve"}, {Key: "role", Value: "dev"}, {Key: "score", Value: int32(50)}}}}},
				{Key: "upsert", Value: true},
			},
			{
				{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "u2"}}},
				{Key: "u", Value: []any{
					mongo.Doc{{Key: "$set", Value: mongo.Doc{{Key: "doubled", Value: mongo.Doc{{Key: "$multiply", Value: []any{"$score", int32(2)}}}}}}},
				}},
			},
		})
		assertMongoOK(t, upd)
		if upd.Int64("n", 0) != 3 || upd.Int64("nModified", 0) != 2 {
			t.Fatalf("update unexpected: %+v", upd)
		}

		// Verify u2 pipeline update
		checkU2 := c.opMsg("smoke", mongo.Doc{{Key: "find", Value: "users"}, {Key: "filter", Value: mongo.Doc{{Key: "_id", Value: "u2"}}}})
		u2Cur, _ := checkU2.SubDoc("cursor")
		u2Batch, _ := u2Cur.Array("firstBatch")
		if u2Batch[0].(mongo.Doc).Int64("doubled", 0) != 160 {
			t.Fatalf("pipeline update doubled mismatch: %+v", u2Batch[0])
		}

		// Delete via OP_MSG section kind 1
		del := c.opMsgSeq("smoke", mongo.Doc{{Key: "delete", Value: "users"}}, "deletes", []mongo.Doc{
			{{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "u4"}}}, {Key: "limit", Value: int32(1)}},
		})
		assertMongoOK(t, del)
		if del.Int64("n", 0) != 1 {
			t.Fatalf("delete unexpected: %+v", del)
		}
	})

	t.Run("protocol/unique_index_and_aggregate", func(t *testing.T) {
		c := dialMongo(t, addr)
		defer c.close()

		// Unique index + E11000 enforcement
		ci := c.opMsg("smoke", mongo.Doc{
			{Key: "createIndexes", Value: "accounts"},
			{Key: "indexes", Value: []any{
				mongo.Doc{
					{Key: "key", Value: mongo.Doc{{Key: "email", Value: int32(1)}}},
					{Key: "name", Value: "email_unique"},
					{Key: "unique", Value: true},
				},
			}},
		})
		assertMongoOK(t, ci)

		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "accounts"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "a1"}, {Key: "email", Value: "leo@midbox.dev"}},
			}},
		}))
		dup := c.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "accounts"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "a2"}, {Key: "email", Value: "leo@midbox.dev"}},
			}},
		})
		we, ok := dup.Array("writeErrors")
		if !ok || len(we) != 1 || we[0].(mongo.Doc).Int64("code", 0) != 11000 {
			t.Fatalf("expected E11000 duplicate key error, got %+v", dup)
		}

		// Aggregate $match -> $group -> $sort on users
		agg := c.opMsg("smoke", mongo.Doc{
			{Key: "aggregate", Value: "users"},
			{Key: "pipeline", Value: []any{
				mongo.Doc{{Key: "$match", Value: mongo.Doc{{Key: "score", Value: mongo.Doc{{Key: "$gte", Value: int32(50)}}}}}},
				mongo.Doc{{Key: "$group", Value: mongo.Doc{
					{Key: "_id", Value: "$role"},
					{Key: "totalScore", Value: mongo.Doc{{Key: "$sum", Value: "$score"}}},
					{Key: "count", Value: mongo.Doc{{Key: "$sum", Value: int32(1)}}},
				}}},
				mongo.Doc{{Key: "$sort", Value: mongo.Doc{{Key: "totalScore", Value: int32(-1)}}}},
			}},
			{Key: "cursor", Value: mongo.Doc{}},
		})
		assertMongoOK(t, agg)
		cur, _ := agg.SubDoc("cursor")
		rows, _ := cur.Array("firstBatch")
		if len(rows) != 2 || rows[0].(mongo.Doc).String("_id", "") != "dev" || rows[0].(mongo.Doc).Int64("totalScore", 0) != 220 {
			t.Fatalf("aggregate unexpected: %+v", rows)
		}
	})

	t.Run("inspector/actions", func(t *testing.T) {
		seed := env.inspect(t, "mongo", "seed_demo", map[string]any{"db": "demo"})
		if seed["status"] != "seeded" || int(seed["documents"].(float64)) < 5 {
			t.Fatalf("mongo seed_demo unexpected: %+v", seed)
		}

		dbs := env.inspect(t, "mongo", "databases", nil)
		if len(dbs["databases"].([]any)) < 2 {
			t.Fatalf("mongo databases unexpected: %+v", dbs)
		}

		colls := env.inspect(t, "mongo", "collections", map[string]any{"db": "demo"})
		if len(colls["collections"].([]any)) < 2 {
			t.Fatalf("mongo collections unexpected: %+v", colls)
		}

		found := env.inspect(t, "mongo", "find", map[string]any{
			"db":         "smoke",
			"collection": "users",
			"filter":     `{"_id":"u1"}`,
		})
		if int(found["total"].(float64)) != 1 {
			t.Fatalf("mongo inspector find unexpected: %+v", found)
		}
	})

	t.Run("persistence/restart", func(t *testing.T) {
		// Compact snapshot + write one incremental WAL document, then restart.
		env.inspect(t, "mongo", "compact", nil)
		c1 := dialMongo(t, addr)
		defer c1.close()
		assertMongoOK(t, c1.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "accounts"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "a3"}, {Key: "email", Value: "wal@midbox.dev"}},
			}},
		}))
		c1.close()

		addr = env.restartService(t, "mongo")

		c2 := dialMongo(t, addr)
		defer c2.close()

		f := c2.opMsg("smoke", mongo.Doc{
			{Key: "find", Value: "accounts"},
			{Key: "sort", Value: mongo.Doc{{Key: "_id", Value: int32(1)}}},
		})
		assertMongoOK(t, f)
		cur, _ := f.SubDoc("cursor")
		fb, _ := cur.Array("firstBatch")
		if len(fb) != 2 || fb[0].(mongo.Doc).String("_id", "") != "a1" || fb[1].(mongo.Doc).String("_id", "") != "a3" {
			t.Fatalf("docs lost across snapshot+WAL restart: %+v", fb)
		}

		// Unique index constraint must also survive restart
		dup := c2.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "accounts"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "a4"}, {Key: "email", Value: "leo@midbox.dev"}},
			}},
		})
		we, ok := dup.Array("writeErrors")
		if !ok || len(we) != 1 || we[0].(mongo.Doc).Int64("code", 0) != 11000 {
			t.Fatalf("expected E11000 after restart, got %+v", dup)
		}
	})

	t.Run("protocol/upgrades_positional_agg_ttl_explain_compressed", func(t *testing.T) {
		c := dialMongo(t, addr)
		defer c.close()

		// 1) OP_COMPRESSED negotiation in hello + snappy/zlib/zstd round-trips
		h := c.opMsg("admin", mongo.Doc{
			{Key: "hello", Value: int32(1)},
			{Key: "compression", Value: []any{"snappy", "zlib", "zstd"}},
		})
		assertMongoOK(t, h)
		compList, ok := h.Array("compression")
		if !ok || len(compList) != 3 {
			t.Fatalf("expected compression negotiation [snappy zlib zstd], got %+v", h)
		}
		for _, compID := range []uint8{mongo.CompressorSnappy, mongo.CompressorZlib, mongo.CompressorZstd} {
			assertMongoOK(t, c.opCompressedMsg("admin", mongo.Doc{{Key: "ping", Value: int32(1)}}, compID))
		}

		// 2) Positional $, $[], $[id] + arrayFilters & $pullAll
		assertMongoOK(t, c.opCompressedMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "carts"},
			{Key: "documents", Value: []any{
				mongo.Doc{
					{Key: "_id", Value: "cart1"},
					{Key: "scores", Value: []any{int32(10), int32(20)}},
					{Key: "tags", Value: []any{"a", "drop1", "b", "drop2"}},
					{Key: "items", Value: []any{
						mongo.Doc{{Key: "sku", Value: "S1"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: int32(50)}},
						mongo.Doc{{Key: "sku", Value: "S2"}, {Key: "qty", Value: int32(3)}, {Key: "price", Value: int32(40)}},
					}},
				},
			}},
		}, mongo.CompressorZstd))

		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "update", Value: "carts"},
			{Key: "updates", Value: []any{
				mongo.Doc{
					{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "cart1"}, {Key: "items.sku", Value: "S1"}}},
					{Key: "u", Value: mongo.Doc{{Key: "$set", Value: mongo.Doc{{Key: "items.$.qty", Value: int32(2)}}}}},
				},
				mongo.Doc{
					{Key: "q", Value: mongo.Doc{{Key: "_id", Value: "cart1"}}},
					{Key: "u", Value: mongo.Doc{
						{Key: "$inc", Value: mongo.Doc{{Key: "scores.$[]", Value: int32(5)}}},
						{Key: "$set", Value: mongo.Doc{{Key: "items.$[el].price", Value: int32(25)}}},
						{Key: "$pullAll", Value: mongo.Doc{{Key: "tags", Value: []any{"drop1", "drop2"}}}},
					}},
					{Key: "arrayFilters", Value: []any{
						mongo.Doc{{Key: "el.qty", Value: mongo.Doc{{Key: "$gte", Value: int32(2)}}}},
					}},
				},
			}},
		}))

		cartRes := c.opMsg("smoke", mongo.Doc{
			{Key: "find", Value: "carts"},
			{Key: "filter", Value: mongo.Doc{{Key: "_id", Value: "cart1"}}},
		})
		cartCur, _ := cartRes.SubDoc("cursor")
		cartBatch, _ := cartCur.Array("firstBatch")
		cart := cartBatch[0].(mongo.Doc)
		scores, _ := cart.Array("scores")
		tags, _ := cart.Array("tags")
		items, _ := cart.Array("items")
		if len(scores) != 2 || scores[0] != int32(15) || scores[1] != int32(25) {
			t.Fatalf("positional $[] scores mismatch: %+v", scores)
		}
		if len(tags) != 2 || tags[0] != "a" || tags[1] != "b" {
			t.Fatalf("$pullAll tags mismatch: %+v", tags)
		}
		if items[0].(mongo.Doc).Int64("qty", 0) != 2 || items[0].(mongo.Doc).Int64("price", 0) != 25 || items[1].(mongo.Doc).Int64("price", 0) != 25 {
			t.Fatalf("positional $ / $[el] items mismatch: %+v", items)
		}

		// 3) $expr and $mod
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "ledgers"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "l1"}, {Key: "spent", Value: int32(150)}, {Key: "budget", Value: int32(100)}, {Key: "n", Value: int32(6)}, {Key: "nested", Value: mongo.Doc{{Key: "k", Value: "v1"}}}},
				mongo.Doc{{Key: "_id", Value: "l2"}, {Key: "spent", Value: int32(40)}, {Key: "budget", Value: int32(100)}, {Key: "n", Value: int32(7)}, {Key: "nested", Value: mongo.Doc{{Key: "k", Value: "v2"}}}},
				mongo.Doc{{Key: "_id", Value: "l3"}, {Key: "spent", Value: int32(220)}, {Key: "budget", Value: int32(200)}, {Key: "n", Value: int32(9)}, {Key: "nested", Value: mongo.Doc{{Key: "k", Value: "v3"}}}},
			}},
		}))
		emRes := c.opMsg("smoke", mongo.Doc{
			{Key: "find", Value: "ledgers"},
			{Key: "filter", Value: mongo.Doc{
				{Key: "$expr", Value: mongo.Doc{{Key: "$gt", Value: []any{"$spent", "$budget"}}}},
				{Key: "n", Value: mongo.Doc{{Key: "$mod", Value: []any{int32(3), int32(0)}}}},
			}},
			{Key: "sort", Value: mongo.Doc{{Key: "_id", Value: int32(1)}}},
		})
		emCur, _ := emRes.SubDoc("cursor")
		emBatch, _ := emCur.Array("firstBatch")
		if len(emBatch) != 2 || emBatch[0].(mongo.Doc).String("_id", "") != "l1" || emBatch[1].(mongo.Doc).String("_id", "") != "l3" {
			t.Fatalf("$expr + $mod mismatch: %+v", emBatch)
		}

		// 4) Aggregation: $facet, $bucket, $lookup pipeline, $unionWith, $replaceRoot, $sample, $out, $merge
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "extra_ledgers"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "l4"}, {Key: "spent", Value: int32(90)}, {Key: "budget", Value: int32(80)}, {Key: "n", Value: int32(12)}, {Key: "nested", Value: mongo.Doc{{Key: "k", Value: "v4"}}}},
			}},
		}))
		aggUp := c.opMsg("smoke", mongo.Doc{
			{Key: "aggregate", Value: "ledgers"},
			{Key: "pipeline", Value: []any{
				mongo.Doc{{Key: "$unionWith", Value: "extra_ledgers"}},
				mongo.Doc{{Key: "$facet", Value: mongo.Doc{
					{Key: "buckets", Value: []any{
						mongo.Doc{{Key: "$bucket", Value: mongo.Doc{
							{Key: "groupBy", Value: "$spent"},
							{Key: "boundaries", Value: []any{int32(0), int32(100), int32(200)}},
							{Key: "default", Value: "high"},
						}}},
					}},
					{Key: "sampled", Value: []any{
						mongo.Doc{{Key: "$sample", Value: mongo.Doc{{Key: "size", Value: int32(2)}}}},
					}},
					{Key: "unwrapped", Value: []any{
						mongo.Doc{{Key: "$match", Value: mongo.Doc{{Key: "_id", Value: "l1"}}}},
						mongo.Doc{{Key: "$replaceRoot", Value: mongo.Doc{{Key: "newRoot", Value: "$nested"}}}},
					}},
					{Key: "joined", Value: []any{
						mongo.Doc{{Key: "$match", Value: mongo.Doc{{Key: "_id", Value: "l1"}}}},
						mongo.Doc{{Key: "$lookup", Value: mongo.Doc{
							{Key: "from", Value: "extra_ledgers"},
							{Key: "let", Value: mongo.Doc{{Key: "minBudget", Value: "$budget"}}},
							{Key: "pipeline", Value: []any{
								mongo.Doc{{Key: "$match", Value: mongo.Doc{
									{Key: "$expr", Value: mongo.Doc{{Key: "$lt", Value: []any{"$budget", "$$minBudget"}}}},
								}}},
							}},
							{Key: "as", Value: "smaller"},
						}}},
					}},
				}}},
			}},
			{Key: "cursor", Value: mongo.Doc{}},
		})
		assertMongoOK(t, aggUp)
		aCur, _ := aggUp.SubDoc("cursor")
		aBatch, _ := aCur.Array("firstBatch")
		fOut := aBatch[0].(mongo.Doc)
		bArr, _ := fOut.Array("buckets")
		sArr, _ := fOut.Array("sampled")
		uArr, _ := fOut.Array("unwrapped")
		jArr, _ := fOut.Array("joined")
		if len(bArr) != 3 || len(sArr) != 2 || len(uArr) != 1 || uArr[0].(mongo.Doc).String("k", "") != "v1" {
			t.Fatalf("facet/bucket/sample/replaceRoot unexpected: %+v", fOut)
		}
		jSmaller, _ := jArr[0].(mongo.Doc).Array("smaller")
		if len(jSmaller) != 1 || jSmaller[0].(mongo.Doc).String("_id", "") != "l4" {
			t.Fatalf("$lookup pipeline unexpected: %+v", jArr)
		}

		// $out + $merge
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "aggregate", Value: "ledgers"},
			{Key: "pipeline", Value: []any{
				mongo.Doc{{Key: "$match", Value: mongo.Doc{{Key: "_id", Value: "l1"}}}},
				mongo.Doc{{Key: "$out", Value: "rollup"}},
			}},
			{Key: "cursor", Value: mongo.Doc{}},
		}))
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "aggregate", Value: "extra_ledgers"},
			{Key: "pipeline", Value: []any{
				mongo.Doc{{Key: "$merge", Value: mongo.Doc{
					{Key: "into", Value: "rollup"},
					{Key: "whenMatched", Value: "merge"},
					{Key: "whenNotMatched", Value: "insert"},
				}}},
			}},
			{Key: "cursor", Value: mongo.Doc{}},
		}))
		if cnt := c.opMsg("smoke", mongo.Doc{{Key: "count", Value: "rollup"}}).Int64("n", 0); cnt != 2 {
			t.Fatalf("expected rollup count=2 after $out+$merge, got %d", cnt)
		}

		// 5) renameCollection + explain (IXSCAN vs COLLSCAN)
		assertMongoOK(t, c.opMsg("admin", mongo.Doc{
			{Key: "renameCollection", Value: "smoke.rollup"},
			{Key: "to", Value: "smoke.rollup_v2"},
			{Key: "dropTarget", Value: true},
		}))
		exIdx := c.opMsg("smoke", mongo.Doc{
			{Key: "explain", Value: mongo.Doc{
				{Key: "find", Value: "rollup_v2"},
				{Key: "filter", Value: mongo.Doc{{Key: "_id", Value: "l1"}}},
			}},
		})
		assertMongoOK(t, exIdx)
		qp1, _ := exIdx.SubDoc("queryPlanner")
		wp1, _ := qp1.SubDoc("winningPlan")
		if wp1.String("stage", "") != "IXSCAN" {
			t.Fatalf("expected IXSCAN on _id, got %+v", wp1)
		}
		exScan := c.opMsg("smoke", mongo.Doc{
			{Key: "explain", Value: mongo.Doc{
				{Key: "find", Value: "rollup_v2"},
				{Key: "filter", Value: mongo.Doc{{Key: "spent", Value: mongo.Doc{{Key: "$gt", Value: int32(0)}}}}},
			}},
		})
		assertMongoOK(t, exScan)
		qp2, _ := exScan.SubDoc("queryPlanner")
		wp2, _ := qp2.SubDoc("winningPlan")
		if wp2.String("stage", "") != "COLLSCAN" {
			t.Fatalf("expected COLLSCAN on unindexed field, got %+v", wp2)
		}

		// 6) TTL index background expiry
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "createIndexes", Value: "ephemeral"},
			{Key: "indexes", Value: []any{
				mongo.Doc{
					{Key: "key", Value: mongo.Doc{{Key: "ts", Value: int32(1)}}},
					{Key: "name", Value: "ts_ttl"},
					{Key: "expireAfterSeconds", Value: int32(1)},
				},
			}},
		}))
		now := time.Now().UTC()
		assertMongoOK(t, c.opMsg("smoke", mongo.Doc{
			{Key: "insert", Value: "ephemeral"},
			{Key: "documents", Value: []any{
				mongo.Doc{{Key: "_id", Value: "old"}, {Key: "ts", Value: now.Add(-10 * time.Second)}},
				mongo.Doc{{Key: "_id", Value: "live"}, {Key: "ts", Value: now.Add(60 * time.Second)}},
			}},
		}))
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if c.opMsg("smoke", mongo.Doc{{Key: "count", Value: "ephemeral"}}).Int64("n", 0) == 1 {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if cnt := c.opMsg("smoke", mongo.Doc{{Key: "count", Value: "ephemeral"}}).Int64("n", 0); cnt != 1 {
			t.Fatalf("expected TTL reaper to expire 'old' leaving 1 doc, got %d", cnt)
		}
	})
}
