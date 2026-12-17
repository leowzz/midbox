package mongo

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/leo/midbox/internal/core"
)

// helper to send an OP_COMPRESSED frame wrapping OP_MSG over TCP wireClient.
func (c *wireClient) opCompressedMsg(t testing.TB, db string, body Doc, compressorID uint8) Doc {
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
	// Inner OP_MSG payload (excluding 16-byte header): 4 flagBits + 1 kind(0) + BSON
	inner := make([]byte, 5, 5+len(bBytes))
	binary.LittleEndian.PutUint32(inner[0:4], 0)
	inner[4] = 0
	inner = append(inner, bBytes...)

	frame, err := EncodeOpCompressed(c.reqSeq, 0, OpMsg, compressorID, inner)
	if err != nil {
		t.Fatalf("EncodeOpCompressed: %v", err)
	}
	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("write opCompressed: %v", err)
	}

	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		t.Fatalf("read reply hdr: %v", err)
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != OpMsg {
		t.Fatalf("expected OP_MSG reply (2013), got %d", opCode)
	}
	payload := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		t.Fatalf("read reply payload: %v", err)
	}
	doc, err := UnmarshalBSON(payload[5:])
	if err != nil {
		t.Fatalf("unmarshal reply: %v", err)
	}
	return doc
}

func (c *wireClient) opCompressedQuery(t testing.TB, fullColl string, query Doc, compressorID uint8) Doc {
	t.Helper()
	c.reqSeq++
	qBytes, err := MarshalBSON(query)
	if err != nil {
		t.Fatalf("marshal opQuery: %v", err)
	}
	inner := make([]byte, 0, 4+len(fullColl)+1+8+len(qBytes))
	inner = binary.LittleEndian.AppendUint32(inner, 0) // flags
	inner = append(inner, fullColl...)
	inner = append(inner, 0)
	inner = binary.LittleEndian.AppendUint32(inner, 0)          // skip
	inner = binary.LittleEndian.AppendUint32(inner, 0xffffffff) // return -1
	inner = append(inner, qBytes...)

	frame, err := EncodeOpCompressed(c.reqSeq, 0, OpQuery, compressorID, inner)
	if err != nil {
		t.Fatalf("EncodeOpCompressed: %v", err)
	}
	if _, err := c.conn.Write(frame); err != nil {
		t.Fatalf("write opCompressed query: %v", err)
	}

	var hdr [16]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		t.Fatalf("read opReply hdr: %v", err)
	}
	msgLen := int(int32(binary.LittleEndian.Uint32(hdr[0:4])))
	opCode := int32(binary.LittleEndian.Uint32(hdr[12:16]))
	if opCode != OpReply {
		t.Fatalf("expected OP_REPLY (1), got %d", opCode)
	}
	body := make([]byte, msgLen-16)
	if _, err := io.ReadFull(c.r, body); err != nil {
		t.Fatalf("read opReply body: %v", err)
	}
	doc, err := UnmarshalBSON(body[20:])
	if err != nil {
		t.Fatalf("unmarshal opReply: %v", err)
	}
	return doc
}

// --- 1. Positional Array Updates ($, $[], $[id] + arrayFilters) & $pullAll ---

func TestPositionalArrayUpdatesAndPullAll(t *testing.T) {
	svc := startTestService(t, "")
	c := dialWire(t, svc.Addr())
	defer c.Close()

	assertOK(t, c.opMsg(t, "shop", Doc{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: []any{
			Doc{
				{Key: "_id", Value: "o1"},
				{Key: "scores", Value: []any{int32(70), int32(85), int32(95)}},
				{Key: "tags", Value: []any{"sale", "old", "featured", "old", "temp"}},
				{Key: "items", Value: []any{
					Doc{{Key: "sku", Value: "A1"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: int32(50)}},
					Doc{{Key: "sku", Value: "B2"}, {Key: "qty", Value: int32(3)}, {Key: "price", Value: int32(20)}},
					Doc{{Key: "sku", Value: "C3"}, {Key: "qty", Value: int32(4)}, {Key: "price", Value: int32(15)}},
				}},
			},
		}},
	}))

	// 1) Positional '$' on subdoc array: update first matching item's qty and add note simultaneously
	u1 := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}, {Key: "items.sku", Value: "B2"}}},
				{Key: "u", Value: Doc{
					{Key: "$set", Value: Doc{
						{Key: "items.$.qty", Value: int32(5)},
						{Key: "items.$.note", Value: "matched"},
					}},
				}},
			},
		}},
	})
	assertOK(t, u1)
	if u1.Int64("nModified", 0) != 1 {
		t.Fatalf("expected nModified=1, got %+v", u1)
	}

	// 2) Positional '$' on scalar array: first score >= 80 becomes 88
	u2 := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}, {Key: "scores", Value: Doc{{Key: "$gte", Value: int32(80)}}}}},
				{Key: "u", Value: Doc{{Key: "$set", Value: Doc{{Key: "scores.$", Value: int32(88)}}}}},
			},
		}},
	})
	assertOK(t, u2)

	// 3) All-positional '$[]': increment every score by 2
	u3 := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: Doc{{Key: "$inc", Value: Doc{{Key: "scores.$[]", Value: int32(2)}}}}},
			},
		}},
	})
	assertOK(t, u3)

	// 4) Filtered positional '$[el]' with arrayFilters: set price=10 where qty >= 2
	u4 := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: Doc{{Key: "$set", Value: Doc{{Key: "items.$[el].price", Value: int32(10)}}}}},
				{Key: "arrayFilters", Value: []any{
					Doc{{Key: "el.qty", Value: Doc{{Key: "$gte", Value: int32(2)}}}},
				}},
			},
		}},
	})
	assertOK(t, u4)

	// 5) $pullAll: remove all "old" and "temp" from tags
	u5 := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: Doc{{Key: "$pullAll", Value: Doc{{Key: "tags", Value: []any{"old", "temp"}}}}}},
			},
		}},
	})
	assertOK(t, u5)

	// 6) findAndModify with arrayFilters + return new
	fam := c.opMsg(t, "shop", Doc{
		{Key: "findAndModify", Value: "orders"},
		{Key: "query", Value: Doc{{Key: "_id", Value: "o1"}}},
		{Key: "update", Value: Doc{{Key: "$inc", Value: Doc{{Key: "items.$[big].price", Value: int32(1)}}}}},
		{Key: "arrayFilters", Value: []any{
			Doc{{Key: "big.qty", Value: Doc{{Key: "$gte", Value: int32(5)}}}},
		}},
		{Key: "new", Value: true},
	})
	assertOK(t, fam)
	got, ok := fam.SubDoc("value")
	if !ok {
		t.Fatalf("findAndModify missing value: %+v", fam)
	}

	// Verify scores: [70, 85, 95] -> [70, 88, 95] -> [72, 90, 97]
	scores, _ := got.Array("scores")
	if len(scores) != 3 || scores[0] != int32(72) || scores[1] != int32(90) || scores[2] != int32(97) {
		t.Fatalf("scores unexpected: %+v", scores)
	}
	// Verify tags: ["sale", "featured"]
	tags, _ := got.Array("tags")
	if len(tags) != 2 || tags[0] != "sale" || tags[1] != "featured" {
		t.Fatalf("tags unexpected: %+v", tags)
	}
	// Verify items:
	// A1: qty=1, price=50 (untouched)
	// B2: qty=5, note="matched", price=10 -> +1 = 11
	// C3: qty=4, price=10
	items, _ := got.Array("items")
	i0 := items[0].(Doc)
	i1 := items[1].(Doc)
	i2 := items[2].(Doc)
	if i0.Int64("price", 0) != 50 || i1.Int64("qty", 0) != 5 || i1.String("note", "") != "matched" || i1.Int64("price", 0) != 11 || i2.Int64("price", 0) != 10 {
		t.Fatalf("items unexpected: %+v", items)
	}

	// 7) Error check: '$' without matching query clause should produce a writeError
	badPos := c.opMsg(t, "shop", Doc{
		{Key: "update", Value: "orders"},
		{Key: "updates", Value: []any{
			Doc{
				{Key: "q", Value: Doc{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: Doc{{Key: "$set", Value: Doc{{Key: "items.$.qty", Value: int32(9)}}}}},
			},
		}},
	})
	if we, ok := badPos.Array("writeErrors"); !ok || len(we) != 1 {
		t.Fatalf("expected writeError for unmatched positional '$', got %+v", badPos)
	}
}

// --- 2. $expr and $mod Query Operators ---

func TestExprAndModQueryOperators(t *testing.T) {
	svc := startTestService(t, "")
	c := dialWire(t, svc.Addr())
	defer c.Close()

	assertOK(t, c.opMsg(t, "fin", Doc{
		{Key: "insert", Value: "budgets"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "b1"}, {Key: "dept", Value: "eng"}, {Key: "spent", Value: int32(120)}, {Key: "budget", Value: int32(100)}, {Key: "code", Value: int32(12)}},
			Doc{{Key: "_id", Value: "b2"}, {Key: "dept", Value: "ops"}, {Key: "spent", Value: int32(80)}, {Key: "budget", Value: int32(100)}, {Key: "code", Value: int32(15)}},
			Doc{{Key: "_id", Value: "b3"}, {Key: "dept", Value: "mkt"}, {Key: "spent", Value: int32(250)}, {Key: "budget", Value: int32(200)}, {Key: "code", Value: int32(17)}},
			Doc{{Key: "_id", Value: "b4"}, {Key: "dept", Value: "hr"}, {Key: "spent", Value: int32(50)}, {Key: "budget", Value: int32(50)}, {Key: "code", Value: int32(18)}},
		}},
	}))

	// $expr: spent > budget
	fExpr := c.opMsg(t, "fin", Doc{
		{Key: "find", Value: "budgets"},
		{Key: "filter", Value: Doc{
			{Key: "$expr", Value: Doc{{Key: "$gt", Value: []any{"$spent", "$budget"}}}},
		}},
		{Key: "sort", Value: Doc{{Key: "_id", Value: int32(1)}}},
	})
	assertOK(t, fExpr)
	cur, _ := fExpr.SubDoc("cursor")
	fb, _ := cur.Array("firstBatch")
	if len(fb) != 2 || fb[0].(Doc).String("_id", "") != "b1" || fb[1].(Doc).String("_id", "") != "b3" {
		t.Fatalf("$expr mismatch: %+v", fb)
	}

	// $mod: code % 3 == 0 -> b1 (12), b2 (15), b4 (18)
	fMod := c.opMsg(t, "fin", Doc{
		{Key: "find", Value: "budgets"},
		{Key: "filter", Value: Doc{
			{Key: "code", Value: Doc{{Key: "$mod", Value: []any{int32(3), int32(0)}}}},
		}},
		{Key: "sort", Value: Doc{{Key: "_id", Value: int32(1)}}},
	})
	assertOK(t, fMod)
	cur2, _ := fMod.SubDoc("cursor")
	fb2, _ := cur2.Array("firstBatch")
	if len(fb2) != 3 || fb2[0].(Doc).String("_id", "") != "b1" || fb2[1].(Doc).String("_id", "") != "b2" || fb2[2].(Doc).String("_id", "") != "b4" {
		t.Fatalf("$mod mismatch: %+v", fb2)
	}

	// $mod divisor 0 should fail cleanly
	badMod := c.opMsg(t, "fin", Doc{
		{Key: "find", Value: "budgets"},
		{Key: "filter", Value: Doc{
			{Key: "code", Value: Doc{{Key: "$mod", Value: []any{int32(0), int32(0)}}}},
		}},
	})
	if badMod.Int64("ok", 1) != 0 {
		t.Fatalf("expected error for $mod divisor 0, got %+v", badMod)
	}
}

// --- 3. Aggregation Stages: $facet, $bucket, $out, $merge, $unionWith, $replaceRoot/$replaceWith, $sample, $lookup pipeline ---

func TestAggregationStagesAndWALPersistence(t *testing.T) {
	dir := t.TempDir()
	svc := startTestService(t, dir)
	c := dialWire(t, svc.Addr())
	defer c.Close()

	assertOK(t, c.opMsg(t, "agg", Doc{
		{Key: "insert", Value: "orders"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "o1"}, {Key: "item", Value: "book"}, {Key: "qty", Value: int32(2)}, {Key: "price", Value: int32(15)}, {Key: "meta", Value: Doc{{Key: "region", Value: "us"}, {Key: "tier", Value: "a"}}}},
			Doc{{Key: "_id", Value: "o2"}, {Key: "item", Value: "pen"}, {Key: "qty", Value: int32(10)}, {Key: "price", Value: int32(5)}, {Key: "meta", Value: Doc{{Key: "region", Value: "eu"}, {Key: "tier", Value: "b"}}}},
			Doc{{Key: "_id", Value: "o3"}, {Key: "item", Value: "laptop"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: int32(120)}, {Key: "meta", Value: Doc{{Key: "region", Value: "us"}, {Key: "tier", Value: "a"}}}},
			Doc{{Key: "_id", Value: "o4"}, {Key: "item", Value: "desk"}, {Key: "qty", Value: int32(1)}, {Key: "price", Value: int32(250)}, {Key: "meta", Value: Doc{{Key: "region", Value: "ap"}, {Key: "tier", Value: "c"}}}},
		}},
	}))
	assertOK(t, c.opMsg(t, "agg", Doc{
		{Key: "insert", Value: "inventory"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "inv1"}, {Key: "sku", Value: "book"}, {Key: "warehouse", Value: "A"}, {Key: "instock", Value: int32(5)}},
			Doc{{Key: "_id", Value: "inv2"}, {Key: "sku", Value: "book"}, {Key: "warehouse", Value: "B"}, {Key: "instock", Value: int32(1)}},
			Doc{{Key: "_id", Value: "inv3"}, {Key: "sku", Value: "pen"}, {Key: "warehouse", Value: "A"}, {Key: "instock", Value: int32(20)}},
		}},
	}))
	assertOK(t, c.opMsg(t, "agg", Doc{
		{Key: "insert", Value: "archive_orders"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "o5"}, {Key: "item", Value: "chair"}, {Key: "qty", Value: int32(2)}, {Key: "price", Value: int32(80)}},
		}},
	}))

	// 1) $facet + $bucket
	resFacet := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$facet", Value: Doc{
				{Key: "priceBuckets", Value: []any{
					Doc{{Key: "$bucket", Value: Doc{
						{Key: "groupBy", Value: "$price"},
						{Key: "boundaries", Value: []any{int32(0), int32(50), int32(200)}},
						{Key: "default", Value: "Other"},
						{Key: "output", Value: Doc{
							{Key: "count", Value: Doc{{Key: "$sum", Value: int32(1)}}},
							{Key: "items", Value: Doc{{Key: "$push", Value: "$item"}}},
						}},
					}}},
				}},
				{Key: "topTwo", Value: []any{
					Doc{{Key: "$sort", Value: Doc{{Key: "price", Value: int32(-1)}}}},
					Doc{{Key: "$limit", Value: int32(2)}},
					Doc{{Key: "$project", Value: Doc{{Key: "_id", Value: int32(0)}, {Key: "item", Value: int32(1)}}}},
				}},
			}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resFacet)
	fCur, _ := resFacet.SubDoc("cursor")
	fBatch, _ := fCur.Array("firstBatch")
	if len(fBatch) != 1 {
		t.Fatalf("$facet expected 1 output doc, got %d", len(fBatch))
	}
	fDoc := fBatch[0].(Doc)
	buckets, _ := fDoc.Array("priceBuckets")
	if len(buckets) != 3 {
		t.Fatalf("$bucket expected 3 buckets (0, 50, Other), got %+v", buckets)
	}
	if buckets[0].(Doc).Int64("_id", -1) != 0 || buckets[0].(Doc).Int64("count", 0) != 2 {
		t.Fatalf("bucket[0] unexpected: %+v", buckets[0])
	}
	if buckets[1].(Doc).Int64("_id", -1) != 50 || buckets[1].(Doc).Int64("count", 0) != 1 {
		t.Fatalf("bucket[1] unexpected: %+v", buckets[1])
	}
	if buckets[2].(Doc).String("_id", "") != "Other" || buckets[2].(Doc).Int64("count", 0) != 1 {
		t.Fatalf("bucket[2] unexpected: %+v", buckets[2])
	}
	topTwo, _ := fDoc.Array("topTwo")
	if len(topTwo) != 2 || topTwo[0].(Doc).String("item", "") != "desk" || topTwo[1].(Doc).String("item", "") != "laptop" {
		t.Fatalf("topTwo unexpected: %+v", topTwo)
	}

	// 2) Enhanced $lookup with let + pipeline using $$var inside $match ($expr)
	resLookup := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "_id", Value: Doc{{Key: "$in", Value: []any{"o1", "o2"}}}}}}},
			Doc{{Key: "$sort", Value: Doc{{Key: "_id", Value: int32(1)}}}},
			Doc{{Key: "$lookup", Value: Doc{
				{Key: "from", Value: "inventory"},
				{Key: "let", Value: Doc{
					{Key: "order_item", Value: "$item"},
					{Key: "order_qty", Value: "$qty"},
				}},
				{Key: "pipeline", Value: []any{
					Doc{{Key: "$match", Value: Doc{
						{Key: "$expr", Value: Doc{
							{Key: "$and", Value: []any{
								Doc{{Key: "$eq", Value: []any{"$sku", "$$order_item"}}},
								Doc{{Key: "$gte", Value: []any{"$instock", "$$order_qty"}}},
							}},
						}},
					}}},
					Doc{{Key: "$project", Value: Doc{{Key: "_id", Value: int32(0)}, {Key: "warehouse", Value: int32(1)}, {Key: "instock", Value: int32(1)}}}},
				}},
				{Key: "as", Value: "stockdata"},
			}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resLookup)
	lCur, _ := resLookup.SubDoc("cursor")
	lRows, _ := lCur.Array("firstBatch")
	if len(lRows) != 2 {
		t.Fatalf("$lookup pipeline expected 2 rows, got %+v", lRows)
	}
	// o1 (book, qty=2) should match only inv1 (instock=5), NOT inv2 (instock=1)
	o1Stock, _ := lRows[0].(Doc).Array("stockdata")
	if len(o1Stock) != 1 || o1Stock[0].(Doc).String("warehouse", "") != "A" {
		t.Fatalf("o1 stockdata unexpected: %+v", o1Stock)
	}

	// 3) $unionWith with sub-pipeline
	resUnion := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$project", Value: Doc{{Key: "item", Value: int32(1)}}}},
			Doc{{Key: "$unionWith", Value: Doc{
				{Key: "coll", Value: "archive_orders"},
				{Key: "pipeline", Value: []any{
					Doc{{Key: "$project", Value: Doc{{Key: "item", Value: int32(1)}}}},
				}},
			}}},
			Doc{{Key: "$sort", Value: Doc{{Key: "_id", Value: int32(1)}}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resUnion)
	uCur, _ := resUnion.SubDoc("cursor")
	uRows, _ := uCur.Array("firstBatch")
	if len(uRows) != 5 || uRows[4].(Doc).String("item", "") != "chair" {
		t.Fatalf("$unionWith unexpected: %+v", uRows)
	}

	// 4) $replaceRoot & $replaceWith
	resRR := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "_id", Value: "o1"}}}},
			Doc{{Key: "$replaceRoot", Value: Doc{{Key: "newRoot", Value: Doc{
				{Key: "$mergeObjects", Value: []any{
					Doc{{Key: "item", Value: "$item"}},
					"$meta",
				}},
			}}}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resRR)
	rrCur, _ := resRR.SubDoc("cursor")
	rrRows, _ := rrCur.Array("firstBatch")
	if len(rrRows) != 1 || rrRows[0].(Doc).String("region", "") != "us" || rrRows[0].(Doc).String("item", "") != "book" {
		t.Fatalf("$replaceRoot unexpected: %+v", rrRows)
	}

	resRW := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "_id", Value: "o2"}}}},
			Doc{{Key: "$replaceWith", Value: "$meta"}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resRW)
	rwCur, _ := resRW.SubDoc("cursor")
	rwRows, _ := rwCur.Array("firstBatch")
	if len(rwRows) != 1 || rwRows[0].(Doc).String("region", "") != "eu" || rwRows[0].(Doc).Has("item") {
		t.Fatalf("$replaceWith unexpected: %+v", rwRows)
	}

	// 5) $sample without replacement
	resSample := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$sample", Value: Doc{{Key: "size", Value: int32(2)}}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	assertOK(t, resSample)
	sCur, _ := resSample.SubDoc("cursor")
	sRows, _ := sCur.Array("firstBatch")
	if len(sRows) != 2 || sRows[0].(Doc).String("_id", "") == sRows[1].(Doc).String("_id", "") {
		t.Fatalf("$sample expected 2 distinct docs, got %+v", sRows)
	}

	// 6) $out to target collection (persisted to WAL)
	assertOK(t, c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "price", Value: Doc{{Key: "$gte", Value: int32(100)}}}}}},
			Doc{{Key: "$project", Value: Doc{{Key: "item", Value: int32(1)}, {Key: "price", Value: int32(1)}}}},
			Doc{{Key: "$out", Value: "expensive_orders"}},
		}},
		{Key: "cursor", Value: Doc{}},
	}))

	// 7) $merge into expensive_orders: merge existing o3, insert o1
	assertOK(t, c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "_id", Value: Doc{{Key: "$in", Value: []any{"o1", "o3"}}}}}}},
			Doc{{Key: "$project", Value: Doc{{Key: "item", Value: int32(1)}, {Key: "tagged", Value: Doc{{Key: "$literal", Value: true}}}}}},
			Doc{{Key: "$merge", Value: Doc{
				{Key: "into", Value: "expensive_orders"},
				{Key: "on", Value: "_id"},
				{Key: "whenMatched", Value: "merge"},
				{Key: "whenNotMatched", Value: "insert"},
			}}},
		}},
		{Key: "cursor", Value: Doc{}},
	}))

	// $merge whenMatched: "fail" must fail on collision
	failMerge := c.opMsg(t, "agg", Doc{
		{Key: "aggregate", Value: "orders"},
		{Key: "pipeline", Value: []any{
			Doc{{Key: "$match", Value: Doc{{Key: "_id", Value: "o3"}}}},
			Doc{{Key: "$merge", Value: Doc{
				{Key: "into", Value: "expensive_orders"},
				{Key: "whenMatched", Value: "fail"},
			}}},
		}},
		{Key: "cursor", Value: Doc{}},
	})
	if failMerge.Int64("ok", 1) != 0 {
		t.Fatalf("expected $merge whenMatched:fail error, got %+v", failMerge)
	}

	c.Close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Restart from WAL and verify $out + $merge results survived!
	svc2 := startTestService(t, dir)
	c2 := dialWire(t, svc2.Addr())
	defer c2.Close()

	expRes := c2.opMsg(t, "agg", Doc{
		{Key: "find", Value: "expensive_orders"},
		{Key: "sort", Value: Doc{{Key: "_id", Value: int32(1)}}},
	})
	assertOK(t, expRes)
	eCur, _ := expRes.SubDoc("cursor")
	eRows, _ := eCur.Array("firstBatch")
	// Expected: o1 (inserted via merge), o3 (merged: has price=120 AND tagged=true), o4 (from $out)
	if len(eRows) != 3 {
		t.Fatalf("expected 3 docs in expensive_orders after restart, got %+v", eRows)
	}
	o3Doc := eRows[1].(Doc)
	if o3Doc.String("_id", "") != "o3" || o3Doc.Int64("price", 0) != 120 || !o3Doc.Bool("tagged", false) {
		t.Fatalf("merged o3 unexpected after WAL restart: %+v", o3Doc)
	}
}

// --- 4. TTL Indexes, renameCollection, and explain ---

func TestTTLIndexReaperAndPersistence(t *testing.T) {
	dir := t.TempDir()
	svc := New().(*Service)
	if err := svc.Start(context.Background(), core.StartOptions{
		Project: "ttltest",
		Host:    "127.0.0.1",
		Port:    0,
		DataDir: dir,
		Options: map[string]any{
			"default_db":      "test",
			"fsync":           "always",
			"ttl_interval_ms": 50,
		},
	}); err != nil {
		t.Fatalf("start service: %v", err)
	}
	c := dialWire(t, svc.Addr())

	// Create TTL index (expireAfterSeconds: 2)
	ci := c.opMsg(t, "test", Doc{
		{Key: "createIndexes", Value: "sessions"},
		{Key: "indexes", Value: []any{
			Doc{
				{Key: "key", Value: Doc{{Key: "createdAt", Value: int32(1)}}},
				{Key: "name", Value: "ttl_createdAt"},
				{Key: "expireAfterSeconds", Value: int32(2)},
			},
		}},
	})
	assertOK(t, ci)

	// Verify listIndexes reports expireAfterSeconds
	li := c.opMsg(t, "test", Doc{{Key: "listIndexes", Value: "sessions"}})
	assertOK(t, li)
	liCur, _ := li.SubDoc("cursor")
	liBatch, _ := liCur.Array("firstBatch")
	foundTTL := false
	for _, raw := range liBatch {
		id := raw.(Doc)
		if id.String("name", "") == "ttl_createdAt" && id.Int64("expireAfterSeconds", -1) == 2 {
			foundTTL = true
		}
	}
	if !foundTTL {
		t.Fatalf("listIndexes missing expireAfterSeconds: %+v", liBatch)
	}

	now := time.Now().UTC()
	assertOK(t, c.opMsg(t, "test", Doc{
		{Key: "insert", Value: "sessions"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "expired1"}, {Key: "createdAt", Value: now.Add(-10 * time.Second)}},
			Doc{{Key: "_id", Value: "fresh1"}, {Key: "createdAt", Value: now.Add(60 * time.Second)}},
			Doc{{Key: "_id", Value: "nodate"}, {Key: "note", Value: "no date field"}},
		}},
	}))

	// Wait for background reaper to reap expired1
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cnt := c.opMsg(t, "test", Doc{{Key: "count", Value: "sessions"}})
		if cnt.Int64("n", 0) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	cnt := c.opMsg(t, "test", Doc{{Key: "count", Value: "sessions"}})
	if cnt.Int64("n", 0) != 2 {
		t.Fatalf("expected TTL reaper to delete expired1 leaving 2 docs, got %d", cnt.Int64("n", 0))
	}

	// Compact snapshot + restart to verify both TTL delete and TTL index metadata survive!
	if err := svc.store.Compact(); err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	svc2 := startTestService(t, dir)
	c2 := dialWire(t, svc2.Addr())
	defer c2.Close()

	cnt2 := c2.opMsg(t, "test", Doc{{Key: "count", Value: "sessions"}})
	if cnt2.Int64("n", 0) != 2 {
		t.Fatalf("expected 2 docs after restart, got %d", cnt2.Int64("n", 0))
	}
	li2 := c2.opMsg(t, "test", Doc{{Key: "listIndexes", Value: "sessions"}})
	li2Cur, _ := li2.SubDoc("cursor")
	li2Batch, _ := li2Cur.Array("firstBatch")
	foundTTL = false
	for _, raw := range li2Batch {
		id := raw.(Doc)
		if id.String("name", "") == "ttl_createdAt" && id.Int64("expireAfterSeconds", -1) == 2 {
			foundTTL = true
		}
	}
	if !foundTTL {
		t.Fatalf("TTL expireAfterSeconds lost after snapshot+restart: %+v", li2Batch)
	}
}

func TestRenameCollectionAndWALPersistence(t *testing.T) {
	dir := t.TempDir()
	svc := startTestService(t, dir)
	c := dialWire(t, svc.Addr())

	assertOK(t, c.opMsg(t, "app", Doc{
		{Key: "createIndexes", Value: "old_users"},
		{Key: "indexes", Value: []any{
			Doc{{Key: "key", Value: Doc{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
		}},
	}))
	assertOK(t, c.opMsg(t, "app", Doc{
		{Key: "insert", Value: "old_users"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "u1"}, {Key: "email", Value: "a@b.com"}},
		}},
	}))
	assertOK(t, c.opMsg(t, "app", Doc{
		{Key: "insert", Value: "existing_target"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "x1"}},
		}},
	}))

	// Rename onto existing target without dropTarget -> NamespaceExists (48)
	failRename := c.opMsg(t, "admin", Doc{
		{Key: "renameCollection", Value: "app.old_users"},
		{Key: "to", Value: "app.existing_target"},
		{Key: "dropTarget", Value: false},
	})
	if failRename.Int64("code", 0) != 48 {
		t.Fatalf("expected code 48 NamespaceExists, got %+v", failRename)
	}

	// Rename with dropTarget: true
	assertOK(t, c.opMsg(t, "admin", Doc{
		{Key: "renameCollection", Value: "app.old_users"},
		{Key: "to", Value: "app.existing_target"},
		{Key: "dropTarget", Value: true},
	}))

	// Restart from WAL and verify rename + unique index survived
	c.Close()
	if err := svc.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	svc2 := startTestService(t, dir)
	c2 := dialWire(t, svc2.Addr())
	defer c2.Close()

	oldCnt := c2.opMsg(t, "app", Doc{{Key: "count", Value: "old_users"}})
	if oldCnt.Int64("n", 0) != 0 {
		t.Fatalf("old_users should be empty after rename, got %d", oldCnt.Int64("n", 0))
	}
	newFind := c2.opMsg(t, "app", Doc{{Key: "find", Value: "existing_target"}})
	cur, _ := newFind.SubDoc("cursor")
	fb, _ := cur.Array("firstBatch")
	if len(fb) != 1 || fb[0].(Doc).String("_id", "") != "u1" {
		t.Fatalf("renamed collection docs mismatch after WAL restart: %+v", fb)
	}
	// Unique index must still enforce E11000
	dup := c2.opMsg(t, "app", Doc{
		{Key: "insert", Value: "existing_target"},
		{Key: "documents", Value: []any{Doc{{Key: "_id", Value: "u2"}, {Key: "email", Value: "a@b.com"}}}},
	})
	if we, ok := dup.Array("writeErrors"); !ok || len(we) != 1 || we[0].(Doc).Int64("code", 0) != 11000 {
		t.Fatalf("expected unique index preserved after rename+restart, got %+v", dup)
	}
}

func TestExplainCommand(t *testing.T) {
	svc := startTestService(t, "")
	c := dialWire(t, svc.Addr())
	defer c.Close()

	assertOK(t, c.opMsg(t, "exp", Doc{
		{Key: "createIndexes", Value: "users"},
		{Key: "indexes", Value: []any{
			Doc{{Key: "key", Value: Doc{{Key: "email", Value: int32(1)}}}, {Key: "name", Value: "email_1"}, {Key: "unique", Value: true}},
		}},
	}))
	assertOK(t, c.opMsg(t, "exp", Doc{
		{Key: "insert", Value: "users"},
		{Key: "documents", Value: []any{
			Doc{{Key: "_id", Value: "u1"}, {Key: "email", Value: "a@x.com"}, {Key: "age", Value: int32(25)}},
			Doc{{Key: "_id", Value: "u2"}, {Key: "email", Value: "b@x.com"}, {Key: "age", Value: int32(35)}},
			Doc{{Key: "_id", Value: "u3"}, {Key: "email", Value: "c@x.com"}, {Key: "age", Value: int32(45)}},
		}},
	}))

	// 1) Indexed find -> IXSCAN
	exIdx := c.opMsg(t, "exp", Doc{
		{Key: "explain", Value: Doc{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: Doc{{Key: "email", Value: "b@x.com"}}},
		}},
	})
	assertOK(t, exIdx)
	qp, _ := exIdx.SubDoc("queryPlanner")
	wp, _ := qp.SubDoc("winningPlan")
	es, _ := exIdx.SubDoc("executionStats")
	if wp.String("stage", "") != "IXSCAN" || wp.String("indexName", "") != "email_1" {
		t.Fatalf("expected IXSCAN email_1, got %+v", wp)
	}
	if es.Int64("nReturned", -1) != 1 || es.Int64("totalKeysExamined", -1) != 1 || es.Int64("totalDocsExamined", -1) != 1 {
		t.Fatalf("unexpected executionStats for IXSCAN: %+v", es)
	}

	// 2) Unindexed find -> COLLSCAN
	exColl := c.opMsg(t, "exp", Doc{
		{Key: "explain", Value: Doc{
			{Key: "find", Value: "users"},
			{Key: "filter", Value: Doc{{Key: "age", Value: Doc{{Key: "$gte", Value: int32(30)}}}}},
		}},
	})
	assertOK(t, exColl)
	qp2, _ := exColl.SubDoc("queryPlanner")
	wp2, _ := qp2.SubDoc("winningPlan")
	es2, _ := exColl.SubDoc("executionStats")
	if wp2.String("stage", "") != "COLLSCAN" {
		t.Fatalf("expected COLLSCAN, got %+v", wp2)
	}
	if es2.Int64("nReturned", -1) != 2 || es2.Int64("totalKeysExamined", -1) != 0 || es2.Int64("totalDocsExamined", -1) != 3 {
		t.Fatalf("unexpected executionStats for COLLSCAN: %+v", es2)
	}

	// 3) explain count, distinct, aggregate (including leading $match IXSCAN & non-writing $out)
	exCnt := c.opMsg(t, "exp", Doc{
		{Key: "explain", Value: Doc{
			{Key: "count", Value: "users"},
			{Key: "query", Value: Doc{{Key: "_id", Value: "u1"}}},
		}},
	})
	assertOK(t, exCnt)
	qp3, _ := exCnt.SubDoc("queryPlanner")
	wp3, _ := qp3.SubDoc("winningPlan")
	if wp3.String("stage", "") != "IXSCAN" || wp3.String("indexName", "") != "_id_" {
		t.Fatalf("expected count _id_ IXSCAN, got %+v", wp3)
	}

	exDist := c.opMsg(t, "exp", Doc{
		{Key: "explain", Value: Doc{
			{Key: "distinct", Value: "users"},
			{Key: "key", Value: "age"},
		}},
	})
	assertOK(t, exDist)
	esDist, _ := exDist.SubDoc("executionStats")
	if esDist.Int64("nReturned", -1) != 3 {
		t.Fatalf("expected distinct nReturned=3, got %+v", esDist)
	}

	exAgg := c.opMsg(t, "exp", Doc{
		{Key: "explain", Value: Doc{
			{Key: "aggregate", Value: "users"},
			{Key: "pipeline", Value: []any{
				Doc{{Key: "$match", Value: Doc{{Key: "email", Value: "a@x.com"}}}},
				Doc{{Key: "$out", Value: "should_not_exist"}},
			}},
		}},
	})
	assertOK(t, exAgg)
	qpAgg, _ := exAgg.SubDoc("queryPlanner")
	wpAgg, _ := qpAgg.SubDoc("winningPlan")
	if wpAgg.String("stage", "") != "IXSCAN" {
		t.Fatalf("expected aggregate leading $match IXSCAN, got %+v", wpAgg)
	}
	// Verify explain did not execute $out write
	if cnt := c.opMsg(t, "exp", Doc{{Key: "count", Value: "should_not_exist"}}).Int64("n", 0); cnt != 0 {
		t.Fatalf("explain must not execute $out write, got count=%d", cnt)
	}
}

// --- 5. OP_COMPRESSED Wire Protocol Support ---

func TestOpCompressedWireProtocolAndNegotiation(t *testing.T) {
	svc := startTestService(t, "")
	c := dialWire(t, svc.Addr())
	defer c.Close()

	// 1) hello without compression -> does NOT include compression field
	h0 := c.opMsg(t, "admin", Doc{{Key: "hello", Value: int32(1)}})
	assertOK(t, h0)
	if h0.Has("compression") {
		t.Fatalf("hello without requested compression should not advertise compression: %+v", h0)
	}

	// 2) hello & isMaster WITH compression -> advertises intersection in requested order
	h1 := c.opMsg(t, "admin", Doc{
		{Key: "hello", Value: int32(1)},
		{Key: "compression", Value: []any{"zstd", "unknown_alg", "snappy", "zlib"}},
	})
	assertOK(t, h1)
	compArr, ok := h1.Array("compression")
	if !ok || len(compArr) != 3 || compArr[0] != "zstd" || compArr[1] != "snappy" || compArr[2] != "zlib" {
		t.Fatalf("unexpected hello compression negotiation: %+v", compArr)
	}

	im := c.opQuery(t, "admin.$cmd", Doc{
		{Key: "isMaster", Value: int32(1)},
		{Key: "compression", Value: []any{"snappy", "zlib"}},
	})
	assertOK(t, im)
	imComp, ok := im.Array("compression")
	if !ok || len(imComp) != 2 || imComp[0] != "snappy" || imComp[1] != "zlib" {
		t.Fatalf("unexpected isMaster compression negotiation: %+v", imComp)
	}

	// 3) OP_COMPRESSED over TCP with noop (0), snappy (1), zlib (2), zstd (3) for OP_MSG and OP_QUERY
	compressors := []struct {
		name string
		id   uint8
	}{
		{"noop", CompressorNoop},
		{"snappy", CompressorSnappy},
		{"zlib", CompressorZlib},
		{"zstd", CompressorZstd},
	}
	for _, tc := range compressors {
		t.Run(tc.name, func(t *testing.T) {
			ins := c.opCompressedMsg(t, "compdb", Doc{
				{Key: "insert", Value: "items"},
				{Key: "documents", Value: []any{
					Doc{{Key: "_id", Value: tc.name}, {Key: "alg", Value: tc.name}, {Key: "pad", Value: strings.Repeat("midbox-", 50)}},
				}},
			}, tc.id)
			assertOK(t, ins)
			if ins.Int64("n", 0) != 1 {
				t.Fatalf("%s insert failed: %+v", tc.name, ins)
			}

			find := c.opCompressedMsg(t, "compdb", Doc{
				{Key: "find", Value: "items"},
				{Key: "filter", Value: Doc{{Key: "_id", Value: tc.name}}},
			}, tc.id)
			assertOK(t, find)
			cur, _ := find.SubDoc("cursor")
			fb, _ := cur.Array("firstBatch")
			if len(fb) != 1 || fb[0].(Doc).String("alg", "") != tc.name {
				t.Fatalf("%s find mismatch: %+v", tc.name, fb)
			}

			// OP_COMPRESSED wrapping legacy OP_QUERY
			ping := c.opCompressedQuery(t, "admin.$cmd", Doc{{Key: "ping", Value: int32(1)}}, tc.id)
			assertOK(t, ping)
		})
	}

	// 4) Enforce maxMessageBytes limit on uncompressedSize (decompression bomb protection)
	bigPayload := bytes.Repeat([]byte("A"), 4096)
	bombFrame, err := EncodeOpCompressed(99, 0, OpMsg, CompressorZlib, bigPayload)
	if err != nil {
		t.Fatalf("EncodeOpCompressed: %v", err)
	}
	// Wire frame itself is tiny (~50 bytes), but uncompressedSize is 4096 > maxMessageBytes (1024)
	if _, err := ReadWireRequest(bytes.NewReader(bombFrame), 1024); err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("expected maxMessageBytes error on oversized uncompressedSize, got: %v", err)
	}

	// 5) Nested OP_COMPRESSED rejected
	nestedFrame, err := EncodeOpCompressed(100, 0, OpCompressed, CompressorNoop, []byte("dummy"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadWireRequest(bytes.NewReader(nestedFrame), 1024*1024); err == nil || !strings.Contains(err.Error(), "nested OP_COMPRESSED") {
		t.Fatalf("expected nested OP_COMPRESSED rejection, got: %v", err)
	}
}

func TestUpgradeEdgeCases(t *testing.T) {
	store := newStore(nil)
	defer store.Close()

	// Nested arrayFilters: groups.$[g].items.$[i].qty
	_, err := store.InsertOne("edge", "carts", Doc{
		{Key: "_id", Value: "c1"},
		{Key: "groups", Value: []any{
			Doc{
				{Key: "active", Value: true},
				{Key: "items", Value: []any{
					Doc{{Key: "name", Value: "a"}, {Key: "qty", Value: int32(1)}, {Key: "tmp", Value: "x"}},
					Doc{{Key: "name", Value: "b"}, {Key: "qty", Value: int32(5)}, {Key: "tmp", Value: "y"}},
				}},
			},
			Doc{
				{Key: "active", Value: false},
				{Key: "items", Value: []any{
					Doc{{Key: "name", Value: "c"}, {Key: "qty", Value: int32(10)}},
				}},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := store.UpdateOneSpec("edge", "carts", UpdateSpec{
		Filter: Doc{{Key: "_id", Value: "c1"}},
		Update: Doc{
			{Key: "$inc", Value: Doc{{Key: "groups.$[g].items.$[i].qty", Value: int32(2)}}},
			{Key: "$unset", Value: Doc{{Key: "groups.$[g].items.$[i].tmp", Value: ""}}},
		},
		ArrayFilters: []Doc{
			{{Key: "g.active", Value: true}},
			{{Key: "i.qty", Value: Doc{{Key: "$gte", Value: int32(5)}}}},
		},
	}, 0)
	if err != nil || res.Modified != 1 {
		t.Fatalf("nested arrayFilters update failed: res=%+v err=%v", res, err)
	}
	found, _, _ := store.Find("edge", "carts", FindOptions{Filter: Doc{{Key: "_id", Value: "c1"}}})
	g0 := found[0][1].Value.([]any)[0].(Doc)
	g0Items, _ := g0.Array("items")
	itemB := g0Items[1].(Doc)
	if itemB.Int64("qty", 0) != 7 || itemB.Has("tmp") {
		t.Fatalf("nested arrayFilters result unexpected: %+v", itemB)
	}
	g1 := found[0][1].Value.([]any)[1].(Doc)
	g1Items, _ := g1.Array("items")
	if g1Items[0].(Doc).Int64("qty", 0) != 10 {
		t.Fatalf("inactive group should be untouched: %+v", g1Items)
	}

	// $bucket without default errors on out-of-range value
	_, err = RunPipeline([]Doc{{{Key: "v", Value: int32(999)}}}, []any{
		Doc{{Key: "$bucket", Value: Doc{
			{Key: "groupBy", Value: "$v"},
			{Key: "boundaries", Value: []any{int32(0), int32(10)}},
		}}},
	}, nil)
	if err == nil {
		t.Fatal("expected $bucket error when value outside boundaries and no default")
	}

	// $merge whenMatched: replace & keepExisting, whenNotMatched: discard & fail
	_, _ = store.InsertOne("edge", "src", Doc{{Key: "_id", Value: "m1"}, {Key: "code", Value: "K1"}, {Key: "v", Value: int32(2)}})
	_, _ = store.InsertOne("edge", "src", Doc{{Key: "_id", Value: "m2"}, {Key: "code", Value: "K2"}, {Key: "v", Value: int32(3)}})
	_, _ = store.InsertOne("edge", "dst", Doc{{Key: "_id", Value: "d1"}, {Key: "code", Value: "K1"}, {Key: "v", Value: int32(1)}, {Key: "keep", Value: true}})

	// keepExisting + discard -> dst untouched
	_, err = store.Aggregate("edge", "src", []any{
		Doc{{Key: "$project", Value: Doc{{Key: "_id", Value: int32(0)}, {Key: "code", Value: int32(1)}, {Key: "v", Value: int32(1)}}}},
		Doc{{Key: "$merge", Value: Doc{
			{Key: "into", Value: "dst"},
			{Key: "on", Value: "code"},
			{Key: "whenMatched", Value: "keepExisting"},
			{Key: "whenNotMatched", Value: "discard"},
		}}},
	})
	if err != nil {
		t.Fatalf("$merge keepExisting/discard failed: %v", err)
	}
	dstDocs, _, _ := store.Find("edge", "dst", FindOptions{})
	if len(dstDocs) != 1 || dstDocs[0].Int64("v", 0) != 1 || !dstDocs[0].Bool("keep", false) {
		t.Fatalf("dst should be unchanged: %+v", dstDocs)
	}

	// replace + discard -> d1 replaced (keep field removed, _id preserved)
	_, err = store.Aggregate("edge", "src", []any{
		Doc{{Key: "$project", Value: Doc{{Key: "_id", Value: int32(0)}, {Key: "code", Value: int32(1)}, {Key: "v", Value: int32(1)}}}},
		Doc{{Key: "$merge", Value: Doc{
			{Key: "into", Value: "dst"},
			{Key: "on", Value: "code"},
			{Key: "whenMatched", Value: "replace"},
			{Key: "whenNotMatched", Value: "discard"},
		}}},
	})
	if err != nil {
		t.Fatalf("$merge replace/discard failed: %v", err)
	}
	dstDocs, _, _ = store.Find("edge", "dst", FindOptions{})
	if len(dstDocs) != 1 || dstDocs[0].String("_id", "") != "d1" || dstDocs[0].Int64("v", 0) != 2 || dstDocs[0].Has("keep") {
		t.Fatalf("dst after replace unexpected: %+v", dstDocs)
	}

	// whenNotMatched: fail
	_, err = store.Aggregate("edge", "src", []any{
		Doc{{Key: "$match", Value: Doc{{Key: "code", Value: "K2"}}}},
		Doc{{Key: "$merge", Value: Doc{
			{Key: "into", Value: "dst"},
			{Key: "on", Value: "code"},
			{Key: "whenNotMatched", Value: "fail"},
		}}},
	})
	if err == nil {
		t.Fatal("expected $merge whenNotMatched:fail error")
	}

	// TTL validation errors: negative TTL & compound TTL
	neg := int64(-1)
	if _, _, _, err := store.CreateIndex("edge", "ttlbad", IndexDef{Key: Doc{{Key: "ts", Value: int32(1)}}, ExpireAfterSeconds: &neg}); err == nil {
		t.Fatal("expected error for negative expireAfterSeconds")
	}
	pos := int64(10)
	if _, _, _, err := store.CreateIndex("edge", "ttlbad", IndexDef{Key: Doc{{Key: "ts", Value: int32(1)}, {Key: "a", Value: int32(1)}}, ExpireAfterSeconds: &pos}); err == nil {
		t.Fatal("expected error for compound TTL index")
	}
}
