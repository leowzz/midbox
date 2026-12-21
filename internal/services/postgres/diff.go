package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/leo/midbox/internal/core"
)

const (
	digestRowLimit        = 5000
	defaultCanaryScanLim  = 50
	maxCanarySnippetRunes = 160
)

// CaptureStateDigest implements core.StateDigestProvider for PostgreSQL.
// Computes row count and deterministic content hash for every user table in the default database.
func (s *Service) CaptureStateDigest(ctx context.Context) (map[string]any, error) {
	if !s.running.Load() {
		return nil, fmt.Errorf("postgres service is not running")
	}
	if err := s.waitForUnquiesced(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	dbName := s.database
	s.mu.RUnlock()

	tblSQL := `SELECT schemaname, tablename FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY schemaname, tablename`
	res, err := s.runWireQuery(ctx, dbName, tblSQL, 1000)
	if err != nil {
		return nil, err
	}

	tables := make(map[string]any, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		schema := asString(row[0])
		tbl := asString(row[1])
		fullIdent := quoteIdent(schema) + "." + quoteIdent(tbl)
		key := schema + "." + tbl

		cntRes, cntErr := s.runWireQuery(ctx, dbName, "SELECT count(*) FROM "+fullIdent, 1)
		if cntErr != nil || len(cntRes.Rows) == 0 || len(cntRes.Rows[0]) == 0 {
			tables[key] = map[string]any{"rows": int64(0), "hash": ""}
			continue
		}
		rowCount := asInt64(cntRes.Rows[0][0])
		hash := ""
		if rowCount == 0 {
			hash = "empty"
		} else if rowCount <= digestRowLimit {
			hashSQL := fmt.Sprintf("SELECT md5(COALESCE(string_agg(t::text, E'\\n' ORDER BY t::text), '')) FROM %s t", fullIdent)
			if hRes, hErr := s.runWireQuery(ctx, dbName, hashSQL, 1); hErr == nil && len(hRes.Rows) > 0 && len(hRes.Rows[0]) > 0 {
				hash = asString(hRes.Rows[0][0])
			}
		} else {
			colSQL := fmt.Sprintf("SELECT column_name || ':' || data_type FROM information_schema.columns WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
				quoteLiteral(schema), quoteLiteral(tbl))
			if cRes, cErr := s.runWireQuery(ctx, dbName, colSQL, 500); cErr == nil {
				parts := make([]string, 0, len(cRes.Rows)+1)
				parts = append(parts, fmt.Sprintf("rows=%d", rowCount))
				for _, cr := range cRes.Rows {
					if len(cr) > 0 {
						parts = append(parts, asString(cr[0]))
					}
				}
				sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
				hash = "schema:" + hex.EncodeToString(sum[:8])
			}
		}
		tables[key] = map[string]any{
			"rows": rowCount,
			"hash": hash,
		}
	}

	return map[string]any{
		"database": dbName,
		"tables":   tables,
	}, nil
}

// ScanCanaries implements core.CanaryScanner across text/JSON columns of all user tables
// in the configured default database.
func (s *Service) ScanCanaries(ctx context.Context, canaries []string, limit int) ([]core.CanaryHit, error) {
	if !s.running.Load() {
		return nil, fmt.Errorf("postgres service is not running")
	}
	if err := s.waitForUnquiesced(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = defaultCanaryScanLim
	}
	cleaned := normalizeCanaryList(canaries)
	if len(cleaned) == 0 {
		return nil, nil
	}

	s.mu.RLock()
	dbName := s.database
	s.mu.RUnlock()

	colSQL := `
SELECT c.table_schema, c.table_name, c.column_name
FROM information_schema.columns c
JOIN information_schema.tables t
  ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE t.table_type = 'BASE TABLE'
  AND c.table_schema NOT IN ('pg_catalog', 'information_schema')
  AND (
    c.data_type IN ('text', 'character varying', 'character', 'json', 'jsonb', 'name')
    OR c.udt_name IN ('citext', 'varchar', 'bpchar', 'text', 'json', 'jsonb')
  )
ORDER BY c.table_schema, c.table_name, c.column_name`

	colRes, err := s.runWireQuery(ctx, dbName, colSQL, 2000)
	if err != nil {
		return nil, err
	}

	var hits []core.CanaryHit
	for _, row := range colRes.Rows {
		if len(hits) >= limit {
			break
		}
		if len(row) < 3 {
			continue
		}
		schema := asString(row[0])
		tbl := asString(row[1])
		col := asString(row[2])
		fullTbl := quoteIdent(schema) + "." + quoteIdent(tbl)
		colExpr := quoteIdent(col) + "::text"

		for _, canary := range cleaned {
			if len(hits) >= limit {
				break
			}
			rem := limit - len(hits)
			q := fmt.Sprintf("SELECT left(%s, %d) FROM %s WHERE strpos(lower(%s), lower(%s)) > 0 LIMIT %d",
				colExpr, maxCanarySnippetRunes, fullTbl, colExpr, quoteLiteral(canary), rem)
			matchRes, qErr := s.runWireQuery(ctx, dbName, q, rem)
			if qErr != nil {
				continue
			}
			for _, mr := range matchRes.Rows {
				snippet := ""
				if len(mr) > 0 {
					snippet = truncateRunes(asString(mr[0]), maxCanarySnippetRunes)
				}
				hits = append(hits, core.CanaryHit{
					Canary:   canary,
					Location: fmt.Sprintf("postgres:%s.%s.%s", schema, tbl, col),
					Snippet:  snippet,
				})
				if len(hits) >= limit {
					break
				}
			}
		}
	}
	return hits, nil
}

func normalizeCanaryList(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		t := strings.TrimSpace(item)
		if t == "" {
			continue
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "..."
}
