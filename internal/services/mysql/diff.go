package mysql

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

// CaptureStateDigest implements core.StateDigestProvider for MySQL.
func (s *Service) CaptureStateDigest(ctx context.Context) (map[string]any, error) {
	if !s.running.Load() {
		return nil, fmt.Errorf("mysql service is not running")
	}
	if err := s.waitForUnquiesced(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	dbName := s.database
	s.mu.RUnlock()

	tblSQL := fmt.Sprintf(
		`SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME`,
		quoteLiteral(dbName),
	)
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

		cntRes, cntErr := s.runWireQuery(ctx, dbName, "SELECT COUNT(*) FROM "+fullIdent, 1)
		if cntErr != nil || len(cntRes.Rows) == 0 || len(cntRes.Rows[0]) == 0 {
			tables[key] = map[string]any{"rows": int64(0), "hash": ""}
			continue
		}
		rowCount := asInt64(cntRes.Rows[0][0])
		hash := ""
		if rowCount == 0 {
			hash = "empty"
		} else if rowCount <= digestRowLimit {
			if dataRes, dErr := s.runWireQuery(ctx, dbName, "SELECT * FROM "+fullIdent, digestRowLimit); dErr == nil {
				lines := make([]string, 0, len(dataRes.Rows))
				for _, dr := range dataRes.Rows {
					cells := make([]string, len(dr))
					for i, v := range dr {
						if v == nil {
							cells[i] = "<NULL>"
						} else {
							cells[i] = asString(v)
						}
					}
					lines = append(lines, strings.Join(cells, "\x1f"))
				}
				sort.Strings(lines)
				sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
				hash = hex.EncodeToString(sum[:16])
			}
		} else {
			colSQL := fmt.Sprintf(
				"SELECT CONCAT(COLUMN_NAME, ':', COLUMN_TYPE) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
				quoteLiteral(schema), quoteLiteral(tbl),
			)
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

// ScanCanaries implements core.CanaryScanner across text/JSON columns in the default database.
func (s *Service) ScanCanaries(ctx context.Context, canaries []string, limit int) ([]core.CanaryHit, error) {
	if !s.running.Load() {
		return nil, fmt.Errorf("mysql service is not running")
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

	colSQL := fmt.Sprintf(`
SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME
FROM information_schema.COLUMNS c
JOIN information_schema.TABLES t
  ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
WHERE t.TABLE_TYPE = 'BASE TABLE'
  AND c.TABLE_SCHEMA = %s
  AND c.DATA_TYPE IN ('char', 'varchar', 'tinytext', 'text', 'mediumtext', 'longtext', 'json', 'enum', 'set')
ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME`, quoteLiteral(dbName))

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
		colExpr := fmt.Sprintf("CAST(%s AS CHAR)", quoteIdent(col))

		for _, canary := range cleaned {
			if len(hits) >= limit {
				break
			}
			rem := limit - len(hits)
			q := fmt.Sprintf("SELECT LEFT(%s, %d) FROM %s WHERE LOCATE(%s, LOWER(%s)) > 0 LIMIT %d",
				colExpr, maxCanarySnippetRunes, fullTbl, quoteLiteral(strings.ToLower(canary)), colExpr, rem)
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
					Location: fmt.Sprintf("mysql:%s.%s.%s", schema, tbl, col),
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
