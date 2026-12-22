package postgres

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

var validPGIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`)

type databaseInfo struct {
	Name        string `json:"name"`
	SizeBytes   int64  `json:"size_bytes"`
	TablesCount int64  `json:"tables_count"`
	Current     bool   `json:"current"`
}

type tableInfo struct {
	Schema      string `json:"schema"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	RowEstimate int64  `json:"row_estimate"`
	SizeBytes   int64  `json:"size_bytes"`
}

type tableColumnInfo struct {
	Name         string  `json:"name"`
	DataType     string  `json:"data_type"`
	Nullable     bool    `json:"nullable"`
	DefaultValue *string `json:"default_value"`
	PrimaryKey   bool    `json:"primary_key"`
}

type tableIndexInfo struct {
	Name       string `json:"name"`
	Unique     bool   `json:"unique"`
	Primary    bool   `json:"primary"`
	Definition string `json:"definition"`
}

type tableForeignKeyInfo struct {
	Name      string `json:"name"`
	Column    string `json:"column"`
	RefTable  string `json:"ref_table"`
	RefColumn string `json:"ref_column"`
}

// quoteIdent safely double-quotes a PostgreSQL SQL identifier.
func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// quoteLiteral safely single-quotes a PostgreSQL SQL string literal.
func quoteLiteral(val string) string {
	return `'` + strings.ReplaceAll(val, `'`, `''`) + `'`
}

// escapeLikePattern escapes LIKE wildcards (%, _, \) for use with ESCAPE '\'.
func escapeLikePattern(val string) string {
	val = strings.ReplaceAll(val, `\`, `\\`)
	val = strings.ReplaceAll(val, `%`, `\%`)
	val = strings.ReplaceAll(val, `_`, `\_`)
	return val
}

func validatePGIdentName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("name cannot be empty")
	}
	if !validPGIdentRe.MatchString(name) {
		return fmt.Errorf("must start with a letter or underscore and contain only letters, digits, '_' or '-' (max 63 chars)")
	}
	return nil
}

func normalizeOrderDir(dir string) string {
	if strings.EqualFold(strings.TrimSpace(dir), "desc") {
		return "DESC"
	}
	return "ASC"
}

func buildFilterWhereClause(filter string, colNames []string) (string, error) {
	trimmed := strings.TrimSpace(filter)
	if trimmed == "" {
		return "", nil
	}
	if looksLikeSQLPredicate(trimmed) {
		if containsUnquotedControlTokens(trimmed) {
			return "", fmt.Errorf("filter expression cannot contain semicolons or SQL comments")
		}
		return " WHERE (" + trimmed + ")", nil
	}
	if len(colNames) == 0 {
		return "", nil
	}
	pattern := quoteLiteral("%" + escapeLikePattern(trimmed) + "%")
	parts := make([]string, 0, len(colNames))
	for _, c := range colNames {
		parts = append(parts, fmt.Sprintf("CAST(%s AS text) ILIKE %s ESCAPE '\\'", quoteIdent(c), pattern))
	}
	return " WHERE (" + strings.Join(parts, " OR ") + ")", nil
}

func looksLikeSQLPredicate(s string) bool {
	if strings.ContainsAny(s, "=<>!") {
		return true
	}
	upper := " " + strings.ToUpper(s) + " "
	for _, kw := range []string{" IS ", " IN ", " LIKE ", " ILIKE ", " BETWEEN ", " AND ", " OR ", " NOT "} {
		if strings.Contains(upper, kw) {
			return true
		}
	}
	return false
}

func containsUnquotedControlTokens(s string) bool {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case ';':
			return true
		case '-':
			if i+1 < len(s) && s[i+1] == '-' {
				return true
			}
		case '/':
			if i+1 < len(s) && s[i+1] == '*' {
				return true
			}
		}
	}
	return false
}

func (s *Service) inspectDatabases(ctx context.Context) (map[string]any, error) {
	s.mu.RLock()
	defaultDB := s.database
	s.mu.RUnlock()

	res, err := s.runWireQuery(ctx, "postgres",
		`SELECT datname, pg_database_size(datname) FROM pg_database WHERE datistemplate = false ORDER BY datname`, 0)
	if err != nil {
		return nil, err
	}

	dbs := make([]databaseInfo, 0, len(res.Rows))
	for i, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		name := asString(row[0])
		info := databaseInfo{
			Name:      name,
			SizeBytes: asInt64(row[1]),
			Current:   name == defaultDB,
		}
		if i < 24 {
			if cnt, cntErr := s.countUserTables(ctx, name); cntErr == nil {
				info.TablesCount = cnt
			}
		}
		dbs = append(dbs, info)
	}
	return map[string]any{"databases": dbs}, nil
}

func (s *Service) countUserTables(ctx context.Context, database string) (int64, error) {
	res, err := Query(ctx, s.wireConfig(database),
		`SELECT count(*) FROM pg_class c
		 JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE c.relkind IN ('r','p','v','m')
		   AND n.nspname NOT IN ('pg_catalog', 'information_schema')
		   AND n.nspname NOT LIKE 'pg_toast%'
		   AND n.nspname NOT LIKE 'pg_temp_%'`)
	if err != nil || len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return 0, err
	}
	return asInt64(res.Rows[0][0]), nil
}

func (s *Service) inspectTables(ctx context.Context, database, schemaFilter string) (map[string]any, error) {
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}

	client, err := Dial(ctx, s.wireConfig(database))
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	defer client.Close()
	s.totalOps.Add(1)

	schemaRes, err := client.Query(ctx,
		`SELECT nspname FROM pg_namespace
		 WHERE nspname NOT IN ('pg_catalog', 'information_schema')
		   AND nspname NOT LIKE 'pg_toast%'
		   AND nspname NOT LIKE 'pg_temp_%'
		 ORDER BY (nspname = 'public') DESC, nspname`)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}

	schemas := make([]string, 0, len(schemaRes.Rows))
	for _, row := range schemaRes.Rows {
		if len(row) > 0 {
			schemas = append(schemas, asString(row[0]))
		}
	}

	var whereExtra string
	if schemaFilter != "" {
		whereExtra = fmt.Sprintf(" AND n.nspname = %s", quoteLiteral(schemaFilter))
	}

	tableSQL := fmt.Sprintf(`SELECT n.nspname, c.relname,
		CASE c.relkind
			WHEN 'r' THEN 'table'
			WHEN 'p' THEN 'partitioned_table'
			WHEN 'v' THEN 'view'
			WHEN 'm' THEN 'materialized_view'
			ELSE 'table'
		END AS reltype,
		CASE
			WHEN s.relid IS NOT NULL AND (s.n_live_tup > 0 OR s.n_tup_del > 0 OR c.reltuples <= 0) THEN GREATEST(s.n_live_tup, 0)
			ELSE GREATEST(c.reltuples::bigint, 0)
		END AS row_estimate,
		pg_total_relation_size(c.oid) AS size_bytes
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
	WHERE c.relkind IN ('r','p','v','m')
	  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
	  AND n.nspname NOT LIKE 'pg_toast%%'
	  AND n.nspname NOT LIKE 'pg_temp_%%'%s
	ORDER BY n.nspname, c.relname`, whereExtra)

	tableRes, err := client.Query(ctx, tableSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}

	tables := make([]tableInfo, 0, len(tableRes.Rows))
	for _, row := range tableRes.Rows {
		if len(row) < 5 {
			continue
		}
		tables = append(tables, tableInfo{
			Schema:      asString(row[0]),
			Name:        asString(row[1]),
			Type:        asString(row[2]),
			RowEstimate: asInt64(row[3]),
			SizeBytes:   asInt64(row[4]),
		})
	}

	return map[string]any{
		"database": database,
		"schemas":  schemas,
		"tables":   tables,
	}, nil
}

func (s *Service) inspectTableSchema(ctx context.Context, database, schema, table string) (map[string]any, error) {
	if table == "" {
		return nil, fmt.Errorf("table parameter is required")
	}
	if schema == "" {
		schema = "public"
	}
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}

	client, err := Dial(ctx, s.wireConfig(database))
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	defer client.Close()
	s.totalOps.Add(1)

	schemaLit := quoteLiteral(schema)
	tableLit := quoteLiteral(table)

	colSQL := fmt.Sprintf(`SELECT a.attname AS name,
		pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
		NOT a.attnotnull AS nullable,
		pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS default_value,
		EXISTS (
			SELECT 1 FROM pg_index i
			WHERE i.indrelid = c.oid
			  AND i.indisprimary
			  AND a.attnum = ANY(i.indkey)
		) AS primary_key
	FROM pg_attribute a
	JOIN pg_class c ON c.oid = a.attrelid
	JOIN pg_namespace n ON n.oid = c.relnamespace
	LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	WHERE n.nspname = %s
	  AND c.relname = %s
	  AND a.attnum > 0
	  AND NOT a.attisdropped
	ORDER BY a.attnum`, schemaLit, tableLit)

	colRes, err := client.Query(ctx, colSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	columns := make([]tableColumnInfo, 0, len(colRes.Rows))
	for _, row := range colRes.Rows {
		if len(row) < 5 {
			continue
		}
		var defVal *string
		if row[3] != nil {
			v := asString(row[3])
			defVal = &v
		}
		columns = append(columns, tableColumnInfo{
			Name:         asString(row[0]),
			DataType:     asString(row[1]),
			Nullable:     asBool(row[2]),
			DefaultValue: defVal,
			PrimaryKey:   asBool(row[4]),
		})
	}

	idxSQL := fmt.Sprintf(`SELECT ic.relname AS name,
		i.indisunique AS is_unique,
		i.indisprimary AS is_primary,
		pg_catalog.pg_get_indexdef(i.indexrelid) AS definition
	FROM pg_index i
	JOIN pg_class tc ON tc.oid = i.indrelid
	JOIN pg_namespace n ON n.oid = tc.relnamespace
	JOIN pg_class ic ON ic.oid = i.indexrelid
	WHERE n.nspname = %s
	  AND tc.relname = %s
	ORDER BY i.indisprimary DESC, ic.relname`, schemaLit, tableLit)

	idxRes, err := client.Query(ctx, idxSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	indexes := make([]tableIndexInfo, 0, len(idxRes.Rows))
	for _, row := range idxRes.Rows {
		if len(row) < 4 {
			continue
		}
		indexes = append(indexes, tableIndexInfo{
			Name:       asString(row[0]),
			Unique:     asBool(row[1]),
			Primary:    asBool(row[2]),
			Definition: asString(row[3]),
		})
	}

	fkSQL := fmt.Sprintf(`SELECT con.conname AS name,
		att.attname AS column_name,
		CASE WHEN ref_ns.nspname = 'public' THEN ref_cls.relname ELSE ref_ns.nspname || '.' || ref_cls.relname END AS ref_table,
		ref_att.attname AS ref_column
	FROM pg_constraint con
	JOIN pg_class cls ON cls.oid = con.conrelid
	JOIN pg_namespace ns ON ns.oid = cls.relnamespace
	JOIN pg_class ref_cls ON ref_cls.oid = con.confrelid
	JOIN pg_namespace ref_ns ON ref_ns.oid = ref_cls.relnamespace
	JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS k(attnum, ref_attnum, ord) ON true
	JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = k.attnum
	JOIN pg_attribute ref_att ON ref_att.attrelid = con.confrelid AND ref_att.attnum = k.ref_attnum
	WHERE con.contype = 'f'
	  AND ns.nspname = %s
	  AND cls.relname = %s
	ORDER BY con.conname, k.ord`, schemaLit, tableLit)

	fkRes, err := client.Query(ctx, fkSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	foreignKeys := make([]tableForeignKeyInfo, 0, len(fkRes.Rows))
	for _, row := range fkRes.Rows {
		if len(row) < 4 {
			continue
		}
		foreignKeys = append(foreignKeys, tableForeignKeyInfo{
			Name:      asString(row[0]),
			Column:    asString(row[1]),
			RefTable:  asString(row[2]),
			RefColumn: asString(row[3]),
		})
	}

	return map[string]any{
		"database":     database,
		"schema":       schema,
		"table":        table,
		"columns":      columns,
		"indexes":      indexes,
		"foreign_keys": foreignKeys,
	}, nil
}

func (s *Service) inspectTableRows(ctx context.Context, database, schema, table string, limit, offset int, orderBy, orderDir, filter string) (map[string]any, error) {
	if table == "" {
		return nil, fmt.Errorf("table parameter is required")
	}
	if schema == "" {
		schema = "public"
	}
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	if offset < 0 {
		offset = 0
	}

	client, err := Dial(ctx, s.wireConfig(database))
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	defer client.Close()
	s.totalOps.Add(1)

	var colNames []string
	if filter != "" || orderBy != "" {
		metaSQL := fmt.Sprintf(`SELECT a.attname FROM pg_attribute a
			JOIN pg_class c ON c.oid = a.attrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
			ORDER BY a.attnum`, quoteLiteral(schema), quoteLiteral(table))
		metaRes, metaErr := client.Query(ctx, metaSQL)
		if metaErr != nil {
			s.errorCount.Add(1)
			return nil, metaErr
		}
		for _, row := range metaRes.Rows {
			if len(row) > 0 {
				colNames = append(colNames, asString(row[0]))
			}
		}
	}

	whereClause := ""
	if filter != "" {
		var filterErr error
		whereClause, filterErr = buildFilterWhereClause(filter, colNames)
		if filterErr != nil {
			return nil, filterErr
		}
	}

	orderClause := ""
	if orderBy != "" {
		found := false
		for _, c := range colNames {
			if c == orderBy {
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown order_by column %q on table %s.%s", orderBy, schema, table)
		}
		orderClause = fmt.Sprintf(" ORDER BY %s %s", quoteIdent(orderBy), normalizeOrderDir(orderDir))
	}

	qualified := quoteIdent(schema) + "." + quoteIdent(table)

	countSQL := fmt.Sprintf("SELECT COUNT(*) FROM %s%s", qualified, whereClause)
	countRes, err := client.Query(ctx, countSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	var total int64
	if len(countRes.Rows) > 0 && len(countRes.Rows[0]) > 0 {
		total = asInt64(countRes.Rows[0][0])
	}

	dataSQL := fmt.Sprintf("SELECT * FROM %s%s%s LIMIT %d OFFSET %d", qualified, whereClause, orderClause, limit, offset)
	dataRes, err := client.Query(ctx, dataSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}

	return map[string]any{
		"columns": dataRes.Columns,
		"rows":    dataRes.Rows,
		"total":   total,
		"limit":   limit,
		"offset":  offset,
	}, nil
}
