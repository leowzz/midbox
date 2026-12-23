package mysql

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

var validMySQLIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`)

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

// quoteIdent safely backtick-quotes a MySQL SQL identifier.
func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}

// quoteLiteral safely single-quotes a MySQL SQL string literal.
func quoteLiteral(val string) string {
	val = strings.ReplaceAll(val, "\x00", "")
	val = strings.ReplaceAll(val, `\`, `\\`)
	val = strings.ReplaceAll(val, `'`, `''`)
	return `'` + val + `'`
}

func validateMySQLIdentName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return fmt.Errorf("name cannot be empty")
	}
	if !validMySQLIdentRe.MatchString(name) {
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
	needle := quoteLiteral(strings.ToLower(trimmed))
	parts := make([]string, 0, len(colNames))
	for _, c := range colNames {
		parts = append(parts, fmt.Sprintf("LOCATE(%s, LOWER(CAST(%s AS CHAR))) > 0", needle, quoteIdent(c)))
	}
	return " WHERE (" + strings.Join(parts, " OR ") + ")", nil
}

func looksLikeSQLPredicate(s string) bool {
	if strings.ContainsAny(s, "=<>!") {
		return true
	}
	upper := " " + strings.ToUpper(s) + " "
	for _, kw := range []string{" IS ", " IN ", " LIKE ", " BETWEEN ", " AND ", " OR ", " NOT ", " REGEXP "} {
		if strings.Contains(upper, kw) {
			return true
		}
	}
	return false
}

func containsUnquotedControlTokens(s string) bool {
	inSingle := false
	inDouble := false
	inBacktick := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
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
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					i++
					continue
				}
				inDouble = false
			}
			continue
		}
		if inBacktick {
			if ch == '`' {
				if i+1 < len(s) && s[i+1] == '`' {
					i++
					continue
				}
				inBacktick = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '`':
			inBacktick = true
		case ';', '#':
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

	res, err := s.runWireQuery(ctx, "", `
SELECT s.SCHEMA_NAME,
       COALESCE(SUM(COALESCE(t.DATA_LENGTH, 0) + COALESCE(t.INDEX_LENGTH, 0)), 0) AS size_bytes,
       COUNT(t.TABLE_NAME) AS tables_count
FROM information_schema.SCHEMATA s
LEFT JOIN information_schema.TABLES t ON t.TABLE_SCHEMA = s.SCHEMA_NAME
WHERE s.SCHEMA_NAME NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')
GROUP BY s.SCHEMA_NAME
ORDER BY s.SCHEMA_NAME`, 0)
	if err != nil {
		return nil, err
	}

	dbs := make([]databaseInfo, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) < 3 {
			continue
		}
		name := asString(row[0])
		dbs = append(dbs, databaseInfo{
			Name:        name,
			SizeBytes:   asInt64(row[1]),
			TablesCount: asInt64(row[2]),
			Current:     name == defaultDB,
		})
	}
	return map[string]any{"databases": dbs}, nil
}

func (s *Service) countUserTables(ctx context.Context, database string) (int64, error) {
	if database == "" {
		return 0, nil
	}
	sql := fmt.Sprintf(`SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s`, quoteLiteral(database))
	res, err := Query(ctx, s.wireConfig(""), sql)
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
	targetSchema := database
	if strings.TrimSpace(schemaFilter) != "" {
		targetSchema = strings.TrimSpace(schemaFilter)
	}

	sql := fmt.Sprintf(`
SELECT TABLE_SCHEMA,
       TABLE_NAME,
       CASE TABLE_TYPE
           WHEN 'VIEW' THEN 'view'
           ELSE 'table'
       END AS reltype,
       COALESCE(TABLE_ROWS, 0) AS row_estimate,
       COALESCE(DATA_LENGTH, 0) + COALESCE(INDEX_LENGTH, 0) AS size_bytes
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = %s
ORDER BY TABLE_NAME`, quoteLiteral(targetSchema))

	tableRes, err := s.runWireQuery(ctx, database, sql, 0)
	if err != nil {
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
		"schemas":  []string{targetSchema},
		"tables":   tables,
	}, nil
}

func (s *Service) inspectTableSchema(ctx context.Context, database, schema, table string) (map[string]any, error) {
	if table == "" {
		return nil, fmt.Errorf("table parameter is required")
	}
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}
	if schema == "" {
		schema = database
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

	colSQL := fmt.Sprintf(`
SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, COLUMN_KEY
FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
ORDER BY ORDINAL_POSITION`, schemaLit, tableLit)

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
			Nullable:     strings.EqualFold(asString(row[2]), "YES"),
			DefaultValue: defVal,
			PrimaryKey:   strings.EqualFold(asString(row[4]), "PRI"),
		})
	}

	idxSQL := fmt.Sprintf(`
SELECT INDEX_NAME,
       MAX(CASE WHEN NON_UNIQUE = 0 THEN 1 ELSE 0 END) AS is_unique,
       CASE WHEN INDEX_NAME = 'PRIMARY' THEN 1 ELSE 0 END AS is_primary,
       GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX SEPARATOR ', ') AS cols,
       MAX(INDEX_TYPE) AS idx_type
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
GROUP BY INDEX_NAME
ORDER BY (INDEX_NAME = 'PRIMARY') DESC, INDEX_NAME`, schemaLit, tableLit)

	idxRes, err := client.Query(ctx, idxSQL)
	if err != nil {
		s.errorCount.Add(1)
		return nil, err
	}
	indexes := make([]tableIndexInfo, 0, len(idxRes.Rows))
	for _, row := range idxRes.Rows {
		if len(row) < 5 {
			continue
		}
		idxName := asString(row[0])
		isUnique := asBool(row[1])
		isPrimary := asBool(row[2])
		cols := asString(row[3])
		idxType := asString(row[4])
		kind := "INDEX"
		if isPrimary {
			kind = "PRIMARY KEY"
		} else if isUnique {
			kind = "UNIQUE INDEX"
		}
		def := fmt.Sprintf("%s (%s) USING %s", kind, cols, idxType)
		indexes = append(indexes, tableIndexInfo{
			Name:       idxName,
			Unique:     isUnique,
			Primary:    isPrimary,
			Definition: def,
		})
	}

	fkSQL := fmt.Sprintf(`
SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
FROM information_schema.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA = %s
  AND TABLE_NAME = %s
  AND REFERENCED_TABLE_NAME IS NOT NULL
ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION`, schemaLit, tableLit)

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
	if database == "" {
		s.mu.RLock()
		database = s.database
		s.mu.RUnlock()
	}
	if schema == "" {
		schema = database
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
		metaSQL := fmt.Sprintf(`SELECT COLUMN_NAME FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
			ORDER BY ORDINAL_POSITION`, quoteLiteral(schema), quoteLiteral(table))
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
