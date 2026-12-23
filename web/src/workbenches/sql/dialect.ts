import type { ServiceSnapshot } from "@/api/types";
import type { SqlOverview, SqlSnippetLang } from "./types";
import type { SqlSnippetPreset } from "./utils";

export type SqlDialectId = "postgres" | "mysql";

export interface SqlDialect {
  id: SqlDialectId;
  displayName: string;
  shortName: string;
  cliLabel: string;
  urlButtonLabel: string;
  supportsExtensions: boolean;
  defaultUser: string;
  defaultPort: number;
  protectedDbs: readonly string[];
  fallbackDb: string;
  quoteIdent: (ident: string) => string;
  formatVersion: (version?: string, fallbackOpt?: unknown) => string;
  buildFallbackConnectionString: (service: ServiceSnapshot) => string;
  buildFallbackCliCommand: (service: ServiceSnapshot) => string;
  buildDbConnectionString: (
    service: ServiceSnapshot,
    overview: SqlOverview | null,
    activeDb: string,
  ) => string;
  buildDbCliCommand: (
    service: ServiceSnapshot,
    overview: SqlOverview | null,
    activeDb: string,
  ) => string;
  presets: SqlSnippetPreset[];
  createTableExample: string;
  buildQuickStartSnippets: (opts: {
    connUrl: string;
    cliCmd: string;
    host: string;
    port: number;
    username: string;
    dbName: string;
  }) => Record<SqlSnippetLang, { label: string; code: string }>;
}

const PG_PRESETS: SqlSnippetPreset[] = [
  {
    id: "tables",
    labelKey: "snippet.tables",
    sql: `SELECT table_schema, table_name, table_type\nFROM information_schema.tables\nWHERE table_schema NOT IN ('pg_catalog', 'information_schema')\nORDER BY table_schema, table_name;`,
  },
  {
    id: "users",
    labelKey: "snippet.users",
    sql: `SELECT * FROM users ORDER BY id DESC LIMIT 50;`,
  },
  {
    id: "ordersJoin",
    labelKey: "snippet.ordersJoin",
    sql: `SELECT u.id, u.full_name, u.email, COUNT(o.id) AS order_count, COALESCE(SUM(o.amount), 0) AS total_amount\nFROM users u\nLEFT JOIN orders o ON o.user_id = u.id\nGROUP BY u.id, u.full_name, u.email\nORDER BY total_amount DESC;`,
  },
  {
    id: "dbSizes",
    labelKey: "snippet.dbSizes",
    sql: `SELECT datname AS database, pg_size_pretty(pg_database_size(datname)) AS size\nFROM pg_database\nWHERE datistemplate = false\nORDER BY pg_database_size(datname) DESC;`,
  },
  {
    id: "activity",
    labelKey: "snippet.activity",
    sql: `SELECT pid, usename, datname, state, query_start, left(query, 120) AS query\nFROM pg_stat_activity\nORDER BY query_start DESC NULLS LAST\nLIMIT 20;`,
  },
];

const MYSQL_PRESETS: SqlSnippetPreset[] = [
  {
    id: "tables",
    labelKey: "snippet.tables",
    sql: `SELECT TABLE_SCHEMA, TABLE_NAME, ENGINE, TABLE_ROWS\nFROM information_schema.TABLES\nWHERE TABLE_SCHEMA = DATABASE()\nORDER BY TABLE_NAME;`,
  },
  {
    id: "users",
    labelKey: "snippet.users",
    sql: `SELECT * FROM users ORDER BY id DESC LIMIT 50;`,
  },
  {
    id: "ordersJoin",
    labelKey: "snippet.ordersJoin",
    sql: `SELECT u.id, u.full_name, u.email, COUNT(o.id) AS order_count, COALESCE(SUM(o.amount), 0) AS total_amount\nFROM users u\nLEFT JOIN orders o ON o.user_id = u.id\nGROUP BY u.id, u.full_name, u.email\nORDER BY total_amount DESC;`,
  },
  {
    id: "dbSizes",
    labelKey: "snippet.dbSizes",
    sql: `SELECT TABLE_SCHEMA AS database_name, COUNT(*) AS tables_count,\n       ROUND(SUM(DATA_LENGTH + INDEX_LENGTH) / 1024, 1) AS size_kb\nFROM information_schema.TABLES\nWHERE TABLE_SCHEMA NOT IN ('information_schema', 'performance_schema', 'mysql', 'sys')\nGROUP BY TABLE_SCHEMA\nORDER BY size_kb DESC;`,
  },
  {
    id: "activity",
    labelKey: "snippet.activity",
    sql: `SHOW PROCESSLIST;`,
  },
];

const POSTGRES_DIALECT: SqlDialect = {
  id: "postgres",
  displayName: "PostgreSQL",
  shortName: "PG",
  cliLabel: "psql",
  urlButtonLabel: "DATABASE_URL",
  supportsExtensions: true,
  defaultUser: "postgres",
  defaultPort: 5432,
  protectedDbs: ["postgres"],
  fallbackDb: "postgres",
  quoteIdent: (ident) => `"${ident.replace(/"/g, '""')}"`,
  formatVersion: (version, fallbackOpt) => {
    const raw = (version || String(fallbackOpt || "")).trim();
    if (!raw) return "PG";
    const match = raw.match(/(\d+(?:\.\d+)?)/);
    return match ? `PG ${match[1]}` : raw;
  },
  buildFallbackConnectionString: (service) => {
    const user = String(service.options?.username || "postgres");
    const db = String(service.options?.database || "midbox");
    return `postgresql://${encodeURIComponent(user)}@${service.host}:${service.port}/${encodeURIComponent(db)}`;
  },
  buildFallbackCliCommand: (service) => {
    const user = String(service.options?.username || "postgres");
    const db = String(service.options?.database || "midbox");
    return `psql -h ${service.host} -p ${service.port} -U ${user} -d ${db}`;
  },
  buildDbConnectionString: (service, overview, activeDb) => {
    const host = overview?.host || service.host || "127.0.0.1";
    const port = overview?.port || service.port || 5432;
    const username = overview?.username || String(service.options?.username || "postgres");
    const dbName = activeDb || overview?.database || String(service.options?.database || "midbox");
    if (activeDb && overview?.database && activeDb !== overview.database) {
      return `postgresql://${encodeURIComponent(username)}@${host}:${port}/${encodeURIComponent(dbName)}`;
    }
    return overview?.connection_string || POSTGRES_DIALECT.buildFallbackConnectionString(service);
  },
  buildDbCliCommand: (service, overview, activeDb) => {
    if (activeDb && overview?.database && activeDb !== overview.database) {
      const connUrl = POSTGRES_DIALECT.buildDbConnectionString(service, overview, activeDb);
      return `psql "${connUrl}"`;
    }
    return overview?.psql_command || POSTGRES_DIALECT.buildFallbackCliCommand(service);
  },
  presets: PG_PRESETS,
  createTableExample:
    "CREATE TABLE notes (\n  id SERIAL PRIMARY KEY,\n  title TEXT NOT NULL,\n  created_at TIMESTAMPTZ DEFAULT now()\n);",
  buildQuickStartSnippets: ({ connUrl, cliCmd, dbName }) => ({
    psql: {
      label: "psql",
      code: `${cliCmd}\n\n-- Inspect tables & run a quick query\n\\dt\nSELECT id, email, full_name, role FROM users ORDER BY id LIMIT 10;`,
    },
    go: {
      label: "Go (pgx / database/sql)",
      code: `conn, err := pgx.Connect(ctx, "${connUrl}")\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer conn.Close(ctx)\n\nvar count int\nif err := conn.QueryRow(ctx, "SELECT count(*) FROM users").Scan(&count); err != nil {\n\tlog.Fatal(err)\n}\nfmt.Println("users:", count)`,
    },
    node: {
      label: "Node.js (pg)",
      code: `import { Client } from "pg";\n\nconst client = new Client({ connectionString: "${connUrl}" });\nawait client.connect();\nconst { rows } = await client.query("SELECT id, email, full_name FROM users LIMIT 10");\nconsole.log(rows);\nawait client.end();`,
    },
    python: {
      label: "Python (psycopg)",
      code: `import psycopg\n\nwith psycopg.connect("${connUrl}") as conn:\n    with conn.cursor() as cur:\n        cur.execute("SELECT id, email, full_name FROM users LIMIT 10")\n        print(cur.fetchall())`,
    },
    cli: {
      label: "MidBox CLI (SQL & CoW Snapshots)",
      code: `# Export POSTGRES_* and DATABASE_URL into your shell\neval "$(midbox env --format export)"\n\n# Run SQL directly or seed demo tables\nmidbox seed postgres\nmidbox pg --db ${dbName} "SELECT count(*) FROM orders;"\n\n# Capture & restore instant CoW snapshots\nmidbox snapshot create postgres seeded-v1 --desc "after seed"\nmidbox snapshot apply postgres seeded-v1`,
    },
  }),
};

const MYSQL_DIALECT: SqlDialect = {
  id: "mysql",
  displayName: "MySQL",
  shortName: "MySQL",
  cliLabel: "mysql",
  urlButtonLabel: "MYSQL_URL",
  supportsExtensions: false,
  defaultUser: "root",
  defaultPort: 3306,
  protectedDbs: ["mysql", "information_schema", "performance_schema", "sys"],
  fallbackDb: "midbox",
  quoteIdent: (ident) => `\`${ident.replace(/`/g, "``")}\``,
  formatVersion: (version, fallbackOpt) => {
    const raw = (version || String(fallbackOpt || "")).trim();
    if (!raw) return "MySQL";
    const match = raw.match(/(\d+\.\d+(?:\.\d+)?)/);
    return match ? `MySQL ${match[1]}` : raw;
  },
  buildFallbackConnectionString: (service) => {
    const user = String(service.options?.username || "root");
    const db = String(service.options?.database || "midbox");
    return `mysql://${encodeURIComponent(user)}@${service.host}:${service.port}/${encodeURIComponent(db)}`;
  },
  buildFallbackCliCommand: (service) => {
    const user = String(service.options?.username || "root");
    const db = String(service.options?.database || "midbox");
    return `mysql -h ${service.host} -P ${service.port} -u ${user} ${db}`;
  },
  buildDbConnectionString: (service, overview, activeDb) => {
    const host = overview?.host || service.host || "127.0.0.1";
    const port = overview?.port || service.port || 3306;
    const username = overview?.username || String(service.options?.username || "root");
    const dbName = activeDb || overview?.database || String(service.options?.database || "midbox");
    if (activeDb && overview?.database && activeDb !== overview.database) {
      return `mysql://${encodeURIComponent(username)}@${host}:${port}/${encodeURIComponent(dbName)}`;
    }
    return overview?.connection_string || MYSQL_DIALECT.buildFallbackConnectionString(service);
  },
  buildDbCliCommand: (service, overview, activeDb) => {
    const host = overview?.host || service.host || "127.0.0.1";
    const port = overview?.port || service.port || 3306;
    const username = overview?.username || String(service.options?.username || "root");
    const dbName = activeDb || overview?.database || String(service.options?.database || "midbox");
    if (activeDb && overview?.database && activeDb !== overview.database) {
      return `mysql -h ${host} -P ${port} -u ${username} ${dbName}`;
    }
    return (
      overview?.mysql_command ||
      overview?.psql_command ||
      MYSQL_DIALECT.buildFallbackCliCommand(service)
    );
  },
  presets: MYSQL_PRESETS,
  createTableExample:
    "CREATE TABLE notes (\n  id BIGINT AUTO_INCREMENT PRIMARY KEY,\n  title VARCHAR(255) NOT NULL,\n  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
  buildQuickStartSnippets: ({ cliCmd, host, port, username, dbName }) => ({
    psql: {
      label: "mysql CLI",
      code: `${cliCmd}\n\n-- Inspect tables & run a quick query\nSHOW TABLES;\nSELECT id, email, full_name, role FROM users ORDER BY id LIMIT 10;`,
    },
    go: {
      label: "Go (go-sql-driver/mysql)",
      code: `db, err := sql.Open("mysql", "${username}@tcp(${host}:${port})/${dbName}?parseTime=true")\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer db.Close()\n\nvar count int\nif err := db.QueryRow("SELECT COUNT(*) FROM users").Scan(&count); err != nil {\n\tlog.Fatal(err)\n}\nfmt.Println("users:", count)`,
    },
    node: {
      label: "Node.js (mysql2)",
      code: `import mysql from "mysql2/promise";\n\nconst conn = await mysql.createConnection({\n  host: "${host}",\n  port: ${port},\n  user: "${username}",\n  database: "${dbName}",\n});\nconst [rows] = await conn.query("SELECT id, email, full_name FROM users LIMIT 10");\nconsole.log(rows);\nawait conn.end();`,
    },
    python: {
      label: "Python (PyMySQL)",
      code: `import pymysql\n\nwith pymysql.connect(host="${host}", port=${port}, user="${username}", database="${dbName}") as conn:\n    with conn.cursor() as cur:\n        cur.execute("SELECT id, email, full_name FROM users LIMIT 10")\n        print(cur.fetchall())`,
    },
    cli: {
      label: "MidBox CLI (SQL & CoW Snapshots)",
      code: `# Export MYSQL_* and MYSQL_DSN into your shell\neval "$(midbox env --format export)"\n\n# Run SQL directly or seed demo tables\nmidbox seed mysql\nmidbox mysql --db ${dbName} "SELECT COUNT(*) FROM orders;"\n\n# Capture & restore instant CoW snapshots\nmidbox snapshot create mysql seeded-v1 --desc "after seed"\nmidbox snapshot apply mysql seeded-v1`,
    },
  }),
};

export function getSqlDialect(serviceType?: string): SqlDialect {
  if (serviceType?.toLowerCase() === "mysql") {
    return MYSQL_DIALECT;
  }
  return POSTGRES_DIALECT;
}
