import {
  tokenizeProperties,
  tokenizeToml,
  tokenizeXml,
  tokenizeYaml,
} from "./syntaxConfig";

export type CodeLanguage =
  | "json"
  | "yaml"
  | "properties"
  | "toml"
  | "xml"
  | "html"
  | "python"
  | "go"
  | "js"
  | "sql"
  | "shell"
  | "plain";

export type SyntaxTokenKind =
  | "plain"
  | "comment"
  | "keyword"
  | "string"
  | "number"
  | "fn"
  | "key"
  | "literal"
  | "punct";

export interface SyntaxToken {
  kind: SyntaxTokenKind;
  text: string;
}

const MAX_HIGHLIGHT_CHARS = 80_000;

const PY_KEYWORDS = new Set([
  "from", "import", "as", "def", "class", "return", "if", "elif", "else",
  "for", "in", "while", "with", "try", "except", "finally", "raise", "await",
  "async", "and", "or", "not", "is", "lambda", "pass", "yield", "break",
  "continue", "assert", "del", "global", "nonlocal",
]);
const PY_LITERALS = new Set(["True", "False", "None"]);
const PY_BUILTINS = new Set([
  "print", "len", "range", "dict", "list", "set", "str", "int", "float",
  "bool", "bytes", "enumerate", "zip", "open", "isinstance", "type",
]);

const GO_KEYWORDS = new Set([
  "package", "import", "func", "return", "if", "else", "for", "range",
  "switch", "case", "default", "select", "go", "defer", "type", "struct",
  "interface", "map", "chan", "var", "const", "break", "continue", "fallthrough",
]);
const GO_LITERALS = new Set(["true", "false", "nil", "iota"]);
const GO_BUILTINS = new Set([
  "string", "int", "int8", "int16", "int32", "int64", "uint", "uint64",
  "float32", "float64", "bool", "byte", "rune", "error", "any", "make",
  "new", "len", "cap", "append", "copy", "delete", "close", "panic", "recover",
]);

const JS_KEYWORDS = new Set([
  "import", "export", "from", "default", "const", "let", "var", "function",
  "async", "await", "return", "if", "else", "for", "of", "in", "while",
  "switch", "case", "break", "continue", "try", "catch", "finally", "throw",
  "new", "class", "extends", "type", "interface", "typeof", "instanceof", "as",
]);
const JS_LITERALS = new Set(["true", "false", "null", "undefined", "NaN", "Infinity"]);
const JS_BUILTINS = new Set(["console", "JSON", "Object", "Array", "Promise", "Buffer", "Map", "Set", "Date", "Error"]);

const SQL_KEYWORDS = new Set([
  "SELECT", "FROM", "WHERE", "JOIN", "LEFT", "RIGHT", "INNER", "OUTER", "FULL",
  "CROSS", "ON", "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC", "LIMIT",
  "OFFSET", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE", "CREATE",
  "ALTER", "DROP", "TABLE", "DATABASE", "SCHEMA", "INDEX", "VIEW", "AS", "AND",
  "OR", "NOT", "IN", "IS", "LIKE", "ILIKE", "BETWEEN", "RETURNING", "BEGIN",
  "COMMIT", "ROLLBACK", "DISTINCT", "UNION", "ALL", "CASE", "WHEN", "THEN",
  "ELSE", "END", "PRIMARY", "KEY", "FOREIGN", "REFERENCES", "DEFAULT", "UNIQUE",
  "CHECK", "EXISTS", "IF", "CASCADE", "CONFLICT", "DO", "NOTHING", "WITH",
  "EXPLAIN", "ANALYZE", "SHOW", "USE",
]);
const SQL_LITERALS = new Set(["TRUE", "FALSE", "NULL"]);

const SHELL_COMMANDS = new Set([
  "curl", "eval", "export", "midbox", "psql", "redis-cli", "mongosh", "kcat",
  "aws", "nats", "mosquitto_pub", "mosquitto_sub", "swaks", "echo", "cat",
  "jq", "docker", "go", "python", "python3", "node", "npm", "pnpm", "npx",
  "show", "use",
]);

export function detectCodeLanguage(
  label: string | undefined,
  code: string,
  isJson: boolean,
): CodeLanguage {
  if (isJson) return "json";
  const l = (label ?? "").toLowerCase();
  if (/\b(?:hex|binary|eml|raw|headers?|text)\b/.test(l)) return "plain";
  if (/\bjson\b/.test(l)) return "json";
  if (/\b(?:yaml|yml|spring)\b/.test(l)) return "yaml";
  if (/\b(?:properties|prop|env|ini)\b/.test(l)) return "properties";
  if (/\btoml\b/.test(l)) return "toml";
  if (/\bxml\b/.test(l)) return "xml";
  if (/\bhtml?\b/.test(l)) return "html";
  if (/\b(?:python|pymongo|psycopg|pika|boto3|paho)\b/.test(l)) return "python";
  if (/\b(?:go|golang|pgx|franz-go|amqp091|minio-go|go-redis)\b/.test(l) || l.includes("net/smtp") || l.includes("nats.go")) {
    return "go";
  }
  if (/\b(?:node(?:\.js)?|js|ts|javascript|typescript|mongosh|ioredis|amqplib|kafkajs|nodemailer|mqtt\.js)\b/.test(l)) {
    return "js";
  }
  if (/\b(?:sql|psql)\b/.test(l)) return "sql";
  if (/\b(?:curl|cli|bash|shell|sh|zsh|kcat|aws|swaks|mosquitto|nats|redis-cli)\b/.test(l)) {
    return "shell";
  }

  const trimmed = code.trimStart();
  if (trimmed.startsWith("{") || trimmed.startsWith("[")) return "json";
  if (/^(SELECT|INSERT|UPDATE|DELETE|CREATE|WITH|EXPLAIN)\b/i.test(trimmed)) return "sql";
  if (/^(from\s+\w+\s+import|import\s+\w+\s*$)/m.test(trimmed)) return "python";
  if (/^(package\s+\w+|func\s+\w+|import\s+\()|\s:=\s/m.test(trimmed)) return "go";
  if (/^(import\s+.+\s+from\s+["']|const\s+\w+\s*=|await\s+)/m.test(trimmed)) return "js";
  if (/^(curl|midbox|redis-cli|psql|kcat|aws|nats|swaks|eval|export|mosquitto_\w+)\b/m.test(trimmed)) {
    return "shell";
  }
  if (/^<\??[a-zA-Z]/.test(trimmed)) return "xml";
  return "plain";
}

function pushToken(tokens: SyntaxToken[], kind: SyntaxTokenKind, text: string) {
  if (!text) return;
  const last = tokens[tokens.length - 1];
  if (last && last.kind === kind) {
    last.text += text;
    return;
  }
  tokens.push({ kind, text });
}

function readQuoted(code: string, start: number, quote: string, multiline = false): number {
  let i = start + 1;
  while (i < code.length) {
    const ch = code[i];
    if (ch === "\\" && quote !== "`") {
      i += 2;
      continue;
    }
    if (ch === quote) return i + 1;
    if (!multiline && ch === "\n") return i;
    i++;
  }
  return code.length;
}

function tokenizeJson(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  let i = 0;
  while (i < code.length) {
    const ch = code[i];
    if (ch === '"') {
      const end = readQuoted(code, i, '"', false);
      let j = end;
      while (j < code.length && (code[j] === " " || code[j] === "\t")) j++;
      const kind: SyntaxTokenKind = code[j] === ":" ? "key" : "string";
      pushToken(tokens, kind, code.slice(i, end));
      i = end;
      continue;
    }
    if ((ch >= "0" && ch <= "9") || (ch === "-" && i + 1 < code.length && code[i + 1] >= "0" && code[i + 1] <= "9")) {
      const m = code.slice(i).match(/^-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/);
      if (m) {
        pushToken(tokens, "number", m[0]);
        i += m[0].length;
        continue;
      }
    }
    if (code.startsWith("true", i) || code.startsWith("false", i) || code.startsWith("null", i)) {
      const word = code.startsWith("false", i) ? "false" : code.startsWith("true", i) ? "true" : "null";
      const next = code[i + word.length] ?? "";
      if (!/[A-Za-z0-9_$]/.test(next)) {
        pushToken(tokens, "literal", word);
        i += word.length;
        continue;
      }
    }
    if ("{}[]:,".includes(ch)) {
      pushToken(tokens, "punct", ch);
      i++;
      continue;
    }
    pushToken(tokens, "plain", ch);
    i++;
  }
  return tokens;
}

function tokenizeCode(
  code: string,
  lang: "python" | "go" | "js" | "sql",
): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  const keywords =
    lang === "python"
      ? PY_KEYWORDS
      : lang === "go"
        ? GO_KEYWORDS
        : lang === "js"
          ? JS_KEYWORDS
          : SQL_KEYWORDS;
  const literals =
    lang === "python"
      ? PY_LITERALS
      : lang === "go"
        ? GO_LITERALS
        : lang === "js"
          ? JS_LITERALS
          : SQL_LITERALS;
  const builtins =
    lang === "python"
      ? PY_BUILTINS
      : lang === "go"
        ? GO_BUILTINS
        : lang === "js"
          ? JS_BUILTINS
          : null;

  let i = 0;
  while (i < code.length) {
    const ch = code[i];
    const next = code[i + 1] ?? "";

    // Comments
    if ((lang === "python" && ch === "#") || (lang === "sql" && ch === "-" && next === "-") || ((lang === "go" || lang === "js") && ch === "/" && next === "/")) {
      const nl = code.indexOf("\n", i);
      const end = nl === -1 ? code.length : nl;
      pushToken(tokens, "comment", code.slice(i, end));
      i = end;
      continue;
    }
    if (lang === "js" && ch === "#" && (i === 0 || code[i - 1] === "\n")) {
      // mongosh / shell comments inside JS snippets
      const nl = code.indexOf("\n", i);
      const end = nl === -1 ? code.length : nl;
      pushToken(tokens, "comment", code.slice(i, end));
      i = end;
      continue;
    }
    if ((lang === "go" || lang === "js" || lang === "sql") && ch === "/" && next === "*") {
      const close = code.indexOf("*/", i + 2);
      const end = close === -1 ? code.length : close + 2;
      pushToken(tokens, "comment", code.slice(i, end));
      i = end;
      continue;
    }

    // psql meta-commands like \dt, \l
    if (lang === "sql" && ch === "\\" && (i === 0 || code[i - 1] === "\n")) {
      const m = code.slice(i).match(/^\\[A-Za-z0-9_+]+/);
      if (m) {
        pushToken(tokens, "key", m[0]);
        i += m[0].length;
        continue;
      }
    }

    // Python triple-quoted strings or f/r/b prefixed strings
    if (lang === "python" && (ch === "f" || ch === "r" || ch === "b" || ch === "u") && (next === '"' || next === "'")) {
      const end = readQuoted(code, i + 1, next, false);
      pushToken(tokens, "string", code.slice(i, end));
      i = end;
      continue;
    }
    if (lang === "python" && ((ch === '"' && code.startsWith('"""', i)) || (ch === "'" && code.startsWith("'''", i)))) {
      const delim = code.slice(i, i + 3);
      const close = code.indexOf(delim, i + 3);
      const end = close === -1 ? code.length : close + 3;
      pushToken(tokens, "string", code.slice(i, end));
      i = end;
      continue;
    }

    // Strings
    if (ch === '"' || ch === "'" || (ch === "`" && (lang === "go" || lang === "js"))) {
      const end = readQuoted(code, i, ch, ch === "`");
      pushToken(tokens, "string", code.slice(i, end));
      i = end;
      continue;
    }

    // Numbers
    if (ch >= "0" && ch <= "9" && (i === 0 || !/[A-Za-z0-9_$]/.test(code[i - 1]))) {
      const m = code.slice(i).match(/^(?:0x[0-9a-fA-F_]+|\d[\d_]*(?:\.\d[\d_]*)?(?:[eE][+-]?\d+)?)/);
      if (m) {
        pushToken(tokens, "number", m[0]);
        i += m[0].length;
        continue;
      }
    }

    // Identifiers / keywords / function calls
    if (/[A-Za-z_$]/.test(ch)) {
      const m = code.slice(i).match(/^[A-Za-z_$][A-Za-z0-9_$]*/);
      if (m) {
        const word = m[0];
        const lookup = lang === "sql" ? word.toUpperCase() : word;
        const after = code[i + word.length] ?? "";
        if (keywords.has(lookup)) {
          pushToken(tokens, "keyword", word);
        } else if (literals.has(lookup)) {
          pushToken(tokens, "literal", word);
        } else if (builtins?.has(word)) {
          pushToken(tokens, "fn", word);
        } else if (after === "(") {
          pushToken(tokens, "fn", word);
        } else if (lang === "sql" && word === "psql" && (i === 0 || code[i - 1] === "\n")) {
          pushToken(tokens, "fn", word);
        } else {
          pushToken(tokens, "plain", word);
        }
        i += word.length;
        continue;
      }
    }

    if ("{}[]().,;:".includes(ch)) {
      pushToken(tokens, "punct", ch);
      i++;
      continue;
    }

    pushToken(tokens, "plain", ch);
    i++;
  }
  return tokens;
}

function tokenizeShell(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  let i = 0;
  let atLineCommand = true;

  while (i < code.length) {
    const ch = code[i];
    if (ch === "\n") {
      pushToken(tokens, "plain", ch);
      atLineCommand = true;
      i++;
      continue;
    }
    if (ch === " " || ch === "\t") {
      pushToken(tokens, "plain", ch);
      i++;
      continue;
    }
    if (ch === "#" && (i === 0 || /\s/.test(code[i - 1]))) {
      const nl = code.indexOf("\n", i);
      const end = nl === -1 ? code.length : nl;
      pushToken(tokens, "comment", code.slice(i, end));
      i = end;
      continue;
    }
    if (ch === '"' || ch === "'") {
      const end = readQuoted(code, i, ch, true);
      pushToken(tokens, "string", code.slice(i, end));
      atLineCommand = false;
      i = end;
      continue;
    }
    if (ch === "$") {
      const m = code.slice(i).match(/^\$(?:\{[A-Za-z0-9_]+\}|[A-Za-z0-9_]+)/);
      if (m) {
        pushToken(tokens, "literal", m[0]);
        atLineCommand = false;
        i += m[0].length;
        continue;
      }
    }
    // URLs
    const urlMatch = code.slice(i).match(/^(?:https?|wss?|postgres(?:ql)?|redis|mongodb|amqp|nats|mqtt|smtp):\/\/[^\s"'`\\]+/);
    if (urlMatch) {
      pushToken(tokens, "string", urlMatch[0]);
      atLineCommand = false;
      i += urlMatch[0].length;
      continue;
    }
    // Flags like --format or -X
    if (ch === "-" && (i === 0 || /\s/.test(code[i - 1]))) {
      const m = code.slice(i).match(/^--?[A-Za-z0-9][A-Za-z0-9_-]*/);
      if (m) {
        pushToken(tokens, "key", m[0]);
        atLineCommand = false;
        i += m[0].length;
        continue;
      }
    }
    // Operators & line continuations
    if (ch === "|" || ch === "&" || ch === ">" || ch === "\\" || ch === ";") {
      pushToken(tokens, "punct", ch);
      if (ch === "|" || ch === ";") atLineCommand = true;
      i++;
      continue;
    }
    // Bare words
    const wordMatch = code.slice(i).match(/^[^\s"'`\\|&>;]+/);
    if (wordMatch) {
      const word = wordMatch[0];
      if (atLineCommand && SHELL_COMMANDS.has(word.toLowerCase())) {
        pushToken(tokens, "fn", word);
      } else if (/^(GET|POST|PUT|DELETE|PATCH|HEAD|SET|HSET|LPUSH|ZADD|PING|INFO|PUBLISH|SUBSCRIBE)$/i.test(word)) {
        pushToken(tokens, "keyword", word);
      } else if (/^\d+(?:\.\d+)?$/.test(word)) {
        pushToken(tokens, "number", word);
      } else {
        pushToken(tokens, "plain", word);
      }
      atLineCommand = false;
      i += word.length;
      continue;
    }
    pushToken(tokens, "plain", ch);
    i++;
  }
  return tokens;
}

export function highlightCode(code: string, lang: CodeLanguage): SyntaxToken[] {
  if (!code || lang === "plain" || code.length > MAX_HIGHLIGHT_CHARS) {
    return [{ kind: "plain", text: code }];
  }
  if (lang === "json") return tokenizeJson(code);
  if (lang === "yaml") return tokenizeYaml(code);
  if (lang === "properties") return tokenizeProperties(code);
  if (lang === "toml") return tokenizeToml(code);
  if (lang === "xml" || lang === "html") return tokenizeXml(code);
  if (lang === "shell") return tokenizeShell(code);
  return tokenizeCode(code, lang);
}
