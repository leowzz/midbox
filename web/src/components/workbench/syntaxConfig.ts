import type { SyntaxToken, SyntaxTokenKind } from "./syntaxHighlight";

function pushTok(tokens: SyntaxToken[], kind: SyntaxTokenKind, text: string) {
  if (!text) return;
  const last = tokens[tokens.length - 1];
  if (last && last.kind === kind) {
    last.text += text;
    return;
  }
  tokens.push({ kind, text });
}

function tokenizeScalarValue(tokens: SyntaxToken[], raw: string, commentPrefix = "#") {
  let i = 0;
  while (i < raw.length) {
    const ch = raw[i];
    if (ch === " " || ch === "\t") {
      pushTok(tokens, "plain", ch);
      i++;
      continue;
    }
    if (commentPrefix && raw.startsWith(commentPrefix, i) && (i === 0 || /\s/.test(raw[i - 1]))) {
      pushTok(tokens, "comment", raw.slice(i));
      return;
    }
    if (ch === '"' || ch === "'") {
      let end = i + 1;
      while (end < raw.length) {
        if (raw[end] === "\\" && ch === '"') {
          end += 2;
          continue;
        }
        if (raw[end] === ch) {
          end++;
          break;
        }
        end++;
      }
      pushTok(tokens, "string", raw.slice(i, end));
      i = end;
      continue;
    }
    if ("{}[],".includes(ch)) {
      pushTok(tokens, "punct", ch);
      i++;
      continue;
    }
    const rest = raw.slice(i);
    const numMatch = rest.match(/^-?(?:0x[0-9a-fA-F_]+|\d[\d_]*(?:\.\d[\d_]*)?(?:[eE][+-]?\d+)?)(?=[\s,\]}#]|$)/);
    if (numMatch) {
      pushTok(tokens, "number", numMatch[0]);
      i += numMatch[0].length;
      continue;
    }
    const litMatch = rest.match(/^(?:true|false|null|yes|no|on|off|~)(?=[\s,\]}#]|$)/i);
    if (litMatch) {
      pushTok(tokens, "literal", litMatch[0]);
      i += litMatch[0].length;
      continue;
    }
    const wordMatch = rest.match(/^[^\s,\]}#"'\\]+/);
    if (wordMatch) {
      pushTok(tokens, "string", wordMatch[0]);
      i += wordMatch[0].length;
      continue;
    }
    pushTok(tokens, "plain", ch);
    i++;
  }
}

export function tokenizeYaml(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  const lines = code.split("\n");
  for (let li = 0; li < lines.length; li++) {
    const line = lines[li];
    if (li > 0) pushTok(tokens, "plain", "\n");
    if (!line) continue;

    const trimmed = line.trimStart();
    const indentLen = line.length - trimmed.length;
    if (indentLen > 0) pushTok(tokens, "plain", line.slice(0, indentLen));

    if (trimmed.startsWith("#")) {
      pushTok(tokens, "comment", trimmed);
      continue;
    }
    if (trimmed === "---" || trimmed === "...") {
      pushTok(tokens, "keyword", trimmed);
      continue;
    }

    let body = trimmed;
    if (body.startsWith("- ") || body === "-") {
      pushTok(tokens, "punct", "-");
      body = body.slice(1);
      if (body.startsWith(" ")) {
        pushTok(tokens, "plain", " ");
        body = body.slice(1);
      }
    }

    // Match YAML mapping key: `key:` or `"key":`
    const keyMatch = body.match(/^((?:"[^"]*"|'[^']*'|[^:#\n]+?))(\s*:\s*)(.*)$/);
    if (keyMatch && !body.startsWith("http://") && !body.startsWith("https://")) {
      pushTok(tokens, "key", keyMatch[1]);
      pushTok(tokens, "punct", keyMatch[2]);
      const val = keyMatch[3];
      if (val === "|" || val === ">" || val === "|-" || val === ">-") {
        pushTok(tokens, "keyword", val);
      } else if (val) {
        tokenizeScalarValue(tokens, val, "#");
      }
    } else if (body) {
      tokenizeScalarValue(tokens, body, "#");
    }
  }
  return tokens;
}

export function tokenizeProperties(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  const lines = code.split("\n");
  for (let li = 0; li < lines.length; li++) {
    const line = lines[li];
    if (li > 0) pushTok(tokens, "plain", "\n");
    if (!line) continue;

    const trimmed = line.trimStart();
    const indentLen = line.length - trimmed.length;
    if (indentLen > 0) pushTok(tokens, "plain", line.slice(0, indentLen));

    if (trimmed.startsWith("#") || trimmed.startsWith("!")) {
      pushTok(tokens, "comment", trimmed);
      continue;
    }
    const kvMatch = trimmed.match(/^([^=:\s][^=:]*?)(\s*[=:]\s*)(.*)$/);
    if (kvMatch) {
      pushTok(tokens, "key", kvMatch[1]);
      pushTok(tokens, "punct", kvMatch[2]);
      const val = kvMatch[3];
      if (/^(?:true|false|null)$/i.test(val.trim())) {
        pushTok(tokens, "literal", val);
      } else if (/^-?\d+(?:\.\d+)?$/.test(val.trim())) {
        pushTok(tokens, "number", val);
      } else {
        pushTok(tokens, "string", val);
      }
    } else {
      pushTok(tokens, "plain", trimmed);
    }
  }
  return tokens;
}

export function tokenizeToml(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  const lines = code.split("\n");
  for (let li = 0; li < lines.length; li++) {
    const line = lines[li];
    if (li > 0) pushTok(tokens, "plain", "\n");
    if (!line) continue;

    const trimmed = line.trimStart();
    const indentLen = line.length - trimmed.length;
    if (indentLen > 0) pushTok(tokens, "plain", line.slice(0, indentLen));

    if (trimmed.startsWith("#")) {
      pushTok(tokens, "comment", trimmed);
      continue;
    }
    const secMatch = trimmed.match(/^(\[\[?[^\]]+\]\]?)(.*)$/);
    if (secMatch) {
      pushTok(tokens, "keyword", secMatch[1]);
      if (secMatch[2]) tokenizeScalarValue(tokens, secMatch[2], "#");
      continue;
    }
    const kvMatch = trimmed.match(/^([A-Za-z0-9_.\-"']+)(\s*=\s*)(.*)$/);
    if (kvMatch) {
      pushTok(tokens, "key", kvMatch[1]);
      pushTok(tokens, "punct", kvMatch[2]);
      tokenizeScalarValue(tokens, kvMatch[3], "#");
    } else {
      tokenizeScalarValue(tokens, trimmed, "#");
    }
  }
  return tokens;
}

export function tokenizeXml(code: string): SyntaxToken[] {
  const tokens: SyntaxToken[] = [];
  let i = 0;
  while (i < code.length) {
    if (code.startsWith("<!--", i)) {
      const close = code.indexOf("-->", i + 4);
      const end = close === -1 ? code.length : close + 3;
      pushTok(tokens, "comment", code.slice(i, end));
      i = end;
      continue;
    }
    if (code.startsWith("<?", i) || code.startsWith("<!", i)) {
      const close = code.indexOf(">", i + 2);
      const end = close === -1 ? code.length : close + 1;
      pushTok(tokens, "literal", code.slice(i, end));
      i = end;
      continue;
    }
    if (code[i] === "<") {
      const close = code.indexOf(">", i + 1);
      const end = close === -1 ? code.length : close + 1;
      const tag = code.slice(i, end);
      tokenizeXmlTag(tokens, tag);
      i = end;
      continue;
    }
    const nextTag = code.indexOf("<", i);
    const end = nextTag === -1 ? code.length : nextTag;
    pushTok(tokens, "plain", code.slice(i, end));
    i = end;
  }
  return tokens;
}

function tokenizeXmlTag(tokens: SyntaxToken[], tag: string) {
  let i = 0;
  if (tag.startsWith("</")) {
    pushTok(tokens, "punct", "</");
    i = 2;
  } else {
    pushTok(tokens, "punct", "<");
    i = 1;
  }
  const nameMatch = tag.slice(i).match(/^[A-Za-z_][A-Za-z0-9_.:-]*/);
  if (nameMatch) {
    pushTok(tokens, "keyword", nameMatch[0]);
    i += nameMatch[0].length;
  }
  while (i < tag.length) {
    if (tag.startsWith("/>", i)) {
      pushTok(tokens, "punct", "/>");
      return;
    }
    if (tag[i] === ">") {
      pushTok(tokens, "punct", ">");
      return;
    }
    if (/\s/.test(tag[i])) {
      pushTok(tokens, "plain", tag[i]);
      i++;
      continue;
    }
    if (tag[i] === "=") {
      pushTok(tokens, "punct", "=");
      i++;
      continue;
    }
    if (tag[i] === '"' || tag[i] === "'") {
      const q = tag[i];
      let end = i + 1;
      while (end < tag.length && tag[end] !== q) end++;
      if (end < tag.length) end++;
      pushTok(tokens, "string", tag.slice(i, end));
      i = end;
      continue;
    }
    const attrMatch = tag.slice(i).match(/^[A-Za-z_:][A-Za-z0-9_.:-]*/);
    if (attrMatch) {
      pushTok(tokens, "key", attrMatch[0]);
      i += attrMatch[0].length;
      continue;
    }
    pushTok(tokens, "plain", tag[i]);
    i++;
  }
}
