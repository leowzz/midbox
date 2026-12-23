export type DiffLineKind = "same" | "add" | "del";

export interface DiffLine {
  kind: DiffLineKind;
  oldLine?: number;
  newLine?: number;
  text: string;
}

export interface LineDiffResult {
  lines: DiffLine[];
  added: number;
  removed: number;
  identical: boolean;
}

const MAX_LCS_CELLS = 250_000;

function splitLines(text: string): string[] {
  if (!text) return [];
  const norm = text.replace(/\r\n/g, "\n");
  const arr = norm.split("\n");
  // Avoid spurious trailing empty diff line when both end with newline
  if (arr.length > 0 && arr[arr.length - 1] === "") {
    arr.pop();
  }
  return arr;
}

/**
 * Lightweight zero-dependency line diff using common prefix/suffix trimming + LCS DP.
 */
export function computeLineDiff(oldText: string, newText: string): LineDiffResult {
  const a = splitLines(oldText);
  const b = splitLines(newText);

  let prefix = 0;
  while (prefix < a.length && prefix < b.length && a[prefix] === b[prefix]) {
    prefix++;
  }

  let suffix = 0;
  while (
    suffix < a.length - prefix &&
    suffix < b.length - prefix &&
    a[a.length - 1 - suffix] === b[b.length - 1 - suffix]
  ) {
    suffix++;
  }

  const out: DiffLine[] = [];
  for (let i = 0; i < prefix; i++) {
    out.push({ kind: "same", oldLine: i + 1, newLine: i + 1, text: a[i] });
  }

  const midA = a.slice(prefix, a.length - suffix);
  const midB = b.slice(prefix, b.length - suffix);
  let added = 0;
  let removed = 0;

  if (midA.length > 0 || midB.length > 0) {
    const m = midA.length;
    const n = midB.length;
    if (m * n <= MAX_LCS_CELLS) {
      // Standard LCS table on the trimmed middle slice
      const cols = n + 1;
      const dp = new Uint32Array((m + 1) * cols);
      for (let i = m - 1; i >= 0; i--) {
        for (let j = n - 1; j >= 0; j--) {
          if (midA[i] === midB[j]) {
            dp[i * cols + j] = dp[(i + 1) * cols + (j + 1)] + 1;
          } else {
            const down = dp[(i + 1) * cols + j];
            const right = dp[i * cols + (j + 1)];
            dp[i * cols + j] = down >= right ? down : right;
          }
        }
      }
      let i = 0;
      let j = 0;
      while (i < m && j < n) {
        if (midA[i] === midB[j]) {
          out.push({
            kind: "same",
            oldLine: prefix + i + 1,
            newLine: prefix + j + 1,
            text: midA[i],
          });
          i++;
          j++;
        } else if (dp[(i + 1) * cols + j] >= dp[i * cols + (j + 1)]) {
          out.push({ kind: "del", oldLine: prefix + i + 1, text: midA[i] });
          removed++;
          i++;
        } else {
          out.push({ kind: "add", newLine: prefix + j + 1, text: midB[j] });
          added++;
          j++;
        }
      }
      while (i < m) {
        out.push({ kind: "del", oldLine: prefix + i + 1, text: midA[i] });
        removed++;
        i++;
      }
      while (j < n) {
        out.push({ kind: "add", newLine: prefix + j + 1, text: midB[j] });
        added++;
        j++;
      }
    } else {
      // Linear fallback for very large files
      for (let i = 0; i < m; i++) {
        out.push({ kind: "del", oldLine: prefix + i + 1, text: midA[i] });
        removed++;
      }
      for (let j = 0; j < n; j++) {
        out.push({ kind: "add", newLine: prefix + j + 1, text: midB[j] });
        added++;
      }
    }
  }

  for (let k = 0; k < suffix; k++) {
    const ai = a.length - suffix + k;
    const bi = b.length - suffix + k;
    out.push({ kind: "same", oldLine: ai + 1, newLine: bi + 1, text: a[ai] });
  }

  return {
    lines: out,
    added,
    removed,
    identical: added === 0 && removed === 0,
  };
}
