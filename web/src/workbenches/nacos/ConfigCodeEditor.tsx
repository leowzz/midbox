import { useMemo, useRef, type KeyboardEvent } from "react";
import { highlightCode, type CodeLanguage } from "@/components/workbench/syntaxHighlight";

export function configTypeToLanguage(cfgType: string): CodeLanguage {
  switch ((cfgType || "").toLowerCase()) {
    case "yaml":
    case "yml":
      return "yaml";
    case "json":
      return "json";
    case "properties":
    case "prop":
    case "env":
      return "properties";
    case "toml":
      return "toml";
    case "xml":
      return "xml";
    case "html":
    case "htm":
      return "html";
    default:
      return "plain";
  }
}

interface ConfigCodeEditorProps {
  value: string;
  format: string;
  placeholder?: string;
  minHeight?: string;
  onChange: (next: string) => void;
  onSaveShortcut?: () => void;
}

/**
 * Lightweight, zero-dependency syntax-highlighted config editor built with
 * a scroll-synchronized highlight <pre> layer behind a transparent <textarea>
 * plus a monospace line-number gutter.
 */
export function ConfigCodeEditor({
  value,
  format,
  placeholder,
  minHeight = "min-h-[300px]",
  onChange,
  onSaveShortcut,
}: ConfigCodeEditorProps) {
  const preRef = useRef<HTMLPreElement | null>(null);
  const gutterRef = useRef<HTMLDivElement | null>(null);
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);

  const lang = configTypeToLanguage(format);
  const tokens = useMemo(() => highlightCode(value, lang), [value, lang]);
  const lineCount = useMemo(() => Math.max(1, value.split("\n").length), [value]);

  const syncScroll = () => {
    const ta = textareaRef.current;
    if (!ta) return;
    if (preRef.current) {
      preRef.current.scrollTop = ta.scrollTop;
      preRef.current.scrollLeft = ta.scrollLeft;
    }
    if (gutterRef.current) {
      gutterRef.current.scrollTop = ta.scrollTop;
    }
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
      if (onSaveShortcut) {
        e.preventDefault();
        onSaveShortcut();
      }
      return;
    }
    if (e.key === "Tab") {
      e.preventDefault();
      const ta = e.currentTarget;
      const start = ta.selectionStart;
      const end = ta.selectionEnd;
      const next = value.slice(0, start) + "  " + value.slice(end);
      onChange(next);
      requestAnimationFrame(() => {
        ta.selectionStart = ta.selectionEnd = start + 2;
      });
    }
  };

  return (
    <div
      className={`flex flex-1 ${minHeight} w-full rounded-[8px] border border-line bg-code overflow-hidden focus-within:border-line-strong`}
    >
      {/* Line number gutter */}
      <div
        ref={gutterRef}
        aria-hidden="true"
        className="select-none overflow-hidden py-3 pb-6 px-2.5 text-right font-mono text-[11.5px] leading-[20px] text-faint bg-subtle/60 border-r border-line/70 tnum shrink-0 min-w-[40px]"
      >
        {Array.from({ length: lineCount }, (_, idx) => (
          <div key={idx}>{idx + 1}</div>
        ))}
      </div>

      {/* Synchronized highlight layer + interactive textarea */}
      <div className="relative flex-1 min-w-0 min-h-0 overflow-hidden">
        <pre
          ref={preRef}
          aria-hidden="true"
          className="code-editor-highlight pointer-events-none absolute inset-0 m-0 py-3 pb-6 px-3.5 font-mono text-[12.5px] leading-[20px] whitespace-pre overflow-hidden text-ink"
          style={{ tabSize: 2 }}
        >
          {value ? (
            lang === "plain" ? (
              value
            ) : (
              tokens.map((tok, idx) =>
                tok.kind === "plain" ? (
                  tok.text
                ) : (
                  <span key={idx} className={`syn-${tok.kind}`}>
                    {tok.text}
                  </span>
                ),
              )
            )
          ) : (
            <span className="text-faint">{placeholder || ""}</span>
          )}
          {"\n"}
        </pre>

        <textarea
          ref={textareaRef}
          value={value}
          onChange={(e) => onChange(e.target.value)}
          onScroll={syncScroll}
          onKeyDown={handleKeyDown}
          spellCheck={false}
          autoCapitalize="off"
          autoCorrect="off"
          wrap="off"
          className="relative z-10 w-full h-full m-0 py-3 px-3.5 resize-none border-0 bg-transparent font-mono text-[12.5px] leading-[20px] whitespace-pre overflow-auto text-transparent caret-ink focus:outline-none selection:bg-accent/20"
          style={{ tabSize: 2 }}
        />
      </div>
    </div>
  );
}
