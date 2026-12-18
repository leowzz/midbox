import {
  useEffect,
  useRef,
  useState,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
} from "react";

const SIDEBAR_WIDTH_KEY = "midbox.sidebar.width";
export const DEFAULT_SIDEBAR_WIDTH = 228;
export const MIN_SIDEBAR_WIDTH = 196;
export const MAX_SIDEBAR_WIDTH = 360;

function clampSidebarWidth(width: number): number {
  const viewportMax =
    typeof window !== "undefined"
      ? Math.max(MIN_SIDEBAR_WIDTH, Math.floor(window.innerWidth * 0.45))
      : MAX_SIDEBAR_WIDTH;
  const upper = Math.min(MAX_SIDEBAR_WIDTH, viewportMax);
  return Math.round(Math.min(upper, Math.max(MIN_SIDEBAR_WIDTH, width)));
}

function readSidebarWidth(): number {
  try {
    const raw = localStorage.getItem(SIDEBAR_WIDTH_KEY);
    if (!raw) return DEFAULT_SIDEBAR_WIDTH;
    const parsed = Number(raw);
    return Number.isFinite(parsed) ? clampSidebarWidth(parsed) : DEFAULT_SIDEBAR_WIDTH;
  } catch {
    return DEFAULT_SIDEBAR_WIDTH;
  }
}

function saveSidebarWidth(width: number): void {
  try {
    localStorage.setItem(SIDEBAR_WIDTH_KEY, String(width));
  } catch {
    // ignore storage quota errors
  }
}

export function useSidebarResize(collapsed: boolean) {
  const [sidebarWidth, setSidebarWidth] = useState<number>(readSidebarWidth);
  const [isResizing, setIsResizing] = useState(false);
  const stopResizeRef = useRef<(() => void) | null>(null);

  useEffect(() => {
    if (collapsed) stopResizeRef.current?.();
  }, [collapsed]);

  useEffect(() => {
    const onWindowResize = () => {
      setSidebarWidth((prev) => clampSidebarWidth(prev));
    };
    window.addEventListener("resize", onWindowResize);
    return () => {
      window.removeEventListener("resize", onWindowResize);
      stopResizeRef.current?.();
    };
  }, []);

  const startResize = (e: ReactPointerEvent<HTMLDivElement>) => {
    if (e.button !== 0) return;
    e.preventDefault();
    stopResizeRef.current?.();

    const startX = e.clientX;
    const startW = sidebarWidth;
    let latestWidth = startW;
    const prevSelect = document.body.style.userSelect;
    const prevCursor = document.body.style.cursor;
    document.body.style.userSelect = "none";
    document.body.style.cursor = "col-resize";
    setIsResizing(true);

    const onMove = (ev: PointerEvent) => {
      latestWidth = clampSidebarWidth(startW + (ev.clientX - startX));
      setSidebarWidth(latestWidth);
    };

    const cleanup = () => {
      document.body.style.userSelect = prevSelect;
      document.body.style.cursor = prevCursor;
      setIsResizing(false);
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onUp);
      stopResizeRef.current = null;
    };

    const onUp = () => {
      cleanup();
      saveSidebarWidth(latestWidth);
    };

    stopResizeRef.current = cleanup;
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onUp);
  };

  const resetSidebarWidth = () => {
    const next = clampSidebarWidth(DEFAULT_SIDEBAR_WIDTH);
    setSidebarWidth(next);
    saveSidebarWidth(next);
  };

  const handleResizeKeyDown = (e: ReactKeyboardEvent<HTMLDivElement>) => {
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      e.preventDefault();
      const delta = e.key === "ArrowRight" ? 12 : -12;
      const next = clampSidebarWidth(sidebarWidth + delta);
      setSidebarWidth(next);
      saveSidebarWidth(next);
    } else if (e.key === "Home" || e.key === "Enter") {
      e.preventDefault();
      resetSidebarWidth();
    }
  };

  return {
    sidebarWidth,
    isResizing,
    startResize,
    resetSidebarWidth,
    handleResizeKeyDown,
  };
}
