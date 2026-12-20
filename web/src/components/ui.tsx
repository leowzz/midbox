import { useEffect, useRef, type ButtonHTMLAttributes, type ReactNode } from "react";
import { Check, Copy, X } from "lucide-react";
import { useI18n } from "@/i18n";

type ButtonVariant = "default" | "primary" | "danger" | "subtle";
type ButtonSize = "md" | "sm" | "xs";

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: ButtonVariant;
  size?: ButtonSize;
}

const variantClasses: Record<ButtonVariant, string> = {
  default:
    "bg-surface text-ink border border-line shadow-xs hover:bg-hover hover:border-line-strong",
  primary:
    "bg-accent text-accent-fg border border-accent shadow-xs hover:bg-accent-hover hover:border-accent-hover",
  danger: "bg-err-soft text-err border border-transparent hover:bg-err-soft-hover",
  subtle:
    "bg-transparent text-muted border border-transparent hover:bg-hover hover:text-ink hover:border-line",
};

const sizeClasses: Record<ButtonSize, string> = {
  md: "h-8 px-3 text-[12.5px] rounded-[7px]",
  sm: "h-7 px-2.5 text-[12px] rounded-[6px]",
  xs: "h-6 px-2 text-[11.5px] rounded-[5px]",
};

export function Button({
  variant = "default",
  size = "md",
  className = "",
  type = "button",
  ...props
}: ButtonProps) {
  return (
    <button
      type={type}
      className={`inline-flex items-center justify-center gap-1.5 font-medium whitespace-nowrap cursor-pointer transition-colors disabled:opacity-50 disabled:cursor-not-allowed ${variantClasses[variant]} ${sizeClasses[size]} ${className}`}
      {...props}
    />
  );
}

interface IconButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  subtle?: boolean;
  active?: boolean;
}

export function IconButton({
  subtle = false,
  active = false,
  className = "",
  type = "button",
  ...props
}: IconButtonProps) {
  const tone = active
    ? "bg-hover text-ink border border-line"
    : subtle
      ? "bg-transparent text-muted border border-transparent hover:bg-hover hover:text-ink hover:border-line"
      : "bg-surface text-muted border border-line shadow-xs hover:bg-hover hover:text-ink hover:border-line-strong";
  const box = subtle ? "w-7 h-7" : "w-[31px] h-[31px]";
  return (
    <button
      type={type}
      className={`inline-grid place-items-center shrink-0 rounded-[7px] cursor-pointer transition-colors disabled:opacity-50 disabled:cursor-not-allowed ${box} ${tone} ${className}`}
      {...props}
    />
  );
}

export function Kbd({ children, className = "" }: { children: ReactNode; className?: string }) {
  return (
    <kbd
      className={`inline-flex items-center font-mono text-[10px] leading-none px-1.5 py-[3px] rounded-[5px] bg-subtle border border-line text-faint shrink-0 ${className}`}
    >
      {children}
    </kbd>
  );
}

export function EngineDot({ colorVar, size = 7 }: { colorVar: string; size?: number }) {
  return (
    <span
      className="inline-block rounded-full shrink-0"
      style={{ width: size, height: size, backgroundColor: colorVar }}
    />
  );
}

export function StatusDot({ state }: { state: string }) {
  const cls =
    state === "running"
      ? "bg-ok-dot shadow-[0_0_0_3px_var(--green-soft)]"
      : state === "starting"
        ? "bg-warn shadow-[0_0_0_3px_var(--amber-soft)] animate-pulse"
        : state === "error"
          ? "bg-err shadow-[0_0_0_3px_var(--red-soft)]"
          : "bg-line-strong";
  return <span className={`inline-block w-[7px] h-[7px] rounded-full shrink-0 ${cls}`} />;
}

export function StatusPill({
  state,
  label,
}: {
  state: "running" | "stopped" | "starting" | "error" | "neutral";
  label?: string;
}) {
  const { statusLabel } = useI18n();
  const pillStyle =
    state === "running"
      ? "bg-ok-soft text-ok border-transparent"
      : state === "starting"
        ? "bg-warn-soft text-warn border-transparent"
        : state === "error"
          ? "bg-err-soft text-err border-transparent"
          : "bg-subtle text-muted border-line";
  const dotStyle =
    state === "running"
      ? "bg-ok-dot"
      : state === "starting"
        ? "bg-warn animate-pulse"
        : state === "error"
          ? "bg-err"
          : "bg-faint";

  return (
    <span
      className={`inline-flex items-center gap-1.5 text-[11.5px] font-medium px-2.5 py-[3px] rounded-full border capitalize whitespace-nowrap ${pillStyle}`}
    >
      <span className={`w-1.5 h-1.5 rounded-full ${dotStyle}`} />
      {label ?? statusLabel(state)}
    </span>
  );
}

export function AddrChip({
  addr,
  onCopy,
}: {
  addr: string;
  onCopy: (text: string) => void;
}) {
  const { t } = useI18n();
  return (
    <button
      type="button"
      onClick={() => onCopy(addr)}
      title={t("common.copyAddr", { addr })}
      className="inline-flex max-w-full min-w-0 items-center gap-1.5 px-2.5 py-1 rounded-[6px] bg-code border border-line text-muted text-[12px] font-mono tnum cursor-pointer transition-colors hover:text-ink hover:border-line-strong hover:bg-surface whitespace-nowrap"
    >
      <span className="truncate">{addr}</span>
      <Copy className="w-3 h-3 opacity-80 shrink-0" />
    </button>
  );
}

export interface SegmentedTabItem {
  id: string;
  label: string;
  badge?: string | number;
}

export function SegmentedTabs({
  items,
  value,
  onChange,
  className = "",
}: {
  items: SegmentedTabItem[];
  value: string;
  onChange: (id: string) => void;
  className?: string;
}) {
  const strip = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const el = strip.current;
    const selected = el?.querySelector<HTMLButtonElement>('[aria-selected="true"]');
    if (el && selected && el.scrollWidth > el.clientWidth) {
      const delta = selected.getBoundingClientRect().left - el.getBoundingClientRect().left;
      if (delta < 0 || delta + selected.offsetWidth > el.clientWidth) {
        el.scrollLeft += delta - (el.clientWidth - selected.offsetWidth) / 2;
      }
    }
  }, [value]);
  return (
    <div
      ref={strip}
      role="tablist"
      className={`inline-flex items-center gap-0.5 p-[3px] rounded-[8px] bg-sidebar border border-line max-w-full overflow-x-auto ${className}`}
    >
      {items.map((item) => {
        const active = item.id === value;
        return (
          <button
            key={item.id}
            role="tab"
            type="button"
            aria-selected={active}
            tabIndex={active ? 0 : -1}
            onKeyDown={(event) => {
              const arrow = event.key === "ArrowRight" ? 1 : event.key === "ArrowLeft" ? -1 : 0;
              if (!arrow && event.key !== "Home" && event.key !== "End") return;
              event.preventDefault();
              const index = event.key === "Home" ? 0 : event.key === "End" ? items.length - 1
                : (items.indexOf(item) + arrow + items.length) % items.length;
              strip.current?.querySelectorAll<HTMLButtonElement>('[role="tab"]')[index]?.focus();
            }}
            onClick={() => onChange(item.id)}
            className={`inline-flex items-center gap-1.5 h-[26px] px-2.5 rounded-[6px] text-[12px] whitespace-nowrap shrink-0 cursor-pointer transition-all ${
              active
                ? "bg-surface text-ink font-semibold shadow-xs"
                : "bg-transparent text-muted font-medium hover:text-ink"
            }`}
          >
            <span>{item.label}</span>
            {item.badge !== undefined && (
              <span
                className={`text-[10px] font-mono tnum px-1.5 py-[1px] rounded-full ${
                  active ? "bg-subtle text-muted" : "bg-surface/60 text-faint"
                }`}
              >
                {item.badge}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}

export function EmptyState({
  title,
  description,
  action,
  icon,
}: {
  title: string;
  description?: string;
  action?: ReactNode;
  icon?: ReactNode;
}) {
  return (
    <div className="flex flex-col items-center justify-center text-center px-6 py-10 gap-2.5">
      {icon && (
        <div className="w-9 h-9 rounded-[10px] bg-subtle border border-line grid place-items-center text-muted">
          {icon}
        </div>
      )}
      <div className="text-[13.5px] font-semibold text-ink">{title}</div>
      {description && (
        <p className="m-0 max-w-[360px] text-[12.5px] text-muted leading-relaxed">{description}</p>
      )}
      {action && <div className="mt-1.5 flex items-center gap-2">{action}</div>}
    </div>
  );
}

export function Modal({
  open,
  title,
  label,
  onClose,
  children,
  maxWidth = "max-w-[450px]",
}: {
  open: boolean;
  title?: string;
  label?: string;
  onClose: () => void;
  children: ReactNode;
  maxWidth?: string;
}) {
  const { t } = useI18n();
  useEffect(() => {
    if (!open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.stopPropagation();
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown, true);
    return () => window.removeEventListener("keydown", onKeyDown, true);
  }, [open, onClose]);

  if (!open) return null;
  return (
    <div
      className="fixed inset-0 z-[55] grid place-items-center p-4 backdrop-blur-[3px]"
      style={{ background: "var(--backdrop)" }}
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-label={label ?? title}
        data-overlay-layer="modal"
        className={`w-full min-w-0 ${maxWidth} bg-surface border border-line-strong rounded-[14px] shadow-modal overflow-hidden`}
      >
        {title && (
          <div className="flex items-center justify-between px-[18px] py-3.5 border-b border-line">
            <h2 className="m-0 text-[15px] font-semibold tracking-[-0.015em]">{title}</h2>
            <IconButton subtle onClick={onClose} aria-label={t("common.close")}>
              <X className="w-4 h-4" />
            </IconButton>
          </div>
        )}
        {children}
      </div>
    </div>
  );
}

type DrawerSize = "sm" | "md" | "lg";

const drawerSizeClasses: Record<DrawerSize, string> = {
  sm: "max-w-[380px]",
  md: "max-w-[460px]",
  lg: "max-w-[560px]",
};

export function SlideDrawer({
  open,
  title,
  subtitle,
  headerActions,
  footer,
  size = "md",
  onClose,
  children,
}: {
  open: boolean;
  title: string;
  subtitle?: string;
  headerActions?: ReactNode;
  footer?: ReactNode;
  size?: DrawerSize;
  onClose: () => void;
  children: ReactNode;
}) {
  const { t } = useI18n();
  useEffect(() => {
    if (!open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.stopPropagation();
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown, true);
    return () => window.removeEventListener("keydown", onKeyDown, true);
  }, [open, onClose]);

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex justify-end backdrop-blur-[2px]"
      style={{ background: "var(--backdrop)" }}
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <aside
        role="dialog"
        aria-modal="true"
        aria-label={title}
        className={`drawer-enter w-full ${drawerSizeClasses[size]} h-full bg-surface border-l border-line-strong shadow-drawer flex flex-col min-h-0`}
      >
        <div className="flex items-start justify-between gap-3 px-5 py-3.5 border-b border-line bg-subtle shrink-0">
          <div className="min-w-0">
            <h2 className="m-0 text-[15px] font-semibold tracking-[-0.015em] text-ink truncate">
              {title}
            </h2>
            {subtitle && (
              <div className="text-[11.5px] font-mono text-muted truncate mt-0.5">{subtitle}</div>
            )}
          </div>
          <div className="flex items-center gap-1.5 shrink-0">
            {headerActions}
            <IconButton
              subtle
              onClick={onClose}
              aria-label={t("common.closeDrawer")}
              title={t("common.closeEsc")}
            >
              <X className="w-4 h-4" />
            </IconButton>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto min-h-0 px-5 py-4">{children}</div>

        {footer && (
          <div className="px-5 py-3 border-t border-line bg-subtle flex items-center justify-end gap-2 shrink-0">
            {footer}
          </div>
        )}
      </aside>
    </div>
  );
}

export function Toast({ message, isError }: { message: string | null; isError: boolean }) {
  if (!message) return null;
  return (
    <div
      role="status"
      aria-live="polite"
      className={`fixed right-5 bottom-16 md:bottom-5 z-[60] max-w-[min(420px,calc(100vw-2.5rem))] px-3.5 py-2.5 rounded-[8px] shadow-md text-[12.5px] font-medium inline-flex items-center gap-2 ${
        isError ? "bg-err text-white" : "bg-accent text-accent-fg"
      }`}
    >
      {!isError && <Check className="w-3.5 h-3.5 shrink-0 opacity-90" />}
      <span className={isError ? "break-words leading-snug" : "truncate"}>{message}</span>
    </div>
  );
}
