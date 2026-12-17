import type { ButtonHTMLAttributes, ReactNode } from "react";
import { Copy, X } from "lucide-react";

type ButtonVariant = "default" | "primary" | "danger" | "subtle";
type ButtonSize = "md" | "sm";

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
}

export function IconButton({
  subtle = false,
  className = "",
  type = "button",
  ...props
}: IconButtonProps) {
  return (
    <button
      type={type}
      className={`inline-grid place-items-center shrink-0 rounded-[7px] cursor-pointer transition-colors ${
        subtle
          ? "w-7 h-7 bg-transparent text-muted border border-transparent hover:bg-hover hover:text-ink hover:border-line"
          : "w-[31px] h-[31px] bg-surface text-muted border border-line shadow-xs hover:bg-hover hover:text-ink hover:border-line-strong"
      } ${className}`}
      {...props}
    />
  );
}

export function StatusDot({ state }: { state: string }) {
  const cls =
    state === "running"
      ? "bg-ok-dot shadow-[0_0_0_3px_var(--green-soft)]"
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
  const pillStyle =
    state === "running"
      ? "bg-ok-soft text-ok border-transparent"
      : state === "error"
        ? "bg-err-soft text-err border-transparent"
        : "bg-subtle text-muted border-line";
  const dotStyle =
    state === "running" ? "bg-ok-dot" : state === "error" ? "bg-err" : "bg-faint";

  return (
    <span
      className={`inline-flex items-center gap-1.5 text-[11.5px] font-medium px-2.5 py-[3px] rounded-full border capitalize ${pillStyle}`}
    >
      <span className={`w-1.5 h-1.5 rounded-full ${dotStyle}`} />
      {label ?? state}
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
  return (
    <button
      type="button"
      onClick={() => onCopy(addr)}
      title="Copy address"
      className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-[6px] bg-code border border-line text-muted text-[12px] font-mono tnum cursor-pointer transition-colors hover:text-ink hover:border-line-strong hover:bg-surface"
    >
      <span>{addr}</span>
      <Copy className="w-3 h-3 opacity-80" />
    </button>
  );
}

export function Modal({
  open,
  title,
  onClose,
  children,
  maxWidth = "max-w-[450px]",
}: {
  open: boolean;
  title?: string;
  onClose: () => void;
  children: ReactNode;
  maxWidth?: string;
}) {
  if (!open) return null;
  return (
    <div
      className="fixed inset-0 z-50 grid place-items-center p-4 backdrop-blur-[3px]"
      style={{ background: "var(--backdrop)" }}
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div
        role="dialog"
        aria-modal="true"
        className={`w-full ${maxWidth} bg-surface border border-line-strong rounded-[14px] shadow-modal overflow-hidden`}
      >
        {title && (
          <div className="flex items-center justify-between px-[18px] py-3.5 border-b border-line">
            <h2 className="m-0 text-[15px] font-semibold tracking-[-0.015em]">{title}</h2>
            <IconButton subtle onClick={onClose} aria-label="Close">
              <X className="w-4 h-4" />
            </IconButton>
          </div>
        )}
        {children}
      </div>
    </div>
  );
}

export function Toast({ message, isError }: { message: string | null; isError: boolean }) {
  if (!message) return null;
  return (
    <div
      role="status"
      aria-live="polite"
      className={`fixed right-5 bottom-16 md:bottom-5 z-[60] px-3.5 py-2.5 rounded-[8px] shadow-md text-[12.5px] font-medium ${
        isError ? "bg-err text-white" : "bg-accent text-accent-fg"
      }`}
    >
      {message}
    </div>
  );
}
