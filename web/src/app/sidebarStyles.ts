export const navBtnCls = (active: boolean) =>
  `flex items-center justify-between gap-2 w-full px-2.5 py-[7px] rounded-[7px] text-[13px] font-medium cursor-pointer border transition-colors text-left ${
    active
      ? "bg-surface text-ink border-line shadow-xs font-semibold"
      : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
  }`;

export const svcBtnCls = (active: boolean) =>
  `flex items-center justify-between gap-1.5 w-full pl-2 pr-2.5 py-[6px] rounded-[6px] text-[12.5px] font-medium cursor-pointer border transition-colors text-left ${
    active
      ? "bg-surface text-ink border-line shadow-xs font-semibold"
      : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
  }`;

export const railBtnCls = (active: boolean) =>
  `relative w-9 h-9 rounded-[8px] grid place-items-center cursor-pointer border transition-colors ${
    active
      ? "bg-surface text-ink border-line shadow-xs"
      : "bg-transparent text-muted border-transparent hover:bg-hover hover:text-ink"
  }`;
