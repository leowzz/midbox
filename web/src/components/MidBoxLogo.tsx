interface MidBoxLogoProps {
  size?: number;
  className?: string;
}

/**
 * MidBox geometric folded-ribbon monogram icon.
 * Automatically adapts to light/dark themes via CSS accent tokens.
 */
export function MidBoxLogo({ size = 24, className = "" }: MidBoxLogoProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      aria-hidden="true"
      className={`shrink-0 block ${className}`}
    >
      <rect x="2" y="2" width="60" height="60" rx="15" fill="var(--accent)" />
      <path
        d="M13.5 48.5V19C13.5 17.07 15.07 15.5 17 15.5H21.8C22.88 15.5 23.9 16 24.56 16.85L32 26.3L26.8 32.8L22.3 27V48.5H13.5Z"
        fill="var(--accent-fg)"
      />
      <path
        d="M50.5 48.5V19C50.5 17.07 48.93 15.5 47 15.5H42.2C41.12 15.5 40.1 16 39.44 16.85L26.8 32.8L31.3 38.5C31.66 38.95 32.34 38.95 32.7 38.5L41.7 27V48.5H50.5Z"
        fill="var(--accent-fg)"
        fillOpacity={0.76}
      />
    </svg>
  );
}
