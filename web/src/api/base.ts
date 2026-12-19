// The console can be mounted under a reverse proxy without changing service URLs.
const prefix = document.querySelector<HTMLMetaElement>('meta[name="midbox-base"]')?.content.replace(/\/$/, "") ?? "";
const base = prefix.length <= 256 && /^(?:\/[\w-][\w.-]*)+$/.test(prefix) ? prefix : "";

export const consoleUrl = (path: string) => base + path;

export function consolePathname(): string {
  const path = window.location.pathname;
  return path === base || path.startsWith(base + "/") ? path.slice(base.length) : path;
}
