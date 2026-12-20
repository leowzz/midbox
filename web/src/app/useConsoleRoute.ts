import { useCallback, useEffect, useState } from "react";
import { consolePathname, consoleUrl } from "@/api/base";

interface RouteState {
  view: string;
  tab?: string;
}

export function parseRouteFromLocation(): RouteState {
  const rawPath = consolePathname().replace(/\/+$/, "") || "/";
  const params = new URLSearchParams(window.location.search);
  const tab = params.get("tab") || undefined;

  if (rawPath === "/" || rawPath === "/overview") {
    return { view: "overview" };
  }
  if (rawPath === "/dashboard") {
    return { view: "dashboard", tab };
  }
  if (rawPath === "/catalog") {
    return { view: "catalog" };
  }
  const svcMatch = rawPath.match(/^\/services\/([^/]+)$/);
  if (svcMatch) {
    try {
      return { view: decodeURIComponent(svcMatch[1]), tab };
    } catch {
      return { view: "overview" };
    }
  }
  return { view: "overview" };
}

export function formatRouteUrl(route: RouteState): string {
  return consoleUrl(routePath(route));
}

function routePath(route: RouteState): string {
  if (route.view === "overview") return "/";
  if (route.view === "dashboard") {
    return route.tab && route.tab !== "overview"
      ? `/dashboard?tab=${encodeURIComponent(route.tab)}`
      : "/dashboard";
  }
  if (route.view === "catalog") return "/catalog";
  const base = `/services/${encodeURIComponent(route.view)}`;
  if (route.tab) {
    return `${base}?tab=${encodeURIComponent(route.tab)}`;
  }
  return base;
}

export function useConsoleRoute() {
  const [route, setRoute] = useState<RouteState>(parseRouteFromLocation);
  const writeRoute = useCallback((next: RouteState, replace: boolean) => {
    const nextUrl = formatRouteUrl(next);
    const currentUrl = window.location.pathname + window.location.search;
    if (replace) {
      window.history.replaceState(next, "", nextUrl);
    } else if (nextUrl !== currentUrl) {
      window.history.pushState(next, "", nextUrl);
    }
    setRoute(next);
  }, []);

  const navigate = useCallback((nextView: string, tab?: string, replace = false) => {
    const next: RouteState =
      nextView === "overview" || nextView === "catalog"
        ? { view: nextView }
        : { view: nextView, tab };
    writeRoute(next, replace);
  }, [writeRoute]);

  const openView = useCallback(
    (nextView: string, tab?: string) => {
      navigate(nextView, tab, false);
    },
    [navigate],
  );

  // Sync browser Back / Forward (popstate) and ensure initial history entry carries state.
  useEffect(() => {
    const initial = parseRouteFromLocation();
    window.history.replaceState(initial, "", formatRouteUrl(initial));

    const onPopState = () => {
      setRoute(parseRouteFromLocation());
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  return { route, navigate, openView };
}
