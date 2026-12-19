import { useCallback, useEffect, useState } from "react";
import { consolePathname, consoleUrl } from "@/api/base";

interface RouteState {
  view: string;
  tab?: string;
  project?: string;
  fromWebhook?: boolean;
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
  if (rawPath === "/scenarios") {
    return {
      view: "scenarios",
      project: params.getAll("project").length > 1 ? "" : params.get("project") ?? undefined,
      fromWebhook: params.get("from") === "webhook",
    };
  }
  const svcMatch = rawPath.match(/^\/services\/([^/]+)$/);
  if (svcMatch) {
    return { view: decodeURIComponent(svcMatch[1]), tab };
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
  if (route.view === "scenarios") {
    const query = new URLSearchParams();
    if (route.project !== undefined) query.set("project", route.project);
    if (route.fromWebhook) query.set("from", "webhook");
    return query.size ? "/scenarios?" + query : "/scenarios";
  }
  const base = `/services/${encodeURIComponent(route.view)}`;
  if (route.tab) {
    return `${base}?tab=${encodeURIComponent(route.tab)}`;
  }
  return base;
}

export function webhookScenarioUrl(project: string) {
  return formatRouteUrl({ view: "scenarios", project, fromWebhook: true });
}

export function useConsoleRoute() {
  const [route, setRoute] = useState<RouteState>(parseRouteFromLocation);
  const navigate = useCallback((nextView: string, tab?: string, replace = false) => {
    const next: RouteState =
      nextView === "overview" || nextView === "catalog"
        ? { view: nextView }
        : { view: nextView, tab };
    const nextUrl = formatRouteUrl(next);
    const currentUrl = window.location.pathname + window.location.search;
    if (replace) {
      window.history.replaceState(next, "", nextUrl);
    } else if (nextUrl !== currentUrl) {
      window.history.pushState(next, "", nextUrl);
    }
    setRoute(next);
  }, []);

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

  const followActivatedProject = useCallback(() => {
    const current = parseRouteFromLocation();
    if (current.view === "scenarios" && current.project !== undefined) {
      navigate("scenarios", undefined, true);
    }
  }, [navigate]);

  return { route, navigate, openView, followActivatedProject };
}
