import { useCallback, useEffect, useState } from "react";
import { consolePathname, consoleUrl } from "@/api/base";

const retryExample = "/services/webhook/examples/notification-retry";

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
  // Keep existing bookmarks and links from previous releases. A malformed pin
  // must stay invalid instead of silently following the active workspace.
  if (rawPath === retryExample || rawPath === "/scenarios" ||
      (rawPath === "/services/webhook" && tab === "examples")) {
    return {
      view: "scenarios",
      project: params.getAll("project").length > 1 ? "" : params.get("project") ?? undefined,
      fromWebhook: params.get("from") === "webhook",
    };
  }
  const svcMatch = rawPath.match(/^\/services\/([^/]+)$/);
  if (svcMatch) {
    try {
      const view = decodeURIComponent(svcMatch[1]);
      if (view === "scenarios") return { view: "overview" };
      return { view, tab };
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
  if (route.view === "scenarios") {
    const query = new URLSearchParams();
    if (route.project !== undefined) query.set("project", route.project);
    if (route.fromWebhook) query.set("from", "webhook");
    return query.size ? retryExample + "?" + query : retryExample;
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

// Unpinning changes the workspace, not the origin of the example.
export function unpinExample(current: RouteState): RouteState {
  return { view: "scenarios", fromWebhook: current.fromWebhook };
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
    if (nextView === "webhook" && tab === "examples") {
      nextView = "scenarios";
      tab = undefined;
    }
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

  const followActivatedProject = useCallback(() => {
    const current = parseRouteFromLocation();
    if (current.view === "scenarios" && current.project !== undefined) {
      writeRoute(unpinExample(current), true);
    }
  }, [writeRoute]);

  return { route, navigate, openView, followActivatedProject };
}
