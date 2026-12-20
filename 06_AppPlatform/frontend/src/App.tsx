import { Suspense, Component, useEffect, useState, type ComponentType, type ReactElement, type ReactNode } from "react";
import { Navigate, createBrowserRouter, RouterProvider, useLocation } from "react-router-dom";
import { AuthProvider } from "./contexts/AuthContext";
import { loadDashboard, loadLogin, loadSpec, pageImports } from "./pageImports";
import { Layout } from "./components/Layout";
import { RequireRole } from "./components/RequireRole";
import { DashboardRouteSkeleton } from "./components/DashboardRouteSkeleton";
import { LoadingSurface } from "./components/LoadingSurface";
import { SmartRouteGate } from "./components/SmartRouteGate";
import { CandidateEnvironmentBanner } from "./components/CandidateEnvironmentBanner";
import { isCandidatePreviewOrigin } from "./utils/candidateRuntime";
import { getOAuthRedirectTarget } from "./utils/oauthRedirect";

/** Consume OAuth token params before any provider mounts, avoiding aborted fetches. */
export function OAuthGate({ children }: { children: ReactNode }) {
  // This runs during render, BEFORE any child effects (SharedFilterScope etc.)
  // so we can redirect before those effects fire and get aborted.
  const params = new URLSearchParams(window.location.search);
  const urlToken = params.get("token");
  if (urlToken) {
    if (isCandidatePreviewOrigin(window.location)) {
      window.location.replace(getOAuthRedirectTarget(window.location, false));
      return null;
    }
    const urlUser = params.get("username") || "anonymous";
    const urlRole = params.get("role") || "viewer";
    const isNewUser = params.get("isNewUser") === "true";
    localStorage.setItem("jato_auth_token", urlToken);
    localStorage.setItem("jato_user_name", urlUser);
    localStorage.setItem("jato_user_role", urlRole);
    localStorage.removeItem("shared-filter-scope");
    const target = getOAuthRedirectTarget(window.location, isNewUser);
    // Sync redirect — aborts current render before any child effects run
    window.location.replace(target);
    return null;
  }
  return <>{children}</>;
}

type RouteModule = { default: ComponentType | typeof import("./contexts/SharedFilterScopeContext").SharedFilterScopeProvider };
type LoadRoute = () => Promise<RouteModule>;
const loadNotFound: LoadRoute = () => import("./pages/NotFoundPage").then(m => ({ default: m.NotFoundPage }));
const loadScope: LoadRoute = () => import("./contexts/SharedFilterScopeContext").then(m => ({ default: m.SharedFilterScopeProvider }));

class ChunkErrorBoundary extends Component<{ children: ReactNode }, { hasError: boolean }> {
  state = { hasError: false };
  static getDerivedStateFromError() { return { hasError: true }; }
  componentDidCatch(error: Error) {
    const msg = error?.message ?? "";
    if (/importing a module script|Failed to fetch dynamically imported module|error loading dynamically imported module/i.test(msg)) {
      window.location.reload();
    }
  }
  render() {
    if (this.state.hasError) {
      return (<div className="app-loading-shell"><LoadingSurface mode="overlay" label="Reloading page…" /></div>);
    }
    return this.props.children;
  }
}

// Use the existing route placeholder while importing. Suspending again after
// warmPage has finished delays mounting the page and its first data request.
function RouteContent({ load, fallback, children }: {
  load: LoadRoute;
  fallback: ReactElement;
  children?: ReactNode;
}): ReactElement {
  const [result, setResult] = useState<RouteModule | Error | null>(null);
  useEffect(() => {
    let current = true;
    void load().then(
      module => { if (current) setResult(module); },
      (error: unknown) => { if (current) setResult(error instanceof Error ? error : new Error(String(error))); },
    );
    return () => { current = false; };
  }, [load]);
  if (result instanceof Error) throw result;
  if (!result) return fallback;
  return <result.default>{children}</result.default>;
}

function withPageLoader(
  key: string,
  load: LoadRoute,
  fallback = <LoadingSurface mode="route" label="Opening page…" />,
  children?: ReactNode,
): ReactElement {
  return (
    <ChunkErrorBoundary>
      <Suspense fallback={fallback}>
        <RouteContent key={key} load={load} fallback={fallback}>{children}</RouteContent>
      </Suspense>
    </ChunkErrorBoundary>
  );
}

function withSharedFilterScope(key: string, load: LoadRoute, fallback = <DashboardRouteSkeleton />): ReactElement {
  // Keep the same filter provider when only the nested page changes.
  return withPageLoader("filters", loadScope, fallback, withPageLoader(key, load, fallback));
}

function RedirectPreserveSearch({ to }: { to: string }) {
  const location = useLocation();
  return <Navigate to={`${to}${location.search}${location.hash}`} replace />;
}

function getAppEntryScriptFromHtml(html: string): string | null {
  const match = html.match(/<script[^>]+src="([^"]*\/assets\/index-[^"]+\.js)"/i);
  return match?.[1] ?? null;
}

function getCurrentAppEntryScript(): string | null {
  const script = Array.from(document.scripts).find((item) =>
    item.src.includes("/assets/index-") && item.src.endsWith(".js"),
  );
  if (!script) return null;
  try {
    return new URL(script.src).pathname;
  } catch {
    return script.getAttribute("src");
  }
}

const APP_VERSION_INITIAL_CHECK_DELAY_MS = 45_000;
const APP_VERSION_IDLE_TIMEOUT_MS = 5_000;

type AppVersionWindow = Window & typeof globalThis & {
  requestIdleCallback?: (callback: () => void, options?: { timeout?: number }) => number;
  cancelIdleCallback?: (handle: number) => void;
};

function scheduleAppVersionCheck(callback: () => void): () => void {
  const appWindow = window as AppVersionWindow;
  let idleHandle: number | null = null;
  const delayHandle = window.setTimeout(() => {
    if (typeof appWindow.requestIdleCallback === "function") {
      idleHandle = appWindow.requestIdleCallback(callback, {
        timeout: APP_VERSION_IDLE_TIMEOUT_MS,
      });
      return;
    }
    callback();
  }, APP_VERSION_INITIAL_CHECK_DELAY_MS);

  return () => {
    window.clearTimeout(delayHandle);
    if (idleHandle !== null) appWindow.cancelIdleCallback?.(idleHandle);
  };
}

function AppVersionNotice() {
  const [latestEntryScript, setLatestEntryScript] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    let listenersAttached = false;
    const currentEntryScript = getCurrentAppEntryScript();
    if (!currentEntryScript) return undefined;

    const checkLatestEntry = async () => {
      try {
        const response = await fetch(`/?version-check=${Date.now()}`, {
          cache: "no-store",
          headers: { "Cache-Control": "no-cache" },
        });
        if (!response.ok) return;
        const html = await response.text();
        const nextEntryScript = getAppEntryScriptFromHtml(html);
        if (!cancelled && nextEntryScript && nextEntryScript !== currentEntryScript) {
          setLatestEntryScript(nextEntryScript);
        }
      } catch {
        // Version checks should never interrupt the active workspace.
      }
    };

    const handleFocus = () => {
      if (document.visibilityState === "hidden") return;
      void checkLatestEntry();
    };
    const attachFocusListeners = () => {
      if (listenersAttached) return;
      listenersAttached = true;
      window.addEventListener("focus", handleFocus);
      document.addEventListener("visibilitychange", handleFocus);
    };
    const cancelInitialCheck = scheduleAppVersionCheck(() => {
      void checkLatestEntry();
      attachFocusListeners();
    });
    const interval = window.setInterval(() => {
      void checkLatestEntry();
    }, 5 * 60 * 1000);

    return () => {
      cancelled = true;
      cancelInitialCheck();
      window.clearInterval(interval);
      if (listenersAttached) {
        window.removeEventListener("focus", handleFocus);
        document.removeEventListener("visibilitychange", handleFocus);
      }
    };
  }, []);

  if (!latestEntryScript) return null;

  return (
    <div
      style={{
        position: "fixed",
        left: 16,
        right: 16,
        bottom: 16,
        zIndex: 10000,
        display: "flex",
        alignItems: "center",
        justifyContent: "space-between",
        gap: 12,
        padding: "12px 14px",
        border: "1px solid #bfdbfe",
        background: "rgba(239,246,255,0.98)",
        boxShadow: "0 18px 45px rgba(15,23,42,0.18)",
        color: "#1e3a8a",
        fontSize: 13,
        fontWeight: 800,
      }}
      role="status"
    >
      <span>New app version is available. Refresh to avoid stale Chrome assets.</span>
      <button
        type="button"
        onClick={() => window.location.reload()}
        style={{
          border: "1px solid #2563eb",
          background: "#2563eb",
          color: "#ffffff",
          padding: "8px 12px",
          fontSize: 12,
          fontWeight: 900,
          letterSpacing: 1,
          textTransform: "uppercase",
          cursor: "pointer",
        }}
      >
        Refresh
      </button>
    </div>
  );
}

const dashboardRoute = withSharedFilterScope("dashboard", loadDashboard);
const specificationRoute = withSharedFilterScope("specification", loadSpec, (
  <DashboardRouteSkeleton
    chartKicker="03 / Specification Grid"
    chartTitle="Specification detail loading"
    heroKicker="01 / Specification Scope"
    title="Specification Page"
  />
));

const router = createBrowserRouter([
  { path: "/login", element: <AuthProvider>{withPageLoader("login", loadLogin)}</AuthProvider> },
  { path: "/", element: (<AuthProvider><OAuthGate><RequireRole><Layout /></RequireRole></OAuthGate></AuthProvider>), children: [
    { index: true, element: dashboardRoute },
    { path: "dashboard", element: dashboardRoute },
    ...Object.entries(pageImports).map(([path, load]) => ({ path, element: withPageLoader(path, load) })),
    { path: "data/spec-detail", element: specificationRoute },
    { path: "market-scan", element: <RedirectPreserveSearch to="/market/overview" /> },
    { path: "msrp", element: <RedirectPreserveSearch to="/product/current-msrp" /> },
    { path: "msrp/monthly-update", element: <RedirectPreserveSearch to="/data/jato-monthly-update" /> },
    { path: "positioning-pricing", element: <RedirectPreserveSearch to="/product/pricing" /> },
    { path: "version-comparison", element: <RedirectPreserveSearch to="/product/compare" /> },
    { path: "customer-insights", element: <RedirectPreserveSearch to="/product/customer-insight" /> },
    { path: "customer-hev", element: <RedirectPreserveSearch to="/product/customer-insight" /> },
    { path: "specification", element: specificationRoute },
    { path: "engineering", element: <RedirectPreserveSearch to="/data/config-import" /> },
    { path: "review", element: <RedirectPreserveSearch to="/data/matching-review" /> },
    { path: "crud", element: <RedirectPreserveSearch to="/data-management" /> },
    { path: "*", element: withPageLoader("*", loadNotFound) },
  ]},
]);

const ROUTER_TRANSITION_PROPS = {
  // Commit route changes immediately so a lazy target cannot leave the old page visible.
  unstable_useTransitions: false,
} satisfies Record<string, boolean>;

export default function App() {
  return (
    <>
      <CandidateEnvironmentBanner />
      <SmartRouteGate />
      <RouterProvider router={router} {...ROUTER_TRANSITION_PROPS} />
      <AppVersionNotice />
    </>
  );
}
