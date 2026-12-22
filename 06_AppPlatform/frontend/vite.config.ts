import { readFile } from "node:fs/promises";
import { defineConfig, loadEnv, transformWithEsbuild } from "vite";
import react from "@vitejs/plugin-react";

const DASHBOARD_CORE_MODULES = [
  "/src/components/CollapsibleDeckHero.tsx",
  "/src/components/CollapsibleFilterSidebar.tsx",
  "/src/components/TimeAxis.tsx",
  "/src/pages/dashboardHelpers.ts",
  "/src/utils/filterOptions.ts",
  "/src/utils/pageCache.ts",
  "/src/utils/timeFormatting.ts",
];

function isDashboardCoreModule(id: string): boolean {
  const normalizedId = id.replace(/\\/g, "/");
  return DASHBOARD_CORE_MODULES.some((modulePath) => normalizedId.endsWith(modulePath));
}

// Keep small controls used together in the same request, outside the login shell.
// Do not group page entries or the chart, map and grid runtimes here.
const sharedModules = new Map<string, string>();
for (const [chunk, modules] of Object.entries({
  App: ["contexts/AuthContext"],
  client: ["api/client"],
  "page-controls": [
    "components/LoadingActionButton", "components/PageFeedback", "components/SearchSelectFilter",
    "components/deckControls/DebouncedNumberInput", "components/deckControls/DeckControlTabs",
    "components/deckControls/DeckExportDrawer", "components/deckControls/DeckFloatingDrawer",
    "hooks/useResolvedCountry", "utils/jatoCountries", "utils/searchMatching",
  ],
  "chart-helpers": ["components/ExportPanelHelpers", "utils/colors", "utils/plotlyDefaults", "utils/bubbleSizing"],
  "deck-layout": [
    "components/DeckSubpageNav", "utils/useArrowCountryNavigation", "hooks/usePageTransition",
    "hooks/useDeckLayoutControls", "utils/useFixedCanvasPreview",
  ],
  "order-controls": [
    "hooks/useOrderingBrands", "components/RoleUpgradeModal", "components/CommandSelect",
    "hooks/useAccountCountryOptions", "components/UploadDigestPanel", "utils/orderGeniusColourSwatch",
    "utils/orderGeniusBomAdmin", "utils/orderGeniusRowId",
  ],
})) {
  for (const path of modules) sharedModules.set(path, chunk);
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const devProxyTarget =
    env.VITE_DEV_PROXY_TARGET?.trim()
    || env.VITE_API_ORIGIN?.trim()
    || "http://127.0.0.1:8000";
  const rawAssetBaseUrl = env.VITE_ASSET_BASE_URL?.trim() || "";
  const assetBaseUrl = rawAssetBaseUrl
    ? rawAssetBaseUrl.endsWith("/") ? rawAssetBaseUrl : `${rawAssetBaseUrl}/`
    : "/";

  return {
    base: assetBaseUrl,
    plugins: [react(), {
      name: "inline-opening-film",
      async transformIndexHtml(html) {
        if (!html.includes('class="opening-frame"')) return;
        // Run the same player as soon as the shell exists, even if the module graph is stalled.
        const file = new URL("./src/utils/openingFilm.ts", import.meta.url);
        const source = await readFile(file, "utf8");
        const { code } = await transformWithEsbuild(
          source + "\nif (!window.__JATO_ROUTE_REDIRECTING__) startOpeningFilm();",
          file.pathname,
          { format: "iife", target: "es2022", minify: true, sourcemap: false },
        );
        return [{ tag: "script", children: code, injectTo: "body" }];
      },
    }, {
      name: "preload-workspace-shell",
      apply: "build",
      transformIndexHtml(_html, { chunk, bundle }) {
        if (!chunk || !bundle) return [];
        // main.tsx always requests these together. Stop at the app shell, not the page imports.
        const scripts = new Set<string>();
        for (const file of chunk.dynamicImports) {
          const entry = bundle[file];
          if (entry?.type !== "chunk" || entry.name !== "App") continue;
          scripts.add(file);
          for (const dep of entry.imports) {
            if (dep !== chunk.fileName && !chunk.imports.includes(dep)) scripts.add(dep);
          }
        }
        const tags = [...scripts].map(file => ({
          tag: "link", attrs: { rel: "modulepreload", crossorigin: "", href: assetBaseUrl + file },
        }));
        const plotly = Object.values(bundle).find(asset =>
          asset.type === "chunk" && asset.name === "plotly-vendor",
        );
        // Only returning dashboard users: queue the same hashed module before the entry JS arrives.
        const chartHint = plotly ? [{
          tag: "script", injectTo: "body" as const,
          children: `try {
            const net = navigator.connection;
            if ((location.pathname === "/dashboard" || location.pathname === "/") &&
                !window.__JATO_ROUTE_REDIRECTING__ && !window.__JATO_ROUTE_PROBE_IN_FLIGHT__ &&
                !net?.saveData && !net?.effectiveType?.endsWith("2g") &&
                !["token","code","state"].some(k => new URLSearchParams(location.search).has(k)) &&
                localStorage.getItem("jato_auth_token")) {
              const link = document.createElement("link");
              link.rel = "modulepreload"; link.crossOrigin = ""; link.fetchPriority = "low";
              link.href = ${JSON.stringify(assetBaseUrl + plotly.fileName)};
              document.head.append(link);
            }
          } catch {}`,
        }] : [];
        const stylesheet = Object.values(bundle).find(asset =>
          asset.type === "asset" && asset.names.includes("index.css"),
        );
        const styleHint = stylesheet ? [{
          tag: "link", attrs: { rel: "preload", as: "style", crossorigin: "", href: assetBaseUrl + stylesheet.fileName },
        }] : [];
        return [...tags, ...styleHint, ...chartHint];
      },
    }],
    build: {
      rollupOptions: {
        output: {
          manualChunks(id) {
            // Keep the small route loader in the entry, leaving a connection for the opening film.
            if (id.endsWith("/index.html") || id.endsWith("/src/main.tsx")
              || id.includes("vite/preload-helper") || id.endsWith("/src/pageImports.ts")
              || id.endsWith("/src/utils/pageNavigation.ts") || id.endsWith("/src/utils/candidateRuntime.ts")) {
              return "index";
            }
            // Rollup follows static shell dependencies; route components remain dynamic.
            if (id.endsWith("/src/App.tsx") || id.endsWith("/src/components/LoadingSurface.tsx")) {
              return "App";
            }
            if (isDashboardCoreModule(id)) {
              return "dashboard-core";
            }
            if (!id.includes("node_modules")) {
              const path = id.match(/\/src\/(.+)\.tsx?$/)?.[1];
              return path ? sharedModules.get(path) : undefined;
            }
            // Keep feature-only libraries out of the first app shell on low-bandwidth links.
            if (
              id.includes("react-plotly.js")
              || id.includes("plotly.js-cartesian-dist-min")
              || id.includes("plotly.js")
            ) {
              return "plotly-vendor";
            }
            if (id.includes("recharts")) {
              return "recharts-vendor";
            }
            if (id.includes("ag-grid")) {
              return "grid-vendor";
            }
            if (id.includes("mermaid")) {
              return "diagram-vendor";
            }
            if (id.includes("html-to-image")) {
              return "export-vendor";
            }
            if (id.includes("animejs")) {
              return "animation-vendor";
            }
            if (id.includes("/d3") || id.includes("d3-")) {
              return "d3-vendor";
            }
            if (id.includes("/buffer/") || id.includes("node_modules/buffer")) {
              return "node-polyfills";
            }
            if (
              id.includes("react-router")
              || id.includes("scheduler")
              || id.includes("react-dom")
              || id.includes("/react/")
            ) {
              return "react-vendor";
            }
            return undefined;
          },
        },
      },
    },
    resolve: {
      alias: {
        "buffer/": "buffer",
      },
    },
    server: {
      host: "0.0.0.0",
      port: 5173,
      proxy: {
        "/v1": devProxyTarget,
        "/metadata": devProxyTarget,
        "/healthz": devProxyTarget,
      },
    },
  };
});
