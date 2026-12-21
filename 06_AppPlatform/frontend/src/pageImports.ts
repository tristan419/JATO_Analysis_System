import type { ComponentType } from "react";

type LoadPage = () => Promise<{ default: ComponentType }>;

export const loadLogin = () => import("./pages/LoginPage").then(m => ({ default: m.LoginPage }));
export const loadDashboard = () => import("./pages/DashboardPage").then(m => ({ default: m.DashboardPage }));
export const loadSpec = () => import("./pages/SpecificationPage").then(m => ({ default: m.SpecificationPage }));
const loadAdvancedAnalysisPage = () => import("./pages/AdvancedAnalysisPage").then(m => ({ default: m.AdvancedAnalysisPage }));
const loadOrderGeniusPage = () => {
  const page = import("./pages/OrderGeniusPage");
  // The page can resolve the country scope while the grid runtime is in flight.
  void import("./components/OrderGeniusGrid").catch(() => undefined);
  return page.then(m => ({ default: m.OrderGeniusPage }));
};
const loadDataManagementPage = () => import("./pages/DataManagementPage").then(m => ({ default: m.DataManagementPage }));

// The router and menu share these imports. No page component is mounted on hover.
export const pageImports: Record<string, LoadPage> = {
  "market/overview": () => import("./pages/MarketOverviewPage").then(m => ({ default: m.MarketOverviewPage })),
  "market/swiss-regions": () => {
    const page = import("./pages/SwissRegionsPage");
    void import("./pages/SwissBusinessMap").catch(() => undefined);
    return page;
  },
  "market/segments": () => import("./pages/MarketSegmentsPage").then(m => ({ default: m.MarketSegmentsPage })),
  "market/ranking/brand": () => import("./pages/MarketBrandRankingPage").then(m => ({ default: m.MarketBrandRankingPage })),
  "market/ranking/model": () => import("./pages/MarketModelRankingPage").then(m => ({ default: m.MarketModelRankingPage })),
  "market/powertrain": () => import("./pages/MarketPowertrainPage").then(m => ({ default: m.MarketPowertrainPage })),
  "market/msrp-monitor": async () => {
    const [page] = await Promise.all([import("./pages/MsrpMonitorPage"), import("./pages/MsrpMonitorPage.css")]);
    return { default: page.MsrpMonitorPage };
  },
  "market/transfer": loadAdvancedAnalysisPage,
  "market/advanced-analysis": loadAdvancedAnalysisPage,
  "product/current-msrp": () => import("./pages/MsrpPage").then(m => ({ default: m.MsrpPage })),
  "product/order-genius": loadOrderGeniusPage,
  "product/order-genius/material-assets": () => import("./pages/MaterialAssetsPage").then(m => ({ default: m.MaterialAssetsPage })),
  "product/order-genius/cbu": () => import("./pages/OrderGeniusCbuPage").then(m => ({ default: m.OrderGeniusCbuPage })),
  "product/order-genius/vehicle-allocation": () => {
    const page = import("./pages/OrderGeniusVehicleAllocationPage");
    void import("./components/VehicleAllocationPivotGrid").catch(() => undefined);
    return page.then(m => ({ default: m.OrderGeniusVehicleAllocationPage }));
  },
  "product/lease-comparison": () => import("./pages/LeaseComparisonPage").then(m => ({ default: m.LeaseComparisonPage })),
  "product/pricing": () => import("./pages/PositioningPricingPage").then(m => ({ default: m.PositioningPricingPage })),
  "product/compare": () => import("./pages/VersionComparisonPage").then(m => ({ default: m.VersionComparisonPage })),
  "product/customer-insight": () => import("./pages/CustomerInsightsPage").then(m => ({ default: m.CustomerInsightsPage })),
  "data/overview": loadDataManagementPage,
  "data/config-import": () => import("./pages/EngineeringPage").then(m => ({ default: m.EngineeringPage })),
  "data/matching-review": () => import("./pages/ReviewCasesPage").then(m => ({ default: m.ReviewCasesPage })),
  "data/jato-monthly-update": () => import("./pages/JatoMonthlyUpdatePage"),
  "data/order-genius": loadOrderGeniusPage,
  "admin/access-control": () => import("./pages/AccessControlPage").then(m => ({ default: m.AccessControlPage })),
  "account/profile": () => import("./pages/ProfilePage").then(m => ({ default: m.ProfilePage })),
  "route-diagnostics": () => import("./pages/RouteDiagnosticsPage").then(m => ({ default: m.RouteDiagnosticsPage })),
  "product/coc-match": () => import("./pages/CocMatchPage").then(m => ({ default: m.CocMatchPage })),
  "copilot": () => import("./pages/CountryChatPageHost").then(m => ({ default: m.CountryChatPageHost })),
  "engineering-config": () => import("./pages/EngineeringConfigPage").then(m => ({ default: m.EngineeringConfigPage })),
  "data-management": loadDataManagementPage,
};

export function warmPage(pathname: string): void {
  const path = pathname.slice(1);
  const load = path === "login" ? loadLogin
    : !path || path === "dashboard" ? loadDashboard
    : path === "data/spec-detail" || path === "specification" ? loadSpec
    : Object.hasOwn(pageImports, path) ? pageImports[path] : undefined;
  // The normal route loader owns errors and retries.
  void load?.().catch(() => undefined);
}
