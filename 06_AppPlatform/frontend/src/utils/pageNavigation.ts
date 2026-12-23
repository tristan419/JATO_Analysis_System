export interface PageNavigationItem {
  to: string;
  code: string;
  label: string;
  sublabel: string;
}

export const PAGE_NAV_ITEMS: PageNavigationItem[] = [
  { to: "/", code: "01", label: "Overview", sublabel: "Dashboard" },
  { to: "/msrp", code: "06", label: "MSRP", sublabel: "" },
  { to: "/market-scan", code: "07", label: "Scan", sublabel: "" },
  { to: "/positioning-pricing", code: "08", label: "Pricing", sublabel: "" },
  { to: "/version-comparison", code: "09", label: "Compare", sublabel: "" },
  { to: "/customer-insights", code: "10", label: "Customer", sublabel: "" },
  { to: "/customer-hev", code: "11", label: "Hybrid", sublabel: "" },
  { to: "/copilot", code: "12", label: "Copilot", sublabel: "" },
];

function matchesNavPath(pathname: string, path: string): boolean {
  return path === "/"
    ? pathname === "/"
    : pathname === path || pathname.startsWith(`${path}/`);
}

export function getActivePageIndex(pathname: string): number {
  return PAGE_NAV_ITEMS.findIndex((item) => matchesNavPath(pathname, item.to));
}

export function getAdjacentPage(
  pathname: string,
  direction: -1 | 1,
): PageNavigationItem | null {
  const activeIndex = getActivePageIndex(pathname);
  if (activeIndex < 0) {
    return null;
  }
  return PAGE_NAV_ITEMS[activeIndex + direction] ?? null;
}

export function getAdjacentKeyedItem<T extends { key: string }>(
  items: T[],
  activeKey: string,
  direction: -1 | 1,
): T | null {
  const activeIndex = items.findIndex((item) => item.key === activeKey);
  if (activeIndex < 0) {
    return null;
  }
  return items[activeIndex + direction] ?? null;
}

export function getAdjacentValuedItem<T extends { value: string }>(
  items: T[],
  activeValue: string,
  direction: -1 | 1,
): T | null {
  const activeIndex = items.findIndex((item) => item.value === activeValue);
  if (activeIndex < 0) {
    return null;
  }
  return items[activeIndex + direction] ?? null;
}

export function getHorizontalNavigationDirectionFromKey(
  key: string,
): -1 | 1 | null {
  if (key === "ArrowLeft") {
    return -1;
  }
  if (key === "ArrowRight") {
    return 1;
  }
  return null;
}

export function getVerticalNavigationDirectionFromKey(
  key: string,
): -1 | 1 | null {
  if (key === "ArrowUp") {
    return -1;
  }
  if (key === "ArrowDown") {
    return 1;
  }
  return null;
}

export function shouldIgnorePageNavigationTarget(
  target: EventTarget | null,
): boolean {
  if (!(target instanceof HTMLElement)) {
    return false;
  }
  if (target.closest("input, textarea, select, button, [role='textbox'], [role='combobox'], [role='slider'], [data-page-nav-ignore='true']")) {
    return true;
  }
  let current: HTMLElement | null = target;
  while (current) {
    if (current.isContentEditable) {
      return true;
    }
    current = current.parentElement;
  }
  return false;
}

/* ── Mega Menu data types ─────────────────────────────── */

export type MenuRole = "viewer" | "order_filler" | "editor" | "admin" | "developer";

const ROLE_LEVEL: Record<MenuRole, number> = { viewer: 0, order_filler: 1, editor: 2, admin: 3, developer: 3 };

export function isAdminRole(role: string | undefined): boolean {
  return role === "admin" || role === "developer";
}

export interface MegaMenuSubItem {
  label: string;
  sublabel: string;
  to: string;
  minRole?: MenuRole;
  country?: string;
}

export interface MegaMenuGroup {
  title: string;
  items: MegaMenuSubItem[];
}

export type MegaMenuItem =
  | { id: string; label: string; sublabel: string; type: "link"; to: string; minRole?: MenuRole }
  | { id: string; label: string; sublabel: string; type: "dropdown"; items: MegaMenuSubItem[]; minRole?: MenuRole }
  | { id: string; label: string; sublabel: string; type: "mega"; groups: MegaMenuGroup[]; minRole?: MenuRole };

export function filterMenuByRole(items: MegaMenuItem[], userRole: string, countries?: string[]): MegaMenuItem[] {
  const level = ROLE_LEVEL[userRole as MenuRole] ?? 0;
  const visible = (sub: MegaMenuSubItem): boolean => level >= ROLE_LEVEL[sub.minRole ?? "viewer"]
    && (!sub.country || !countries || isAdminRole(userRole) || countries.includes(sub.country));
  return items
    .filter((item) => {
      const min = ROLE_LEVEL[item.minRole ?? "viewer"];
      return level >= min;
    })
    .map((item) => {
      if (item.type === "dropdown") {
        return {
          ...item,
          items: item.items.filter(visible),
        };
      }
      if (item.type === "mega") {
        return {
          ...item,
          groups: item.groups.map((group) => ({
            ...group,
            items: group.items.filter(visible),
          })),
        };
      }
      return item;
    });
}

function menuPathname(to: string): string {
  return to.split("?")[0] || "/";
}

function collectMenuPaths(items: MegaMenuItem[]): string[] {
  const paths: string[] = [];
  for (const item of items) {
    if (item.type === "link") {
      paths.push(menuPathname(item.to));
    } else if (item.type === "dropdown") {
      paths.push(...item.items.map((subItem) => menuPathname(subItem.to)));
    } else {
      for (const group of item.groups) {
        paths.push(...group.items.map((subItem) => menuPathname(subItem.to)));
      }
    }
  }
  return [...new Set(paths)];
}

export function getMenuPathsForRole(userRole: string): string[] {
  return collectMenuPaths(filterMenuByRole(MEGA_MENU_ITEMS, userRole));
}

const ROUTE_ROLE_OVERRIDES: Record<string, MenuRole> = {
  "/copilot": "viewer",
  "/market/segments": "viewer",
  "/market/ranking/brand": "viewer",
  "/market/ranking/model": "viewer",
  "/market/powertrain": "viewer",
  "/market/msrp-monitor": "viewer",
  "/market/transfer": "viewer",
  "/market-scan": "viewer",
  "/msrp": "viewer",
  "/msrp/monthly-update": "editor",
  "/positioning-pricing": "viewer",
  "/version-comparison": "viewer",
  "/customer-insights": "viewer",
  "/customer-hev": "viewer",
  "/specification": "viewer",
  "/data-management": "viewer",
  "/data/order-genius": "order_filler",
  "/product/order-genius/cbu": "editor",
  "/product/order-genius/vehicle-allocation": "order_filler",
  "/product/order-genius/material-assets": "order_filler",
  "/engineering": "editor",
  "/review": "editor",
  "/crud": "viewer",
};

export function isRouteAllowedForRole(pathname: string, userRole: string): boolean {
  if (pathname === "/" || pathname.startsWith("/login") || pathname === "/account/profile") {
    return true;
  }
  const level = ROLE_LEVEL[userRole as MenuRole] ?? ROLE_LEVEL.viewer;
  const override = Object.entries(ROUTE_ROLE_OVERRIDES).sort(
    ([a], [b]) => b.length - a.length,
  ).find(([path]) => matchesNavPath(pathname, path));
  if (override) {
    return level >= ROLE_LEVEL[override[1]];
  }
  return getMenuPathsForRole(userRole).some((path) => matchesNavPath(pathname, path));
}

export function isKnownAppRoute(pathname: string): boolean {
  if (pathname === "/" || pathname.startsWith("/login") || pathname === "/account/profile") {
    return true;
  }
  const override = Object.keys(ROUTE_ROLE_OVERRIDES).some((path) => (
    matchesNavPath(pathname, path)
  ));
  if (override) {
    return true;
  }
  return getMenuPathsForRole("admin").some((path) => matchesNavPath(pathname, path));
}

export const MEGA_MENU_ITEMS: MegaMenuItem[] = [
  {
    id: "dashboard",
    label: "Dashboard",
    sublabel: "",
    type: "mega",
    minRole: "viewer",
    groups: [
      {
        title: "JATO Board",
        items: [
          { label: "Dashboard", sublabel: "", to: "/dashboard", minRole: "viewer" },
          { label: "Spec Detail", sublabel: "", to: "/data/spec-detail", minRole: "viewer" },
        ],
      },
    ],
  },
  {
    id: "market-scan",
    label: "Market Scan",
    sublabel: "",
    type: "mega",
    minRole: "viewer",
    groups: [
      {
        title: "Market Analysis",
        items: [
          { label: "Overview", sublabel: "", to: "/market/overview", minRole: "viewer" },
          { label: "SwissDeck", sublabel: "", to: "/market/swiss-regions", country: "CH" },
          { label: "Share Transfer", sublabel: "", to: "/market/advanced-analysis", minRole: "viewer" },
          { label: "Hero Product", sublabel: "", to: "/market/advanced-analysis?mode=hero-product", minRole: "viewer" },
        ],
      },
      {
        title: "Market Monitor",
        items: [
          { label: "MSRP Monitor", sublabel: "", to: "/market/msrp-monitor", minRole: "viewer" },
        ],
      },
    ],
  },
  {
    id: "product-deck",
    label: "Product Deck",
    sublabel: "",
    type: "mega",
    minRole: "viewer",
    groups: [
      {
        title: "Pricing & Positioning",
        items: [
          { label: "Pricing", sublabel: "", to: "/product/pricing" },
          { label: "Compare", sublabel: "", to: "/product/compare" },
          { label: "Lease Comparison", sublabel: "", to: "/product/lease-comparison" },
          { label: "Customer Insight", sublabel: "", to: "/product/customer-insight" },
          { label: "Current MSRP", sublabel: "", to: "/product/current-msrp" },
        ],
      },
      {
        title: "Product Toolkit",
        items: [
          { label: "Order Genius", sublabel: "", to: "/product/order-genius", minRole: "order_filler" },
          { label: "Vehicle Allocation", sublabel: "", to: "/product/order-genius/vehicle-allocation", minRole: "order_filler" },
          { label: "COC Match", sublabel: "", to: "/product/coc-match", minRole: "editor" },
        ],
      },
    ],
  },
  {
    id: "data-ops",
    label: "Data Ops",
    sublabel: "",
    type: "mega",
    groups: [
      {
        title: "Data View",
        items: [
          { label: "Hermes Steward", sublabel: "", to: "/data/overview?view=hermes" },
          { label: "Data Overview", sublabel: "", to: "/data/overview" },
        ],
      },
      {
        title: "Data Workflow",
        items: [
          { label: "Config Import", sublabel: "", to: "/data/config-import", minRole: "editor" },
          { label: "Matching Review", sublabel: "", to: "/data/matching-review", minRole: "editor" },
          { label: "JATO Monthly Update", sublabel: "", to: "/data/jato-monthly-update", minRole: "editor" },
          { label: "Eng Config", sublabel: "", to: "/engineering-config", minRole: "viewer" },
          { label: "Access Control", sublabel: "", to: "/admin/access-control", minRole: "admin" },
        ],
      },
    ],
  },
];

const MEGA_MENU_ROUTE_MAP: Record<string, string> = {
  "/dashboard": "dashboard",
  "/market": "market-scan",
  "/product": "product-deck",
  "/data": "data-ops",
  "/admin": "data-ops",
};

export function getActiveMegaMenuId(pathname: string): string | null {
  if (pathname === "/" || pathname === "/dashboard") return "dashboard";
  if (pathname === "/data/spec-detail") return "dashboard";
  for (const [prefix, id] of Object.entries(MEGA_MENU_ROUTE_MAP)) {
    if (pathname === prefix || pathname.startsWith(`${prefix}/`)) return id;
  }
  return null;
}
