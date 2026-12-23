import { englishLabel } from "../utils/englishLabel";
import { useEffect, useRef, useState } from "react";
import { Link, useLocation } from "react-router-dom";

import { api } from "../api/client";
import { CollapsibleDeckHero } from "../components/CollapsibleDeckHero";
import { CollapsibleFilterSidebar } from "../components/CollapsibleFilterSidebar";
import { LoadingSurface } from "../components/LoadingSurface";
import { PageBannerStack, PageLoadingShell } from "../components/PageFeedback";
import { SearchSelectFilter } from "../components/SearchSelectFilter";
import { useAuth } from "../contexts/AuthContext";
import { useSharedFilterScope } from "../contexts/SharedFilterScopeContext";
import { FILTER_ORDER } from "../dashboardFilters";
import type { DetailResponse } from "../types";
import { getCachedPageValue, setCachedPageValue } from "../utils/pageCache";

function pickDefaultDetailColumns(columns: string[]): string[] {
  const years = columns
    .filter((column) => /^\d{4}$/.test(column))
    .sort()
    .reverse()
    .slice(0, 2);
  const preferred = [
    "国家",
    "Country",
    "Make",
    "品牌",
    "Model",
    "Version name",
    "Version Name",
    "动总规整",
    "细分市场（按车长）",
    ...years,
  ].filter((column) => columns.includes(column));

  return Array.from(new Set([...preferred, ...columns])).slice(0, 10);
}

const SPECIFICATION_CACHE_KEY = "specification-page";
const PAGE_CACHE_TTL_MS = 30 * 60 * 1000;

interface SpecificationPageCache {
  scope: string;
  search: string;
  filterPayloadStr: string;
  detail: DetailResponse;
  detailPageSize: number;
  selectedCols: string[];
  excludeZeroSales: boolean;
}

export function SpecificationPage() {
  const { user } = useAuth();
  const { search } = useLocation();
  const scope = JSON.stringify([
    user?.username, user?.role, user?.primaryCountry, user?.secondaryCountries, user?.brands,
  ]);
  const [result, setResult] = useState<SpecificationPageCache | null>(() => {
    const cached = getCachedPageValue<SpecificationPageCache>(SPECIFICATION_CACHE_KEY);
    return cached?.detail && cached.scope === scope && cached.search === search
      ? cached : null;
  });

  const {
    columns,
    selections,
    optionsMap,
    overview,
    filtersReady,
    loading: sharedLoading,
    optionsSyncPending,
    error: sharedError,
    activeFilters,
    activeFilterSummary,
    dashboardHref,
    dashboardSearch,
    heroCollapsed,
    sidebarCollapsed,
    setHeroCollapsed,
    setSidebarCollapsed,
    buildFilterPayload,
    filterPayloadStr,
    onFilterChange,
    resetFilters,
  } = useSharedFilterScope();

  const detail = result?.scope === scope ? result.detail : null;
  const [detailPage, setDetailPage] = useState(
    () => detail?.page ?? 1,
  );
  const [detailPageSize, setDetailPageSize] = useState(
    () => result?.detailPageSize ?? 100,
  );
  const [selectedCols, setSelectedCols] = useState<string[]>(
    () => result?.selectedCols ?? [],
  );
  const [excludeZeroSales, setExcludeZeroSales] = useState(
    () => result?.excludeZeroSales ?? true,
  );
  const [detailLoading, setDetailLoading] = useState(false);
  const [error, setError] = useState("");
  const skipInitialDetailResetRef = useRef(Boolean(result));

  useEffect(() => {
    if (columns.length === 0) return;
    setSelectedCols((current) => {
      const sanitized = current.filter((column) => columns.includes(column));
      if (!sanitized.length) return pickDefaultDetailColumns(columns);
      return sanitized.length === current.length ? current : sanitized;
    });
  }, [columns]);

  const visibleCols = selectedCols.length ? selectedCols : columns.slice(0, 8);
  const combinedError = sharedError || error;
  const detailDeckState = detailLoading || sharedLoading ? "SYNC" : "READY";
  const detailDeckRows = detail?.total ?? 0;
  const detailDeckPageLabel = `${detail?.page ?? detailPage} / ${Math.max(1, Math.ceil(detailDeckRows / detailPageSize))}`;
  const sameProjection = result?.scope === scope && result.filterPayloadStr === filterPayloadStr &&
    result.selectedCols === selectedCols && result.detailPageSize === detailPageSize &&
    result.excludeZeroSales === excludeZeroSales;
  const canPage = sameProjection && !detailLoading && !optionsSyncPending && detail?.page === detailPage;

  useEffect(() => {
    if (skipInitialDetailResetRef.current) {
      skipInitialDetailResetRef.current = false;
      return;
    }
    setDetailPage(1);
  }, [filterPayloadStr, selectedCols, detailPageSize, excludeZeroSales]);

  useEffect(() => {
    if (
      !filtersReady ||
      columns.length === 0 ||
      selectedCols.length === 0 ||
      optionsSyncPending
    ) {
      return;
    }
    if (sameProjection && result.detail.page === detailPage) {
      setDetailLoading(false);
      return;
    }

    let cancelled = false;
    const timer = setTimeout(async () => {
      setDetailLoading(true);
      setError("");
      try {
        const detailResponse = await api.detail({
          filters: JSON.parse(filterPayloadStr) as Record<string, string[]>,
          columns: selectedCols,
          page: detailPage,
          page_size: detailPageSize,
          exclude_zero_sales: excludeZeroSales,
        });
        if (!cancelled) {
          // Persist rows and the exact controls that produced them together.
          const completed: SpecificationPageCache = {
            scope, search: dashboardSearch, filterPayloadStr, detail: detailResponse,
            detailPageSize, selectedCols, excludeZeroSales,
          };
          setResult(completed);
          setDetailPage(detailResponse.page);
          setCachedPageValue(SPECIFICATION_CACHE_KEY, completed, PAGE_CACHE_TTL_MS);
        }
      } catch (err) {
        if (!cancelled) {
          if (sameProjection) setDetailPage(result.detail.page);
          setError((err as Error).message);
        }
      } finally {
        if (!cancelled) setDetailLoading(false);
      }
    }, result && !sameProjection ? 250 : 0);

    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, [
    columns.length,
    detailPage,
    detailPageSize,
    excludeZeroSales,
    filterPayloadStr,
    filtersReady,
    optionsSyncPending,
    selectedCols,
    dashboardSearch,
    sameProjection,
    result,
    scope,
  ]);

  async function exportCsv() {
    try {
      const blob = await api.detailCsv({
        filters: buildFilterPayload(),
        columns: selectedCols,
        max_rows: 10000,
        exclude_zero_sales: excludeZeroSales,
      });
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = "jato_specification_export.csv";
      document.body.appendChild(anchor);
      anchor.click();
      anchor.remove();
      URL.revokeObjectURL(url);
    } catch (err) {
      setError((err as Error).message);
    }
  }

  return (
    <div className="dashboard-shell specification-shell">
      <CollapsibleFilterSidebar
        collapsed={sidebarCollapsed}
        onToggle={() => setSidebarCollapsed((current) => !current)}
        kicker="02 / Filter Stack"
        title="Specifications"
        summary={activeFilterSummary}
        expandedLabel="Expand specification filters"
        collapsedLabel="Collapse specification filters"
        expandedTitle="Expand specification filters"
        collapsedTitle="Collapse specification filters"
        className="sidebar sidebar-panel"
      >
        <div className="sidebar-header">
          <span className="panel-kicker">02 / Filter Stack</span>
          <h2>Specifications</h2>
          <p>Choose columns and export records using the dashboard filters.</p>
        </div>

        <div className="sidebar-meta">
          <div className="sidebar-stat">
            <span className="sidebar-stat-label">Active filters</span>
            <strong className="sidebar-stat-value">
              {String(activeFilters.length).padStart(2, "0")}
            </strong>
          </div>
          <div className="sidebar-stat">
            <span className="sidebar-stat-label">Visible columns</span>
            <strong className="sidebar-stat-value">
              {String(visibleCols.length).padStart(2, "0")}
            </strong>
          </div>
        </div>

        <div className="sidebar-actions">
          <Link className="btn btn-secondary" to={dashboardHref}>
            Back to Dashboard
          </Link>
          <button className="btn btn-ghost" onClick={resetFilters}>
            Reset filters
          </button>
        </div>

        {FILTER_ORDER.map(({ key, label }) => (
          <SearchSelectFilter
            key={key}
            label={label}
            options={optionsMap[key] ?? []}
            selected={selections[key]}
            onChange={(values) => void onFilterChange(key, values)}
            showSuvShortcut={key === "segment"}
          />
        ))}
      </CollapsibleFilterSidebar>

      <section className="content specification-content">
        <PageBannerStack
          items={[
            ...(combinedError ? [{ id: "specification-error", tone: "error" as const, title: "Could not load specifications", message: combinedError }] : []),
          ]}
        />

        <CollapsibleDeckHero
          collapsed={heroCollapsed}
          onToggle={() => setHeroCollapsed((current) => !current)}
          expandedLabel="Expand specification summary"
          collapsedLabel="Collapse specification summary"
          expandedTitle="Expand specification overview"
          collapsedTitle="Collapse specification overview"
          className="header-card dashboard-hero specification-deck-hero"
          head={(
            <>
              <div className="dashboard-hero-copy specification-header-copy">
                <span className="page-kicker">02 / Specification Intelligence</span>
                <h1>Specification / Detail Explorer</h1>
                
                <div className="dashboard-hero-inline-summary">
                  <span className="selection-ribbon-label">Current scope</span>
                  <span className="selection-ribbon-value">{activeFilterSummary}</span>
                </div>
              </div>

              <div className="dashboard-hero-actions specification-hero-meta">
                <div className="hero-meta-block hero-meta-block-immersive">
                  <span className="hero-meta-label">Filter scope</span>
                  <strong className="hero-meta-value">
                    {activeFilters.length
                      ? String(activeFilters.length).padStart(2, "0")
                      : "FULL"}
                  </strong>
                  <span className="hero-meta-subvalue">Shared with dashboard</span>
                </div>
                <div className={`hero-meta-block hero-meta-block-immersive${detailLoading || sharedLoading ? " is-loading" : ""}`}>
                  <span className="hero-meta-label">Data state</span>
                  <strong className="hero-meta-value">
                    {detailLoading || sharedLoading ? "SYNC" : "READY"}
                  </strong>
                  <span className="hero-meta-subvalue">Detail + overview linked</span>
                  {(detailLoading || sharedLoading) && (
                    <span className="hero-meta-loader">SYNCING SPEC GRID</span>
                  )}
                </div>
              </div>
            </>
          )}
          body={(
            <div className="dashboard-hero-rail">
              <div className="dashboard-hero-chip-row">
                <span className="dashboard-hero-chip">Shared filter state</span>
                <span className="dashboard-hero-chip">{activeFilterSummary}</span>
                <span className="dashboard-hero-chip">Visible columns {visibleCols.length}</span>
              </div>
              <div className="dashboard-hero-rail-actions">
                <Link className="btn btn-sm btn-secondary" to={dashboardHref}>
                  Return dashboard
                </Link>
                <button type="button" className="btn btn-sm btn-primary" onClick={resetFilters}>
                  Reset filters
                </button>
              </div>
            </div>
          )}
        />

        <div className="metrics-grid">
          <div className="kpi-card">
            <span className="kpi-label">Filtered records</span>
            <strong className="kpi-value">
              {overview?.kpis.totalRows?.toLocaleString() ?? "-"}
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-label">Brands</span>
            <strong className="kpi-value">
              {overview?.kpis.brandCount?.toLocaleString() ?? "-"}
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-label">Models</span>
            <strong className="kpi-value">
              {overview?.kpis.modelCount?.toLocaleString() ?? "-"}
            </strong>
          </div>
          <div className="kpi-card">
            <span className="kpi-label">Versions</span>
            <strong className="kpi-value">
              {overview?.kpis.versionCount?.toLocaleString() ?? "-"}
            </strong>
          </div>
        </div>

        {sharedLoading && !overview && (
          <PageLoadingShell
            label="Loading specifications"
            detail="Applying shared filters and loading summary metrics and columns"
            kicker="Spec"
          />
        )}

        <div className="card analysis-deck-card specification-detail-card">
          <div className="analysis-deck-head">
            <div className="analysis-deck-copy">
              <span className="panel-kicker">03 / Detail Grid</span>
              <h3>Specification Detail Preview</h3>
              <p>Choose which fields to display and export.</p>
              <div className="analysis-chip-row">
                <span className="analysis-chip">{activeFilterSummary}</span>
                <span className="analysis-chip">Visible columns {visibleCols.length}</span>
                <span className="analysis-chip">Page size {detailPageSize}</span>
                {excludeZeroSales && <span className="analysis-chip">Only non-zero sales</span>}
              </div>
            </div>
            <div className="analysis-deck-meta">
              <div className="analysis-deck-stat">
                <span className="analysis-deck-stat-label">Data State</span>
                <strong className="analysis-deck-stat-value">{detailDeckState}</strong>
                <span className="analysis-deck-stat-subvalue">Detail rows + overview linked</span>
              </div>
              <div className="analysis-deck-stat">
                <span className="analysis-deck-stat-label">Selected Columns</span>
                <strong className="analysis-deck-stat-value">{String(selectedCols.length).padStart(2, "0")}</strong>
                <span className="analysis-deck-stat-subvalue">Includes default columns</span>
              </div>
              <div className="analysis-deck-stat">
                <span className="analysis-deck-stat-label">Row Volume</span>
                <strong className="analysis-deck-stat-value">{detailDeckRows.toLocaleString()}</strong>
                <span className="analysis-deck-stat-subvalue">Total filtered records</span>
              </div>
              <div className="analysis-deck-stat">
                <span className="analysis-deck-stat-label">Page Window</span>
                <strong className="analysis-deck-stat-value">{detailDeckPageLabel}</strong>
                <span className="analysis-deck-stat-subvalue">The table and export use the same columns</span>
              </div>
            </div>
          </div>

          <div className="analysis-chart-block analysis-chart-block--compact">
            <div className="detail-toolbar specification-toolbar">
              <div className="detail-toolbar-cluster">
                <button className="btn btn-accent" disabled={!selectedCols.length || detailLoading} onClick={exportCsv}>
                  Download CSV
                </button>
                <label className="toolbar-checkbox">
                  <input
                    type="checkbox"
                    checked={excludeZeroSales}
                    onChange={(event) => setExcludeZeroSales(event.target.checked)}
                  />
                  Only versions with sales
                </label>
              </div>
              <div className="detail-toolbar-cluster detail-toolbar-cluster--push">
                <div className="filter-group">
                  <label>Rows per page</label>
                  <select
                    value={detailPageSize}
                    onChange={(event) => setDetailPageSize(Number(event.target.value))}
                  >
                    <option value={50}>50</option>
                    <option value={100}>100</option>
                    <option value={200}>200</option>
                  </select>
                </div>
              </div>
            </div>
          </div>

          <div className="analysis-subsection specification-subsection">
            <div className="analysis-subsection-head">
              <div>
                <div className="analysis-subsection-title">Column Projection</div>
                <p className="analysis-inline-note">Select column names to show or hide fields. Clear all selections to restore the defaults.</p>
              </div>
            </div>
            <div className="col-picker">
              {columns.map((column) => (
                <span
                  key={column}
                  className={`col-chip${selectedCols.includes(column) ? " selected" : ""}`}
                  onClick={() =>
                    setSelectedCols((current) =>
                      current.includes(column)
                        ? current.filter((item) => item !== column)
                        : [...current, column],
                    )
                  }
                >
                  {englishLabel(column)}
                </span>
              ))}
            </div>
          </div>

          <div className="analysis-subsection specification-subsection">
            <div className="analysis-subsection-head">
              <div>
                <div className="analysis-subsection-title">Detail Table</div>
                <p className="analysis-inline-note">Page {detail?.page ?? detailPage}. Filters apply to both the table and export.</p>
              </div>
            </div>

            {detailLoading && (
              <LoadingSurface
                label="Updating records"
                detail="Applying columns, page size and sales filters"
                kicker="Detail"
              />
            )}

            <div className="analysis-table-wrap">
              <div className="table-wrapper">
                <table className="data-table">
                  <thead>
                    <tr>
                      {visibleCols.map((column) => (
                        <th key={column}>{englishLabel(column)}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {(detail?.items ?? []).map((row, index) => (
                      <tr key={index}>
                        {visibleCols.map((column) => (
                          <td key={column}>
                            {englishLabel(String((row as Record<string, unknown>)[column] ?? ""))}
                          </td>
                        ))}
                      </tr>
                    ))}
                    {!detail?.items?.length && !detailLoading && (
                      <tr>
                        <td
                          colSpan={Math.max(visibleCols.length, 1)}
                          className="table-empty-cell"
                        >
                          No records match the filters
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
            </div>

            <div className="pagination">
              <span className="pagination-status">
                Page {detail?.page ?? detailPage} · {(detail?.total ?? 0).toLocaleString()} records
              </span>
              <div className="btn-group">
                <button
                  className="btn btn-sm btn-secondary"
                  disabled={!canPage || detailPage <= 1}
                  onClick={() => setDetailPage(detailPage - 1)}
                >
                  Previous
                </button>
                <button
                  className="btn btn-sm btn-secondary"
                  disabled={!canPage || detailPage * detailPageSize >= detailDeckRows}
                  onClick={() => setDetailPage(detailPage + 1)}
                >
                  Next
                </button>
              </div>
            </div>
          </div>
        </div>
      </section>
    </div>
  );
}
