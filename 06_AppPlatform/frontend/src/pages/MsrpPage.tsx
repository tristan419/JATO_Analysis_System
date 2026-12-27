import { englishLabel } from "../utils/englishLabel";
import { Fragment, useEffect, useRef, useState } from "react";
import { animate } from "animejs";

import { api } from "../api/client";
import { CollapsibleDeckHero } from "../components/CollapsibleDeckHero";
import { LoadingSurface } from "../components/LoadingSurface";
import { ModelFilm } from "../components/ModelFilm";
import { PageBannerStack } from "../components/PageFeedback";
import { PriceHistoryTimeline } from "../components/PriceHistoryTimeline";
import { useStaggerEntrance } from "../hooks/useStaggerEntrance";
import {
  TextSearchFilters,
  useTextSearchFilters,
} from "../components/TextSearchFilters";
import type { CurrentPrice, MsrpFinanceObservation, PriceHistoryEntry } from "../types";
import {
  getCurrentPriceMatchStatusBadgeClass,
  getCurrentPriceMatchStatusLabel,
} from "../utils/reviewStatus";
import {
  formatFinanceCurrency,
  formatFinanceDate,
  formatFinanceMonthlyPayment,
  formatFinanceNumber,
  getFinanceObservationLabel,
  getFinanceObservationModelLabel,
  getFinanceObservationsForCurrentPrice,
} from "../utils/msrpFinance";
import {
  buildCurrentPriceGroupKey,
  formatCurrentPriceDate,
  formatCurrentPriceNumber,
  resolveCurrentPriceGroupModel,
  resolveCurrentMsrpValue,
  resolveLastPriceChangeAtUtc,
  resolveUpdatedAtUtc,
} from "../utils/msrpCurrentPrice";


function getReviewerName() {
  return (localStorage.getItem("jato_user_name") || "anonymous").trim() || "anonymous";
}


interface CurrentPriceGroup {
  key: string;
  country: string;
  brand: string;
  model: string;
  items: CurrentPrice[];
}

function groupCurrentPrices(prices: CurrentPrice[]) {
  const groups = new Map<string, CurrentPriceGroup>();

  prices.forEach((price) => {
    const key = buildCurrentPriceGroupKey(price);
    const existing = groups.get(key);

    if (existing) {
      existing.items.push(price);
      return;
    }

    groups.set(key, {
      key,
      country: price.country,
      brand: price.brand,
      model: resolveCurrentPriceGroupModel(price),
      items: [price],
    });
  });

  return Array.from(groups.values());
}

function summarizeCurrentPriceTrims(prices: CurrentPrice[]) {
  const trims = Array.from(new Set(prices.map((price) => price.officialTrim || price.jatoTrim || "Unnamed trim")));

  if (trims.length <= 3) {
    return trims.join(" / ");
  }

  return `${trims.slice(0, 3).join(" / ")} +${trims.length - 3}`;
}

function formatCurrentPriceRange(prices: CurrentPrice[]) {
  const values = prices
    .map((price) => resolveCurrentMsrpValue(price))
    .filter((value): value is number => value !== null && value !== undefined && !Number.isNaN(value));

  if (values.length === 0) {
    return "-";
  }

  const min = Math.min(...values);
  const max = Math.max(...values);
  const minLabel = formatCurrentPriceNumber(min);
  const maxLabel = formatCurrentPriceNumber(max);

  return min === max ? minLabel : `${minLabel} - ${maxLabel}`;
}

function formatSourceLink(url?: string) {
  if (!url) {
    return "-";
  }
  try {
    const parsed = new URL(url);
    const path = parsed.pathname === "/"
      ? ""
      : parsed.pathname.length > 24
        ? `${parsed.pathname.slice(0, 24)}…`
        : parsed.pathname;
    return `${parsed.hostname}${path}`;
  } catch {
    return url.length > 36 ? `${url.slice(0, 36)}…` : url;
  }
}

function formatPriceHistoryWindow(entry: PriceHistoryEntry) {
  const start = formatCurrentPriceDate(entry.validFromUtc);
  const end = entry.validToUtc
    ? formatCurrentPriceDate(entry.validToUtc)
    : entry.lastConfirmedAtUtc && entry.lastConfirmedAtUtc !== entry.validFromUtc
      ? `Current (last confirmed ${formatCurrentPriceDate(entry.lastConfirmedAtUtc)})`
      : "Current";
  return `${start} → ${end}`;
}

function getCurrentPriceSourceTypeLabel(price: CurrentPrice) {
  switch ((price.sourceType || "").trim().toLowerCase()) {
    case "manufacturer_official":
    case "official_configurator":
      return "Official";
    case "reference_catalog":
      return "Third party";
    default:
      return price.sourceType || "Unknown source";
  }
}

function getCurrentPriceSourceBadgeClass(price: CurrentPrice) {
  switch ((price.sourceType || "").trim().toLowerCase()) {
    case "manufacturer_official":
    case "official_configurator":
      return "badge-active";
    case "reference_catalog":
      return "badge-warning";
    default:
      return "badge-inactive";
  }
}

function formatCurrentPriceSourceMeta(price: CurrentPrice) {
  return price.sourceCode || price.extractorName || "—";
}

export function MsrpPage() {
  const currentPricePageSize = 500;

  /* ── state ──────────────────────────────────────── */
  const [prices, setPrices] = useState<CurrentPrice[]>([]);
  const [priceAlertCount, setPriceAlertCount] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [heroCollapsed, setHeroCollapsed] = useState(false);
  const [expandedGroups, setExpandedGroups] = useState<Record<string, boolean>>({});
  const refreshPricesRequestRef = useRef(0);
  const refreshFinanceRequestRef = useRef(0);
  const tbodyRef = useRef<HTMLTableSectionElement | null>(null);
  const detailDockRef = useRef<HTMLDivElement | null>(null);
  const detailBodyRef = useRef<HTMLDivElement | null>(null);
  const financeOverlayRef = useRef<HTMLDivElement | null>(null);
  const financeCardInnerRef = useRef<HTMLDivElement | null>(null);

  /* filters */
  const {
    applied: appliedTextFilters,
    commitDraft: commitTextFilters,
    draft: draftTextFilters,
    isPending: textFiltersPending,
    reset: resetTextFilters,
    setField: setTextFilterField,
  } = useTextSearchFilters();
  const countryFilter = appliedTextFilters.country;
  const brandFilter = appliedTextFilters.brand;
  const modelFilter = appliedTextFilters.model;

  /* detail drawer */
  const [selectedPrice, setSelectedPrice] = useState<CurrentPrice | null>(null);
  const [detailCollapsed, setDetailCollapsed] = useState(false);
  const [priceHistory, setPriceHistory] = useState<PriceHistoryEntry[]>([]);
  const [priceHistoryLoading, setPriceHistoryLoading] = useState(false);
  const [priceHistoryError, setPriceHistoryError] = useState("");
  const [financeObservations, setFinanceObservations] = useState<MsrpFinanceObservation[]>([]);
  const [financeLoading, setFinanceLoading] = useState(false);
  const [financeError, setFinanceError] = useState("");
  const [selectedFinanceObservation, setSelectedFinanceObservation] = useState<MsrpFinanceObservation | null>(null);
  const [financeCardFlipped, setFinanceCardFlipped] = useState(false);

  /* materialize */
  const [materializing, setMaterializing] = useState(false);
  const [materializeResult, setMaterializeResult] = useState<Record<string, unknown> | null>(null);
  const [remapping, setRemapping] = useState(false);

  /* ── fetchers ───────────────────────────────────── */
  async function refreshPrices(filters = appliedTextFilters) {
    const requestId = ++refreshPricesRequestRef.current;
    setLoading(true);
    setError("");
    try {
      const nextPrices: CurrentPrice[] = [];
      let nextPriceAlertCount = 0;
      let offset = 0;
      let total: number | null = null;

      while (total === null || offset < total) {
        const res = await api.listCurrentPrices({
          country: filters.country || undefined,
          brand: filters.brand || undefined,
          jato_model: filters.model || undefined,
          limit: currentPricePageSize,
          offset,
        });
        total = res.total;
        nextPriceAlertCount = res.priceAlertCount;
        nextPrices.push(...res.items);
        if (res.items.length === 0) {
          break;
        }
        offset += res.items.length;
      }

      if (requestId !== refreshPricesRequestRef.current) {
        return;
      }

      setPrices(nextPrices);
      setPriceAlertCount(nextPriceAlertCount);
    } catch (err) {
      if (requestId !== refreshPricesRequestRef.current) {
        return;
      }

      setError((err as Error).message);
      setPrices([]);
      setPriceAlertCount(0);
    } finally {
      if (requestId === refreshPricesRequestRef.current) {
        setLoading(false);
      }
    }
  }

  async function refreshFinanceObservations(filters = appliedTextFilters) {
    const requestId = ++refreshFinanceRequestRef.current;
    setFinanceLoading(true);
    setFinanceError("");
    try {
      const res = await api.listMsrpFinanceObservations({
        country: filters.country || undefined,
        brand: filters.brand || undefined,
        jato_model: filters.model || undefined,
        has_monthly_payment: true,
        limit: 500,
      });
      if (requestId !== refreshFinanceRequestRef.current) {
        return;
      }
      setFinanceObservations(res.items);
    } catch (err) {
      if (requestId !== refreshFinanceRequestRef.current) {
        return;
      }
      setFinanceError((err as Error).message);
      setFinanceObservations([]);
    } finally {
      if (requestId === refreshFinanceRequestRef.current) {
        setFinanceLoading(false);
      }
    }
  }

  async function handleMaterialize() {
    const activeFilters = textFiltersPending ? draftTextFilters : appliedTextFilters;
    setMaterializing(true);
    setError("");
    setNotice("");
    setMaterializeResult(null);
    try {
      if (textFiltersPending) {
        commitTextFilters();
      }
      const res = await api.materializeCurrentPrices({
        country: activeFilters.country || undefined,
        brand: activeFilters.brand || undefined,
        jato_model: activeFilters.model || undefined,
        limit: 500,
      });
      setMaterializeResult(res.item);
      await refreshPrices(activeFilters);
      await refreshFinanceObservations(activeFilters);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setMaterializing(false);
    }
  }

  async function handleReturnToReview() {
    if (!selectedPrice) {
      return;
    }

    const price = selectedPrice;
    setRemapping(true);
    setError("");
    setNotice("");
    try {
      await api.remapCurrentPrice(price.id, {
        decided_by: getReviewerName(),
        note: `Returned from MSRP current price deck: ${price.brand} ${price.jatoModel} / ${price.jatoTrim}`,
      });
      setSelectedPrice(null);
      setDetailCollapsed(false);
      setNotice(`${price.brand} ${price.jatoModel} / ${price.jatoTrim} returned to review and removed from Current Prices.`);
      await refreshPrices(appliedTextFilters);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setRemapping(false);
    }
  }

  useEffect(() => {
    void refreshPrices();
    void refreshFinanceObservations();
  }, [appliedTextFilters]);

  useEffect(() => {
    if (!selectedPrice) {
      setPriceHistory([]);
      setPriceHistoryError("");
      setPriceHistoryLoading(false);
      return;
    }

    const currentPrice = selectedPrice;
    let cancelled = false;

    async function refreshPriceHistory() {
      setPriceHistoryLoading(true);
      setPriceHistoryError("");
      try {
        const res = await api.listPriceHistory({
          country: currentPrice.country,
          brand: currentPrice.brand,
          jato_model: currentPrice.jatoModel,
          jato_trim: currentPrice.jatoTrim,
          jato_powertrain: currentPrice.jatoPowertrain || undefined,
          limit: 50,
        });
        if (!cancelled) {
          setPriceHistory(res.items);
        }
      } catch (err) {
        if (!cancelled) {
          setPriceHistoryError((err as Error).message);
          setPriceHistory([]);
        }
      } finally {
        if (!cancelled) {
          setPriceHistoryLoading(false);
        }
      }
    }

    void refreshPriceHistory();

    return () => {
      cancelled = true;
    };
  }, [selectedPrice?.country, selectedPrice?.brand, selectedPrice?.jatoModel, selectedPrice?.jatoTrim, selectedPrice?.jatoPowertrain]);

  /* ── derived ────────────────────────────────────── */
  const uniqueCountries = new Set(prices.map((p) => p.country)).size;
  const uniqueBrands = new Set(prices.map((p) => p.brand)).size;
  const priceGroups = groupCurrentPrices(prices);
  const monthlyObservationCount = financeObservations.filter((item) => item.monthlyPaymentEur !== null || item.monthlyPayment !== null).length;
  const selectedPriceFinanceObservations = selectedPrice
    ? getFinanceObservationsForCurrentPrice(financeObservations, selectedPrice)
    : [];
  const showLoadingOverlay = loading && prices.length === 0;
  useStaggerEntrance(tbodyRef, prices.length > 0 && !loading, {
    selector: ".data-table-group-row",
    staggerDelay: 28,
    duration: 360,
    translateY: 8,
  });

  useEffect(() => {
    if (!selectedPrice) return;
    const frame = window.requestAnimationFrame(() => {
      const row = Array.from(tbodyRef.current?.querySelectorAll<HTMLTableRowElement>("tr[data-current-price-id]") ?? [])
        .find((candidate) => candidate.dataset.currentPriceId === selectedPrice.id);
      if (!row) return;
      try {
        animate(row, {
          translateX: [0, 4, 0],
          duration: 260,
          ease: "outQuad",
        });
      } catch {
        /* decorative only */
      }
    });
    return () => window.cancelAnimationFrame(frame);
  }, [selectedPrice?.id]);

  useEffect(() => {
    if (!selectedPrice) return;
    const frame = window.requestAnimationFrame(() => {
      if (!detailDockRef.current) return;
      try {
        animate(detailDockRef.current, {
          opacity: [0, 1],
          translateY: [18, 0],
          duration: 240,
          ease: "outQuad",
        });
      } catch {
        /* decorative only */
      }
    });
    return () => window.cancelAnimationFrame(frame);
  }, [selectedPrice?.id]);

  useEffect(() => {
    if (!selectedPrice || detailCollapsed) return;
    const frame = window.requestAnimationFrame(() => {
      if (!detailBodyRef.current) return;
      try {
        animate(detailBodyRef.current, {
          opacity: [0, 1],
          translateY: [8, 0],
          duration: 220,
          ease: "outQuad",
        });
      } catch {
        /* decorative only */
      }
    });
    return () => window.cancelAnimationFrame(frame);
  }, [selectedPrice?.id, detailCollapsed]);

  useEffect(() => {
    if (!selectedFinanceObservation) return;
    const frame = window.requestAnimationFrame(() => {
      try {
        if (financeOverlayRef.current) {
          animate(financeOverlayRef.current, {
            opacity: [0, 1],
            duration: 180,
            ease: "outQuad",
          });
        }
        if (financeCardInnerRef.current) {
          animate(financeCardInnerRef.current, {
            opacity: [0, 1],
            scale: [0.96, 1],
            translateY: [14, 0],
            duration: 260,
            ease: "outExpo",
          });
        }
      } catch {
        /* decorative only */
      }
    });
    return () => window.cancelAnimationFrame(frame);
  }, [selectedFinanceObservation?.financeObservationId]);

  useEffect(() => {
    if (!selectedFinanceObservation) return;
    const frame = window.requestAnimationFrame(() => {
      if (!financeCardInnerRef.current) return;
      try {
        animate(financeCardInnerRef.current, {
          scale: [0.985, 1],
          duration: 180,
          ease: "outQuad",
        });
      } catch {
        /* decorative only */
      }
    });
    return () => window.cancelAnimationFrame(frame);
  }, [financeCardFlipped, selectedFinanceObservation?.financeObservationId]);

  function isGroupExpanded(group: CurrentPriceGroup) {
    return expandedGroups[group.key] ?? (
      group.items.length <= 1
      || priceGroups.length <= 1
      || modelFilter.trim().length > 0
    );
  }

  function toggleGroup(group: CurrentPriceGroup) {
    const expanded = isGroupExpanded(group);
    setExpandedGroups((current) => ({
      ...current,
      [group.key]: !expanded,
    }));
  }

  function setAllGroupsExpanded(nextExpanded: boolean) {
    setExpandedGroups(
      priceGroups.reduce<Record<string, boolean>>((accumulator, group) => {
        accumulator[group.key] = nextExpanded;
        return accumulator;
      }, {}),
    );
  }

  function openPriceDetail(price: CurrentPrice) {
    setSelectedPrice(price);
    setDetailCollapsed(false);
  }

  function openFinanceCard(item: MsrpFinanceObservation) {
    setSelectedFinanceObservation(item);
    setFinanceCardFlipped(false);
  }

  return (
    <section className={`crud-shell msrp-page-shell${selectedPrice ? " has-detail-dock" : ""}${selectedPrice && detailCollapsed ? " is-detail-dock-collapsed" : ""}`}>
      <CollapsibleDeckHero
        collapsed={heroCollapsed}
        onToggle={() => setHeroCollapsed((c) => !c)}
        expandedLabel="Expand MSRP overview"
        collapsedLabel="Collapse MSRP overview"
        expandedTitle="Expand MSRP overview"
        collapsedTitle="Collapse MSRP overview"
        className="header-card dashboard-hero crud-hero"
        head={(
          <>
            <div className="dashboard-hero-copy crud-hero-copy">
              <span className="page-kicker">06 / MSRP</span>
              <h1>Current Prices Deck</h1>
              <p>View saved MSRP prices or run Materialize to refresh the latest price snapshot.</p>
              <div className="dashboard-hero-inline-summary">
                <span className="selection-ribbon-label">Scope</span>
                <span className="selection-ribbon-value">
                  {countryFilter || "All countries"} · {brandFilter || "All brands"} · {modelFilter || "All models"}
                </span>
              </div>
            </div>
            <div className="dashboard-hero-actions crud-hero-actions">
              <div className={`hero-meta-block hero-meta-block-immersive${loading ? " is-loading" : ""}`}>
                <span className="hero-meta-label">Prices</span>
                <strong className="hero-meta-value">{prices.length}</strong>
                <span className="hero-meta-subvalue">Saved records</span>
              </div>
              <div className={`hero-meta-block hero-meta-block-immersive${loading ? " is-loading" : ""}`}>
                <span className="hero-meta-label">Countries</span>
                <strong className="hero-meta-value">{uniqueCountries}</strong>
                <span className="hero-meta-subvalue">Markets</span>
              </div>
              <div className={`hero-meta-block hero-meta-block-immersive${loading ? " is-loading" : ""}`}>
                <span className="hero-meta-label">Brands</span>
                <strong className="hero-meta-value">{uniqueBrands}</strong>
                <span className="hero-meta-subvalue">Brands</span>
              </div>
              <div className={`hero-meta-block hero-meta-block-immersive${loading ? " is-loading" : ""}`}>
                <span className="hero-meta-label">Price Alerts</span>
                <strong className="hero-meta-value">{priceAlertCount}</strong>
                <span className="hero-meta-subvalue">Price changes</span>
              </div>
              <div className={`hero-meta-block hero-meta-block-immersive${financeLoading ? " is-loading" : ""}`}>
                <span className="hero-meta-label">Monthly Offers</span>
                <strong className="hero-meta-value">{monthlyObservationCount}</strong>
                <span className="hero-meta-subvalue">finance observations</span>
              </div>
            </div>
          </>
        )}
        body={(
          <div className="dashboard-hero-rail">
            <div className="dashboard-hero-chip-row">
              <span className="dashboard-hero-chip">{countryFilter || "All countries"}</span>
              <span className="dashboard-hero-chip">{brandFilter || "All brands"}</span>
              <span className="dashboard-hero-chip">{modelFilter || "All models"}</span>
            </div>
            <div className="dashboard-hero-rail-actions">
              <button type="button" className="btn btn-sm btn-ghost" onClick={resetTextFilters}>Reset</button>
              <button
                type="button"
                className="btn btn-sm btn-secondary"
                onClick={() => {
                  if (textFiltersPending) {
                    commitTextFilters();
                    return;
                  }
                  void refreshPrices(appliedTextFilters);
                  void refreshFinanceObservations(appliedTextFilters);
                }}
              >
                Refresh
              </button>
              <button
                type="button"
                className="btn btn-sm btn-primary"
                disabled={materializing}
                onClick={handleMaterialize}
              >
                {materializing ? "Materializing…" : "Materialize"}
              </button>
            </div>
          </div>
        )}
      />

      <PageBannerStack
        items={[
          ...(error ? [{ id: "msrp-error", tone: "error" as const, title: "Could not load MSRP", message: error }] : []),
          ...(financeError ? [{ id: "msrp-finance-error", tone: "error" as const, title: "Could not load financing data", message: financeError }] : []),
          ...(notice ? [{ id: "msrp-notice", tone: "info" as const, message: notice }] : []),
        ]}
      />

      {materializeResult && (
        <div className="card crud-card admin-materialize-result">
          <div className="detail-section-head">
            <div>
              <div className="card-title">Materialize Result</div>
            </div>
            <button type="button" className="btn btn-sm btn-ghost" onClick={() => setMaterializeResult(null)}>Close</button>
          </div>
          <div className="admin-json-preview">
            <pre>{JSON.stringify(materializeResult, null, 2)}</pre>
          </div>
        </div>
      )}

      {/* ── Filters ─────────────────────────────── */}
      <div className="card crud-card">
        <div className="detail-section-head">
          <div><div className="card-title">Filter</div></div>
        </div>
        <div className="crud-toolbar-grid">
          <TextSearchFilters
            value={draftTextFilters}
            onChange={setTextFilterField}
            modelLabel="Model"
            modelPlaceholder="e.g. XC60 / Model 3"
          />
        </div>
        <p className="section-note">Country aliases such as Sweden, se and SE match the same market. Partial brand and model names are accepted. Filters apply 0.3 seconds after typing stops.</p>
      </div>

      {/* ── Prices Table ────────────────────────── */}
      <div className="card crud-table-card">
        <div className="detail-section-head">
          <div>
            <div className="card-title">Current Prices</div>
            <p className="section-note">Latest price snapshot by country, brand and model.{loading && prices.length > 0 ? " Updating results…" : ""}</p>
          </div>
          <div className="crud-table-toolbar">
            <div className="btn-group">
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                disabled={priceGroups.length === 0}
                onClick={() => setAllGroupsExpanded(true)}
              >
                Expand all
              </button>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                disabled={priceGroups.length === 0}
                onClick={() => setAllGroupsExpanded(false)}
              >
                Collapse all
              </button>
            </div>
            <div className="table-status-chip table-status-chip--compact">
              <span>Model Groups</span>
              <strong>{priceGroups.length}</strong>
              <span>{prices.length} prices</span>
            </div>
          </div>
        </div>

        {showLoadingOverlay && (
          <LoadingSurface mode="overlay" label="Loading" detail="Syncing current prices" kicker="MSRP" />
        )}

        <div className="table-wrapper">
          <table className="data-table">
            <thead>
              <tr>
                <th>Country</th>
                <th>Brand</th>
                <th>JATO Model</th>
                <th>JATO Trim</th>
                <th>JATO Powertrain</th>
                <th>Official Model</th>
                <th>MSRP (EUR)</th>
                <th>Monthly</th>
                <th>Currency</th>
                <th>Match</th>
                <th>Source</th>
                <th>Last Price Change</th>
                <th>Updated</th>
                <th></th>
              </tr>
            </thead>
            <tbody ref={tbodyRef}>
              {priceGroups.map((group) => {
                const expanded = isGroupExpanded(group);
                const latestUpdatedAt = group.items.reduce<string | null>((currentLatest, price) => {
                  const value = resolveUpdatedAtUtc(price);

                  if (!value) {
                    return currentLatest;
                  }

                  if (!currentLatest || value > currentLatest) {
                    return value;
                  }

                  return currentLatest;
                }, null);

                return (
                  <Fragment key={group.key}>
                    <tr className={`data-table-group-row${expanded ? " is-expanded" : ""}`}>
                      <td colSpan={14}>
                        <div className="data-table-group-cell">
                          <button
                            type="button"
                            className="data-table-group-toggle"
                            aria-expanded={expanded}
                            onClick={() => toggleGroup(group)}
                          >
                            <span className="data-table-group-toggle-mark">{expanded ? "-" : "+"}</span>
                            <span className="data-table-group-copy">
                              <span className="data-table-group-title">{englishLabel(group.country)} / {group.brand} / {group.model}</span>
                              <span className="data-table-group-subtitle">
                                {group.items.length} trims · {summarizeCurrentPriceTrims(group.items)}
                              </span>
                            </span>
                          </button>
                          <div className="data-table-group-meta">
                            <span className="data-table-group-pill">MSRP {formatCurrentPriceRange(group.items)}</span>
                            <span className="data-table-group-pill">Updated {formatCurrentPriceDate(latestUpdatedAt)}</span>
                          </div>
                        </div>
                      </td>
                    </tr>
                    {expanded && group.items.map((p) => {
                      const currentMsrpValue = resolveCurrentMsrpValue(p);
                      const lastPriceChangeAtUtc = resolveLastPriceChangeAtUtc(p);
                      const updatedAtUtc = resolveUpdatedAtUtc(p);
                      const priceFinanceObservations = getFinanceObservationsForCurrentPrice(financeObservations, p);
                      const bestFinanceObservation = priceFinanceObservations[0];

                      return (
                        <tr
                          key={p.id}
                          data-current-price-id={p.id}
                          className={selectedPrice?.id === p.id ? "is-selected" : ""}
                        >
                          <td>{englishLabel(p.country)}</td>
                          <td><strong>{p.brand}</strong></td>
                          <td>{p.jatoModel}</td>
                          <td>{p.jatoTrim}</td>
                          <td>{p.jatoPowertrain || "—"}</td>
                          <td>{p.officialModel}</td>
                          <td className="text-right"><strong>{formatCurrentPriceNumber(currentMsrpValue)}</strong></td>
                          <td>
                            {bestFinanceObservation ? (
                              <button
                                type="button"
                                className="btn btn-xs btn-secondary"
                                onClick={() => openFinanceCard(bestFinanceObservation)}
                              >
                                {formatFinanceMonthlyPayment(bestFinanceObservation)}
                              </button>
                            ) : (
                              <span className="review-table-muted">{financeLoading ? "Loading" : "—"}</span>
                            )}
                          </td>
                          <td>{p.currency}</td>
                          <td>
                            <span className={`badge ${getCurrentPriceMatchStatusBadgeClass(p.matchStatus)}`}>
                              {getCurrentPriceMatchStatusLabel(p.matchStatus)}
                            </span>
                          </td>
                          <td className="review-table-meta-cell">
                            <span className={`badge ${getCurrentPriceSourceBadgeClass(p)}`}>
                              {getCurrentPriceSourceTypeLabel(p)}
                            </span>
                            <strong>{formatCurrentPriceSourceMeta(p)}</strong>
                            {p.sourceUrl ? (
                              <a href={p.sourceUrl} target="_blank" rel="noreferrer" className="review-table-link">
                                {formatSourceLink(p.sourceUrl)}
                              </a>
                            ) : (
                              <span className="review-table-muted">No source URL</span>
                            )}
                          </td>
                          <td>{formatCurrentPriceDate(lastPriceChangeAtUtc)}</td>
                          <td>{formatCurrentPriceDate(updatedAtUtc)}</td>
                          <td><button type="button" className="btn btn-xs btn-ghost" onClick={() => openPriceDetail(p)}>Details</button></td>
                        </tr>
                      );
                    })}
                  </Fragment>
                );
              })}
              {prices.length === 0 && !loading && (
                <tr><td colSpan={14}><div className="crud-empty-state">No prices yet. Run Materialize first.</div></td></tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* ── Detail Drawer ───────────────────────── */}
      {selectedPrice && (
        <div ref={detailDockRef} className={`card crud-card admin-detail-drawer review-detail-dock${detailCollapsed ? " is-collapsed" : ""}`}>
          <div className="detail-section-head review-detail-dock-head">
            <div>
              <div className="card-title">Price Detail</div>
              <p className="section-note">{selectedPrice.brand} {selectedPrice.jatoModel} — {englishLabel(selectedPrice.country)}</p>
            </div>
            <div className="review-detail-dock-actions">
              <ModelFilm brand={selectedPrice.brand} model={selectedPrice.jatoModel}
                powertrain={selectedPrice.jatoPowertrain ?? selectedPrice.officialPowertrain} />
              {selectedPrice.sourceUrl && (
                <a href={selectedPrice.sourceUrl} target="_blank" rel="noreferrer" className="btn btn-sm btn-ghost">
                  Source URL
                </a>
              )}
              <button
                type="button"
                className="btn btn-sm btn-danger"
                disabled={remapping}
                onClick={() => {
                  void handleReturnToReview();
                }}
              >
                {remapping ? "Returning to review…" : "Return to review"}
              </button>
              <button
                type="button"
                className="btn btn-sm btn-secondary"
                onClick={() => setDetailCollapsed((current) => !current)}
              >
                {detailCollapsed ? "Expand" : "Collapse"}
              </button>
              <button type="button" className="btn btn-sm btn-ghost" onClick={() => { setSelectedPrice(null); setDetailCollapsed(false); }}>Close</button>
            </div>
          </div>

          {!detailCollapsed && (
            <div ref={detailBodyRef} className="review-detail-dock-body">
              <div className="admin-detail-grid">
            <div className="admin-detail-item">
              <span className="admin-detail-label">Country</span>
              <span className="admin-detail-value">{englishLabel(selectedPrice.country)}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Brand</span>
              <span className="admin-detail-value">{selectedPrice.brand}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">JATO Model</span>
              <span className="admin-detail-value">{selectedPrice.jatoModel}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">JATO Trim</span>
              <span className="admin-detail-value">{selectedPrice.jatoTrim}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Official Model</span>
              <span className="admin-detail-value">{selectedPrice.officialModel}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Official Trim</span>
              <span className="admin-detail-value">{selectedPrice.officialTrim || "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Official Edition</span>
              <span className="admin-detail-value">{selectedPrice.officialEdition || "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">JATO Powertrain</span>
              <span className="admin-detail-value">{selectedPrice.jatoPowertrain || "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Official Powertrain</span>
              <span className="admin-detail-value">{selectedPrice.officialPowertrain || "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">MSRP (EUR)</span>
              <span className="admin-detail-value"><strong>{formatCurrentPriceNumber(resolveCurrentMsrpValue(selectedPrice))}</strong></span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Source MSRP</span>
              <span className="admin-detail-value">{selectedPrice.sourceMsrpValue != null ? `${formatCurrentPriceNumber(selectedPrice.sourceMsrpValue)} ${selectedPrice.sourceCurrency || ""}` : "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Currency</span>
              <span className="admin-detail-value">{selectedPrice.currency}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">FX Rate → EUR</span>
              <span className="admin-detail-value">{selectedPrice.fxRateToEur != null ? `${selectedPrice.fxRateToEur.toFixed(6)} (${selectedPrice.fxSource || "—"})` : "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">FX Date</span>
              <span className="admin-detail-value">{selectedPrice.fxRateAsOfDate || "—"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Tax Included</span>
              <span className="admin-detail-value">{selectedPrice.taxIncluded ? "Yes" : "No"}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Match Confidence</span>
              <span className="admin-detail-value">{(selectedPrice.matchConfidence * 100).toFixed(1)}%</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Match Status</span>
              <span className={`badge ${getCurrentPriceMatchStatusBadgeClass(selectedPrice.matchStatus)}`}>
                {getCurrentPriceMatchStatusLabel(selectedPrice.matchStatus)}
              </span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Source Type</span>
              <span className={`badge ${getCurrentPriceSourceBadgeClass(selectedPrice)}`}>
                {getCurrentPriceSourceTypeLabel(selectedPrice)}
              </span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Source Code</span>
              <span className="admin-detail-value">{formatCurrentPriceSourceMeta(selectedPrice)}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Source URL</span>
              <span className="admin-detail-value">
                {selectedPrice.sourceUrl ? <a href={selectedPrice.sourceUrl} target="_blank" rel="noreferrer">Open source</a> : "—"}
              </span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Last Price Change</span>
              <span className="admin-detail-value">{formatCurrentPriceDate(resolveLastPriceChangeAtUtc(selectedPrice))}</span>
            </div>
            <div className="admin-detail-item">
              <span className="admin-detail-label">Updated</span>
              <span className="admin-detail-value">{formatCurrentPriceDate(resolveUpdatedAtUtc(selectedPrice))}</span>
            </div>
              </div>

              <div className="detail-section-head">
                <div>
                  <div className="card-title">Monthly / Finance Offers</div>
                  <p className="section-note">Finance observations matched by country, brand and model with official source links.</p>
                </div>
              </div>

              {selectedPriceFinanceObservations.length > 0 ? (
                <div className="admin-detail-grid">
                  {selectedPriceFinanceObservations.slice(0, 6).map((item) => (
                    <button
                      key={item.financeObservationId}
                      type="button"
                      className="admin-detail-item msrp-finance-detail-card"
                      onClick={() => openFinanceCard(item)}
                    >
                      <span className="admin-detail-label">{getFinanceObservationLabel(item)}</span>
                      <span className="admin-detail-value">
                        <strong>{formatFinanceMonthlyPayment(item)}</strong>
                      </span>
                      <span className="review-table-muted">
                        {item.termMonths ? `${item.termMonths} mo` : "Term -"} · {item.annualMileageLimit ? `${formatFinanceNumber(item.annualMileageLimit)} km/y` : "Mileage -"}
                      </span>
                    </button>
                  ))}
                </div>
              ) : (
                <div className="crud-empty-state">
                  {financeLoading ? "Matching monthly payments" : "No matching payment, lease or finance observations for this price"}
                </div>
              )}

              <div className="detail-section-head">
                <div>
                  <div className="card-title">Price History</div>
                  <p className="section-note">Price periods are grouped by validity dates. Confirming an unchanged price updates the date without creating a new period.</p>
                </div>
              </div>

              {priceHistoryError && <div className="alert alert-error">{priceHistoryError}</div>}

              {priceHistoryLoading ? (
                <LoadingSurface mode="inline" label="Loading price history" detail="Syncing price periods" kicker="MSRP" />
              ) : (
                <div className="price-history-visual-stack">
                  <div className="price-history-visual-card">
                    <PriceHistoryTimeline entries={priceHistory} />
                  </div>
                  <div className="table-wrapper">
                    <table className="data-table">
                      <thead>
                        <tr>
                          <th>Validity Window</th>
                          <th>MSRP</th>
                          <th>Source MSRP</th>
                          <th>Started By</th>
                          <th>Ended By</th>
                        </tr>
                      </thead>
                      <tbody>
                        {priceHistory.map((entry) => (
                          <tr key={entry.id}>
                            <td>{formatPriceHistoryWindow(entry)}</td>
                            <td>{formatCurrentPriceNumber(entry.msrpValue)} {entry.currency}</td>
                            <td>{formatCurrentPriceNumber(entry.sourceMsrpValue)} {entry.sourceCurrency}</td>
                            <td>{entry.startedByObservationId}</td>
                            <td>{entry.endedByObservationId || "Current"}</td>
                          </tr>
                        ))}
                        {priceHistory.length === 0 && (
                          <tr>
                            <td colSpan={5}>
                              <div className="crud-empty-state">No price history available</div>
                            </td>
                          </tr>
                        )}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
      )}

      {selectedFinanceObservation && (
        <div
          ref={financeOverlayRef}
          className="msrp-finance-overlay"
          role="presentation"
          onClick={() => setSelectedFinanceObservation(null)}
        >
          <div
            className={`msrp-finance-flip-card${financeCardFlipped ? " is-flipped" : ""}`}
            role="dialog"
            aria-modal="true"
            aria-label="Monthly finance observation"
            onClick={(event) => event.stopPropagation()}
          >
            <div ref={financeCardInnerRef} className="msrp-finance-flip-inner">
              <section className="msrp-finance-flip-face msrp-finance-flip-front">
                <div className="detail-section-head">
                  <div>
                    <span className="page-kicker">{englishLabel(selectedFinanceObservation.country)} / {getFinanceObservationLabel(selectedFinanceObservation)}</span>
                    <h3>{getFinanceObservationModelLabel(selectedFinanceObservation)}</h3>
                  </div>
                  <button type="button" className="btn btn-sm btn-ghost" onClick={() => setSelectedFinanceObservation(null)}>Close</button>
                </div>
                <div className="msrp-finance-flip-hero-value">
                  {formatFinanceMonthlyPayment(selectedFinanceObservation)}
                  <span>/ month</span>
                </div>
                <div className="admin-detail-grid">
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Original monthly</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.monthlyPayment, selectedFinanceObservation.currency)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Down payment</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.downPayment, selectedFinanceObservation.currency)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Term</span>
                    <span className="admin-detail-value">{selectedFinanceObservation.termMonths ? `${selectedFinanceObservation.termMonths} months` : "-"}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Mileage</span>
                    <span className="admin-detail-value">{selectedFinanceObservation.annualMileageLimit ? `${formatFinanceNumber(selectedFinanceObservation.annualMileageLimit)} km/y` : "-"}</span>
                  </div>
                </div>
                <div className="msrp-finance-flip-actions">
                  <button type="button" className="btn btn-sm btn-secondary" onClick={() => setFinanceCardFlipped(true)}>Terms</button>
                  {selectedFinanceObservation.sourceUrl ? (
                    <a href={selectedFinanceObservation.sourceUrl} target="_blank" rel="noreferrer" className="btn btn-sm btn-ghost">Source URL</a>
                  ) : null}
                </div>
              </section>

              <section className="msrp-finance-flip-face msrp-finance-flip-back">
                <div className="detail-section-head">
                  <div>
                    <span className="page-kicker">Offer terms</span>
                    <h3>{selectedFinanceObservation.officialModel} {selectedFinanceObservation.officialTrim}</h3>
                  </div>
                  <button type="button" className="btn btn-sm btn-ghost" onClick={() => setSelectedFinanceObservation(null)}>Close</button>
                </div>
                <div className="admin-detail-grid">
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">APR</span>
                    <span className="admin-detail-value">{selectedFinanceObservation.apr !== null ? `${formatFinanceNumber(selectedFinanceObservation.apr, 2)}%` : "-"}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Effective APR</span>
                    <span className="admin-detail-value">{selectedFinanceObservation.effectiveApr !== null ? `${formatFinanceNumber(selectedFinanceObservation.effectiveApr, 2)}%` : "-"}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Balloon</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.balloonPayment, selectedFinanceObservation.currency)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Total payable</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.totalAmountPayable, selectedFinanceObservation.currency)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Subsidy</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.subsidyAmountEur)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Net after subsidy</span>
                    <span className="admin-detail-value">{formatFinanceCurrency(selectedFinanceObservation.netPriceAfterSubsidyEur)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Valid until</span>
                    <span className="admin-detail-value">{formatFinanceDate(selectedFinanceObservation.offerValidUntil)}</span>
                  </div>
                  <div className="admin-detail-item">
                    <span className="admin-detail-label">Observed</span>
                    <span className="admin-detail-value">{formatFinanceDate(selectedFinanceObservation.observedAtUtc)}</span>
                  </div>
                </div>
                <div className="msrp-finance-flip-actions">
                  <button type="button" className="btn btn-sm btn-secondary" onClick={() => setFinanceCardFlipped(false)}>Monthly</button>
                  {selectedFinanceObservation.sourceUrl ? (
                    <a href={selectedFinanceObservation.sourceUrl} target="_blank" rel="noreferrer" className="btn btn-sm btn-ghost">Source URL</a>
                  ) : null}
                </div>
              </section>
            </div>
          </div>
        </div>
      )}

    </section>
  );
}
