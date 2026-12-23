import { useEffect, useState, type ReactElement } from "react";
import { request } from "../api/core";

type Metric = { units: number | null; market: number | null };
type Segment = Metric & {
  segment: string | null;
  powertrains: (Metric & { name: string | null })[];
};
type Model = { make: string | null; model: string; units: number | null; segments: Segment[] };
type Report = { market: number | null; shares: Model[] | null };

export function segmentLabel(value: string): string {
  return value.replace(/\s*及以上$/, " and above");
}

function share({ units, market }: Metric): string {
  if (units == null || market == null) return "— · Incomplete data";
  if (!market) return "— · No registrations";
  return (100 * units / market).toFixed(2) + "% · " + units.toLocaleString("en-US") + " / " + market.toLocaleString("en-US");
}

export function SwissMarketShare({ period, start = period, canton, filters, bev }: {
  period: string; start?: string; canton: string; filters: Partial<Record<string, string[]>>; bev: boolean;
}): ReactElement {
  const params = new URLSearchParams({ share_period: period });
  if (start !== period) params.set("share_start", start);
  if (canton) params.set("share_canton", canton);
  const path = "/market-scan/swiss-regions/query?" + params;
  const body = JSON.stringify(bev ? { ...filters, powertrain: ["BEV"] } : filters);
  const limitExceeded = (filters.model?.length ?? 0) > 20;
  const [result, setResult] = useState<{ path: string; body: string; data?: Report }>();
  useEffect(() => {
    if (limitExceeded) return;
    const controller = new AbortController();
    void request<Report>(path, { method: "POST", signal: controller.signal, body }).then(data => {
      if (!controller.signal.aborted) setResult({ path, body, data });
    }).catch(() => {
      if (!controller.signal.aborted) setResult({ path, body });
    });
    return () => controller.abort();
  }, [path, body, limitExceeded]);

  const current = result?.path === path && result.body === body ? result : undefined;
  if (limitExceeded) return <small>Select up to 20 models.</small>;
  if (!current) return <small role="status">Calculating market share…</small>;
  const data = current.data;
  if (!data) return <small role="alert">Market share unavailable.</small>;
  if (!data.shares) return <small>Incomplete model, segment or powertrain data.</small>;
  if (!data.shares.length) return <small>No matching passenger car registrations.</small>;
  const [first] = data.shares;
  const multiple = data.shares.length > 1;
  return <details className="swiss-match">
    <summary>
      <strong>Market share · {canton || "Switzerland"} · {start !== period && start + " — "}{period}</strong>
      {!multiple
        ? <span>{first.make} {first.model} · Overall {share({ units: first.units, market: data.market })}</span>
        : <span>Compare {data.shares.length} models</span>}
    </summary>
    {data.shares.map(model => <div key={JSON.stringify([model.make, model.model])}>
      {multiple && <b>{model.make} {model.model} · Overall {share({ units: model.units, market: data.market })}</b>}
      {model.segments.map(segment => <div key={segment.segment}>
        <b>{segment.segment ? segmentLabel(segment.segment) : "Unknown segment"} · Segment {share(segment)}</b>
        {segment.powertrains.map(engine => <span key={engine.name}>
          {engine.name || "Unknown powertrain"} · Within segment and powertrain {share(engine)}
        </span>)}
      </div>)}
    </div>)}
    <small>Based on all passenger car registrations in the same period and area, across all brands.</small>
  </details>;
}
