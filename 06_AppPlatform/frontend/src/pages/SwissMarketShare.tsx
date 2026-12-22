import { useEffect, useState, type ReactElement } from "react";
import { request } from "../api/core";

type Metric = { units: number | null; market: number | null };
type Segment = Metric & {
  segment: string | null;
  powertrains: (Metric & { name: string | null })[];
};
type Model = { make: string | null; model: string; units: number | null; segments: Segment[] };
type Report = { market: number | null; shares: Model[] | null };

function share({ units, market }: Metric): string {
  if (units == null || market == null) return "— · 记录不全";
  if (!market) return "— · 市场为零";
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
  if (limitExceeded) return <small>市占率对比最多选择 20 个车型。</small>;
  if (!current) return <small role="status">正在计算车型市占率…</small>;
  const data = current.data;
  if (!data) return <small role="alert">市占率暂时无法读取，地图仍可使用。</small>;
  if (!data.shares) return <small>{start === period ? "本月" : "所选时段"}缺少车型、细分市场或动力明细，无法计算市占率。</small>;
  if (!data.shares.length) return <small>本区域没有符合筛选的乘用车记录，不按零份额处理。</small>;
  const [first] = data.shares;
  const multiple = data.shares.length > 1;
  return <details className="swiss-match">
    <summary>
      <strong>车型市占率 · {canton || "瑞士 26 州"} · {start !== period && start + " — "}{period}</strong>
      {!multiple
        ? <span>{first.make} {first.model} · 总 MS {share({ units: first.units, market: data.market })}</span>
        : <span>共 {data.shares.length} 款 · 展开比较各级别与动力</span>}
    </summary>
    {data.shares.map(model => <div key={JSON.stringify([model.make, model.model])}>
      {multiple && <b>{model.make} {model.model} · 总 MS {share({ units: model.units, market: data.market })}</b>}
      {model.segments.map(segment => <div key={segment.segment}>
        <b>{segment.segment || "未标注级别"} · 同级 MS {share(segment)}</b>
        {segment.powertrains.map(engine => <span key={engine.name}>
          {engine.name || "未标注动力"} · 同级同动力 MS {share(engine)}
        </span>)}
      </div>)}
    </div>)}
    <small>筛选车型上牌量 / 同期同区域乘用车上牌量。分母按全市场、同级或同级同动力计算，不受品牌和车型筛选影响。全国须有 26 州记录，缺州时可选州核对。</small>
  </details>;
}
