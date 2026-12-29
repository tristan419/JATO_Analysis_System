import { useEffect, useState, type ReactElement } from "react";
import { getNiceTickValues } from "recharts";
import type { AssetCatalog } from "../../types/materialAssets";
import { useAssetImage } from "./materialAssetImage";
import "./BomPriceChart.css";

type Quote = { version: string; template: string; price: number };
type PriceModel = {
  key: string; brand: string; modelName: string; powertrain: string; color: string;
  templates: string[];
  markets: { country: string; prices: Quote[] }[];
};
type Props = {
  models: PriceModel[];
  countries: string[];
  photoScope?: string;
  loadPhotoCatalog?: () => Promise<AssetCatalog>;
};

function ModelPhoto({ model, catalog, scope }: { model: PriceModel; catalog: AssetCatalog; scope: string }): ReactElement | null {
  const keys = new Set(catalog.materials.filter(m => m.brand === model.brand &&
    m.modelName === model.modelName && model.templates.includes(m.bomTemplate)).map(m => m.key));
  const albums = new Set(catalog.bindings.filter(b => b.kind === "exterior" && keys.has(b.materialKey)).map(b => b.groupId));
  const file = catalog.groups.find(g => g.kind === "exterior" && albums.has(g.id) && g.files.length)?.files[0];
  const { url } = useAssetImage(file?.id, scope);
  return url ? <img src={url} alt="" /> : null;
}

function endpoint(quotes: Quote[], price: number): ReactElement {
  const names = [...new Set(quotes.filter(q => q.price === price).map(q => q.version))];
  return <span><small>{names.join(" / ")}</small><strong>{price.toLocaleString()}</strong></span>;
}

export function BomPriceChart({ models, countries, photoScope, loadPhotoCatalog }: Props): ReactElement {
  const [catalog, setCatalog] = useState<AssetCatalog | null>(null);
  const [market, setMarket] = useState("");
  useEffect(() => {
    if (!loadPhotoCatalog || !photoScope) return;
    let active = true;
    void loadPhotoCatalog().then(data => { if (active) setCatalog(data); }).catch(() => { /* Photos are optional. */ });
    return () => { active = false; };
  }, [loadPhotoCatalog, photoScope]);

  const selected = countries.includes(market) ? market : "";
  const columns = models.map(model => ({
    ...model, markets: model.markets.filter(m => !selected || m.country === selected),
  }));
  const values = columns.flatMap(model => model.markets.flatMap(m => m.prices.map(q => q.price)));
  const min = Math.min(...values), max = Math.max(...values);
  const ticks = values.length ? getNiceTickValues(min === max ? [min * 0.95, max * 1.05] : [min, max], 6, false) : [];
  const position = (price: number): number => 100 * (price - ticks[0]) / (ticks[ticks.length - 1] - ticks[0]);
  return <section className="bom-prices" aria-label="FOB price chart">
    <header>
      <strong>FOB · EUR</strong>
      <span>Latest saved period or default · Paused and unconfirmed prices excluded</span>
      {countries.length > 1 && <select aria-label="Chart country" value={selected} onChange={e => setMarket(e.target.value)}>
        <option value="">Compare all ({countries.length})</option>
        {countries.map(country => <option key={country}>{country}</option>)}
      </select>}
    </header>
    {!values.length ? <p>No confirmed FOB prices for this selection.</p> :
      <div className="bom-price-scroll">
        <div className="bom-price-track">
          <div className="bom-price-axis" aria-hidden="true">
            {ticks.map(tick => <span key={tick} style={{ bottom: `${position(tick)}%` }}>{tick.toLocaleString()}</span>)}
          </div>
          <div className="bom-price-grid" aria-hidden="true">
            {ticks.map(tick => <i key={tick} style={{ bottom: `${position(tick)}%` }} />)}
          </div>
          {columns.map(model => <div className="bom-price-model" key={model.key}>
            <div className="bom-price-markets">
              {model.markets.map(({ country, prices }) => {
                const low = prices[0]?.price, high = prices[prices.length - 1]?.price;
                const details = prices.map(q => `${q.version} · ${q.price.toLocaleString()} EUR · ${q.template}`).join("\n");
                return <div key={country} className="bom-price-market" tabIndex={0} role="group"
                  aria-label={`${model.modelName} · ${country}: ${details || "No price"}`} title={details || "No price"}>
                  <b>{country}</b>
                  {!prices.length ? "—" : <div className="bom-price-band" style={{
                    background: model.color, bottom: `${position(low)}%`, height: `${position(high) - position(low)}%`,
                  }}>
                    {endpoint(prices, high)}
                    {low !== high && endpoint(prices, low)}
                  </div>}
                </div>;
              })}
            </div>
            <div className="bom-price-caption">
              <span style={{ background: model.color }} />
              {model.modelName || model.brand}
              {!model.modelName.toUpperCase().split(/\s+/).includes(model.powertrain) && ` · ${model.powertrain}`}
              {catalog && photoScope && loadPhotoCatalog && <ModelPhoto model={model} catalog={catalog} scope={photoScope} />}
            </div>
          </div>)}
        </div>
      </div>}
  </section>;
}
