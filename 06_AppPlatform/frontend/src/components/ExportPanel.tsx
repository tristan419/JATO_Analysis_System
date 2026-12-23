import { useEffect, useMemo, useState } from "react";

import { DebouncedNumberInput } from "./deckControls";
import {
  DEFAULT_LABEL_MODES,
  LABEL_MODE_LABELS,
  LABEL_OVERLAP_STRATEGIES,
  LABEL_POSITIONS,
  PALETTES,
  TICK_FORMATS,
  collectExportSeriesNamesFromGraphDiv,
  downloadPng,
  getExportPalette,
  getSeriesDefaultColor,
  normalizeExportLabelStrategy,
  resolveLabelFontSize,
  type ExportLabelMode,
  type ExportLabelOverlapStrategy,
  type ExportSettings,
} from "./ExportPanelHelpers";

export * from "./ExportPanelHelpers";

interface Props {
  value: ExportSettings;
  onChange: (s: ExportSettings) => void;
  graphDiv?: HTMLElement | null;
  seriesNames?: string[];
  labelModeOptions?: ExportLabelMode[];
  showExportButton?: boolean;
  showDimensionControls?: boolean;
  showLabelStrategyControl?: boolean;
  collapsible?: boolean;
  defaultOpen?: boolean;
}

export function ExportPanel({
  value: s,
  onChange,
  graphDiv,
  seriesNames,
  labelModeOptions,
  showExportButton = true,
  showDimensionControls = true,
  showLabelStrategyControl = true,
  collapsible = true,
  defaultOpen = false,
}: Props) {
  const [open, setOpen] = useState(defaultOpen);
  const set = <K extends keyof ExportSettings>(k: K, v: ExportSettings[K]) => onChange({ ...s, [k]: v });
  const resolvedLabelModes = labelModeOptions && labelModeOptions.length > 0 ? labelModeOptions : DEFAULT_LABEL_MODES;
  const safeLabelMode = resolvedLabelModes.includes(s.dataLabelMode) ? s.dataLabelMode : "off";
  const safeLabelStrategy = normalizeExportLabelStrategy(s.dataLabelOverlapStrategy);
  const resolvedSeriesNames = useMemo(
    () => seriesNames ?? collectExportSeriesNamesFromGraphDiv(graphDiv),
    [graphDiv, seriesNames],
  );
  const bodyOpen = !collapsible || open;

  useEffect(() => {
    if (safeLabelMode !== s.dataLabelMode) {
      onChange({ ...s, dataLabelMode: safeLabelMode });
    }
  }, [onChange, s, safeLabelMode]);

  return (
    <div className={`export-panel${collapsible ? "" : " export-panel--static"}`}>
      {collapsible ? (
        <button type="button" className="btn btn-sm btn-secondary" onClick={() => setOpen(!open)}>
          {open ? "▾ Hide export settings" : "▸ Export settings"}
        </button>
      ) : null}
      {bodyOpen ? (
        <div className="export-panel-body">
          <div className="export-row">
            <label><input type="checkbox" checked={s.showXGrid} onChange={e => set("showXGrid", e.target.checked)} /> X gridlines</label>
            <label><input type="checkbox" checked={s.showYGrid} onChange={e => set("showYGrid", e.target.checked)} /> Y gridlines</label>
            <label><input type="checkbox" checked={s.showAxisLine} onChange={e => set("showAxisLine", e.target.checked)} /> Axis lines</label>
            <label><input type="checkbox" checked={s.showLegend} onChange={e => set("showLegend", e.target.checked)} /> Legend</label>
          </div>
          <div className="export-row">
            <div className="filter-group"><label>Legend position</label>
              <select value={s.legendPosition} onChange={e => set("legendPosition", e.target.value as ExportSettings["legendPosition"])}>
                <option value="right">Right</option><option value="top">Top</option>
                <option value="bottom">Bottom</option><option value="left">Left</option>
              </select>
            </div>
            <div className="filter-group"><label>Palette</label>
              <select value={s.colorScheme} onChange={e => set("colorScheme", e.target.value)}>
                {Object.keys(PALETTES).map(k => <option key={k} value={k}>{k}</option>)}
              </select>
            </div>
            <div className="filter-group"><label>Font size</label>
              <DebouncedNumberInput
                value={s.fontSize}
                min={8}
                max={24}
                style={{ width: 50 }}
                onCommit={(value) => {
                  if (value !== null) set("fontSize", value);
                }}
              />
            </div>
            <div className="filter-group"><label>Label size</label>
              <DebouncedNumberInput
                value={resolveLabelFontSize(s)}
                min={7}
                max={28}
                style={{ width: 50 }}
                onCommit={(value) => {
                  if (value !== null) set("labelFontSize", value);
                }}
              />
            </div>
          </div>
          <div className="export-row">
            <div className="filter-group"><label>X-axis format</label>
              <select value={s.xTickFormat} onChange={e => set("xTickFormat", e.target.value)}>
                {TICK_FORMATS.map(f => <option key={f.v} value={f.v}>{f.l}</option>)}
              </select>
            </div>
            <div className="filter-group"><label>Y-axis format</label>
              <select value={s.yTickFormat} onChange={e => set("yTickFormat", e.target.value)}>
                {TICK_FORMATS.map(f => <option key={f.v} value={f.v}>{f.l}</option>)}
              </select>
            </div>
          </div>
          <div className="export-row">
            <div className="filter-group"><label>Background</label>
              <input type="color" value={s.paperBg} onChange={e => set("paperBg", e.target.value)} />
            </div>
            <div className="filter-group"><label>Plot background</label>
              <input type="color" value={s.plotBg} onChange={e => set("plotBg", e.target.value)} />
            </div>
            <div className="filter-group"><label>Grid colour</label>
              <input type="color" value={s.gridColor} onChange={e => set("gridColor", e.target.value)} />
            </div>
            <div className="filter-group"><label>Axis colour</label>
              <input type="color" value={s.axisColor} onChange={e => set("axisColor", e.target.value)} />
            </div>
          </div>
          <div className="export-row">
            <div className="filter-group"><label>Title</label>
              <input type="text" value={s.chartTitle} placeholder="Chart title" style={{ width: 140 }}
                onChange={e => set("chartTitle", e.target.value)} />
            </div>
            <div className="filter-group"><label>X-axis title</label>
              <input type="text" value={s.xTitle} placeholder="X-axis" style={{ width: 100 }}
                onChange={e => set("xTitle", e.target.value)} />
            </div>
            <div className="filter-group"><label>Y-axis title</label>
              <input type="text" value={s.yTitle} placeholder="Y-axis" style={{ width: 100 }}
                onChange={e => set("yTitle", e.target.value)} />
            </div>
          </div>
          {showDimensionControls ? (
            <div className="export-row">
              <div className="filter-group"><label>Export width</label>
                <DebouncedNumberInput
                  value={s.exportWidth}
                  min={400}
                  max={2400}
                  step={100}
                  style={{ width: 70 }}
                  onCommit={(value) => {
                    if (value !== null) set("exportWidth", value);
                  }}
                />
              </div>
              <div className="filter-group"><label>Export height</label>
                <DebouncedNumberInput
                  value={s.exportHeight}
                  min={300}
                  max={1800}
                  step={100}
                  style={{ width: 70 }}
                  onCommit={(value) => {
                    if (value !== null) set("exportHeight", value);
                  }}
                />
              </div>
            </div>
          ) : null}
          <div className="export-row">
            <div className="filter-group"><label>Data labels</label>
              <select value={safeLabelMode} onChange={e => set("dataLabelMode", e.target.value as ExportLabelMode)}>
                {resolvedLabelModes.map(m => <option key={m} value={m}>{LABEL_MODE_LABELS[m] ?? m}</option>)}
              </select>
            </div>
            <div className="filter-group"><label>Label position</label>
              <select value={s.dataLabelPosition} onChange={e => set("dataLabelPosition", e.target.value)}>
                {LABEL_POSITIONS.map(p => <option key={p} value={p}>{p === "auto" ? "Auto" : p}</option>)}
              </select>
            </div>
            {showLabelStrategyControl ? (
              <div className="filter-group"><label>Label strategy</label>
                <select
                  value={safeLabelStrategy}
                  onChange={e => set("dataLabelOverlapStrategy", e.target.value as ExportLabelOverlapStrategy)}
                >
                  {LABEL_OVERLAP_STRATEGIES.map(item => (
                    <option key={item.value} value={item.value}>{item.label}</option>
                  ))}
                </select>
              </div>
            ) : null}
            <div className="filter-group"><label>Decimal places</label>
              <DebouncedNumberInput
                value={s.decimalPlaces}
                min={0}
                max={4}
                style={{ width: 50 }}
                onCommit={(value) => {
                  if (value !== null) set("decimalPlaces", value);
                }}
              />
            </div>
          </div>
          {resolvedSeriesNames.length > 0 && resolvedSeriesNames.length <= 30 && (
            <div className="export-row" style={{flexWrap:"wrap",gap:4}}>
              <span style={{width:"100%",fontSize:12,color:"var(--c-text-muted)"}}>Series colours</span>
              {resolvedSeriesNames.map((name, i) => (
                <label key={name} style={{display:"inline-flex",alignItems:"center",gap:2,fontSize:11}}>
                  <input type="color"
                    value={s.seriesColors[name] ?? getSeriesDefaultColor(name, getExportPalette(s.colorScheme)[i % getExportPalette(s.colorScheme).length])}
                    onChange={e => set("seriesColors", { ...s.seriesColors, [name]: e.target.value })}
                    style={{width:20,height:20,padding:0,border:"none"}} />
                  {name}
                </label>
              ))}
            </div>
          )}
          {showExportButton ? (
            <div className="export-row">
              <button className="btn btn-primary" onClick={() => { void downloadPng(graphDiv ?? null, s); }}
                disabled={!graphDiv}>📷 Export PNG</button>
            </div>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}
