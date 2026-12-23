import type { SlideLayoutSettings } from "../utils/slideLayout";
import { SLIDE_LAYOUT_LIMITS } from "../utils/slideLayout";

const CONTROL_CONFIG: Array<{
  key: keyof SlideLayoutSettings;
  label: string;
  hint: string;
}> = [
  { key: "paddingX", label: "Horizontal padding", hint: "Space on each side of the canvas" },
  { key: "paddingY", label: "Vertical padding", hint: "Space above and below the canvas" },
  { key: "frameGap", label: "Header gap", hint: "Space between header and body" },
  { key: "headGap", label: "Title gap", hint: "Space between title and tags" },
  { key: "bodyGap", label: "Body gap", hint: "Space between KPIs and content" },
  { key: "contentGap", label: "Block gap", hint: "Space between content blocks" },
];

export function SlideLayoutEditor({
  value,
  onChange,
  onReset,
}: {
  value: SlideLayoutSettings;
  onChange: (patch: Partial<SlideLayoutSettings>) => void;
  onReset: () => void;
}) {
  return (
    <section className="slide-layout-editor">
      <div className="slide-layout-editor-head">
        <div>
          <strong>Layout Edit</strong>
          <p>These settings adjust slide spacing only. Content limits stay the same.</p>
        </div>
        <button type="button" className="btn btn-ghost btn-sm" onClick={onReset}>
          Reset layout
        </button>
      </div>
      <div className="slide-layout-editor-grid">
        {CONTROL_CONFIG.map((control) => {
          const bounds = SLIDE_LAYOUT_LIMITS[control.key];
          const currentValue = value[control.key];
          return (
            <label key={control.key} className="slide-layout-control">
              <span className="slide-layout-control-head">
                <strong>{control.label}</strong>
                <span>{currentValue}px</span>
              </span>
              <input
                type="range"
                min={bounds.min}
                max={bounds.max}
                step={1}
                value={currentValue}
                onChange={(event) => onChange({ [control.key]: Number(event.target.value) })}
              />
              <small>{control.hint}</small>
            </label>
          );
        })}
      </div>
    </section>
  );
}
