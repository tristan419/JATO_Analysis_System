import { useState, type FormEventHandler, type ReactNode } from "react";

import "./BomEditPanel.css";

export type BomEditCountryOption = {
  code: string;
  paymentTerm?: string;
  hasFob: boolean;
  selected: boolean;
  title: string;
  onToggle: (checked: boolean) => void;
};

export type BomEditSaveMessage = {
  kind: "success" | "error";
  text: string;
};

type BomEditPanelProps = {
  canAdjustFobs: boolean;
  supportsPhases?: boolean;
  onSubmit: FormEventHandler<HTMLFormElement>;
  productFields: ReactNode;
  lifecycle: ReactNode;
  countries: BomEditCountryOption[];
  selectedCountryCount: number;
  fobDeltaEur: string;
  fobSaving: boolean;
  fobError?: string | null;
  onFobDeltaChange: (value: string) => void;
  onApplyFobDelta: (deltaEur?: number, phaseStart?: string) => void;
  onSelectFilledCountries: () => void;
  onSelectUnfilledCountries: () => void;
  onSelectAllCountries: () => void;
  onClearCountries: () => void;
  onSelectPaymentGroup: (codes: string[]) => void;
  noteKey: string;
  noteDefaultValue: string;
  saveMessage?: BomEditSaveMessage | null;
  onCopyMaterial?: () => void;
  isSavingProduct: boolean;
};

export function BomEditPanel({
  canAdjustFobs,
  supportsPhases = false,
  onSubmit,
  productFields,
  lifecycle,
  countries,
  selectedCountryCount,
  fobDeltaEur,
  fobSaving,
  fobError,
  onFobDeltaChange,
  onApplyFobDelta,
  onSelectFilledCountries,
  onSelectUnfilledCountries,
  onSelectAllCountries,
  onClearCountries,
  onSelectPaymentGroup,
  noteKey,
  noteDefaultValue,
  saveMessage,
  onCopyMaterial,
  isSavingProduct,
}: BomEditPanelProps) {
  const paymentGroups = new Map<string, string[]>();
  for (const { code, hasFob, paymentTerm } of countries) {
    if (hasFob && paymentTerm) paymentGroups.set(paymentTerm, [...(paymentGroups.get(paymentTerm) ?? []), code]);
  }
  return (
    <form onSubmit={onSubmit} className="bom-edit-product-form">
      <div className="bom-edit-main-row">
        <div className="bom-edit-product-card">
          <span className="bom-edit-card-title">Product fields</span>
          <div className="bom-edit-product-controls">{productFields}</div>
        </div>
        <div className="bom-edit-lifecycle-card">
          <span className="bom-edit-card-title">Lifecycle</span>
          {lifecycle}
        </div>
      </div>

      {canAdjustFobs ? <div className="bom-edit-ops-panel">
        <CountryChipList
          countries={countries}
          selectedCountryCount={selectedCountryCount}
          groups={Array.from(paymentGroups).sort(([a], [b]) => a.localeCompare(b, "en", { numeric: true }))}
          onSelectGroup={onSelectPaymentGroup}
          saving={fobSaving}
        />
        <FobToolsBar
          phase={supportsPhases}
          deltaEur={fobDeltaEur}
          saving={fobSaving}
          selectedCountryCount={selectedCountryCount}
          onDeltaChange={onFobDeltaChange}
          onApply={onApplyFobDelta}
          onSelectFilled={onSelectFilledCountries}
          onSelectUnfilled={onSelectUnfilledCountries}
          onSelectAll={onSelectAllCountries}
          onClear={onClearCountries}
        />
        {fobError ? <div className="bom-edit-error-message">{fobError}</div> : null}
      </div> : null}

      <div className="bom-edit-note-row">
        <span className="bom-edit-card-title">Note</span>
        <textarea
          key={noteKey}
          name="remark"
          defaultValue={noteDefaultValue}
          placeholder="What changed on this material compared with previous version..."
          rows={2}
          className="bom-edit-note-input"
        />
        <div className="bom-edit-action-row">
          {saveMessage ? (
            <span className={`bom-edit-save-message is-${saveMessage.kind}`}>
              {saveMessage.text}
            </span>
          ) : null}
          {onCopyMaterial ? <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onCopyMaterial}
          >
            Copy Material
          </button> : null}
          <button
            type="submit"
            className="btn btn-sm btn-primary"
            disabled={isSavingProduct}
          >
            {isSavingProduct ? "Saving..." : "Save Changes"}
          </button>
        </div>
      </div>
    </form>
  );
}

function CountryChipList({
  countries,
  selectedCountryCount,
  groups, onSelectGroup, saving,
}: {
  countries: BomEditCountryOption[];
  selectedCountryCount: number;
  groups: [string, string[]][];
  onSelectGroup: (codes: string[]) => void;
  saving: boolean;
}) {
  return (
    <details className="bom-edit-country-details" open>
      <summary className="bom-edit-country-summary">
        <span className="bom-edit-country-caret" aria-hidden="true" />
        <span>Selected countries</span>
        <strong>{selectedCountryCount}</strong>
      </summary>
      <div className="bom-edit-country-chips">
        {groups.map(([term, codes]) => (
          <button key={term} type="button" className="btn btn-sm btn-ghost" disabled={saving}
            title={`Select ${term} countries with a displayed FOB: ${codes.join(", ")}`}
            onClick={() => onSelectGroup(codes)}>
            {term} · {codes.length}
          </button>
        ))}
        {countries.map((country) => (
          <label
            key={`bom-edit-country-${country.code}`}
            className={`bom-edit-country-chip${country.hasFob ? " has-fob" : " is-empty"}`}
            title={country.title}
          >
            <input
              type="checkbox"
              checked={country.selected}
              onChange={(event) => country.onToggle(event.target.checked)}
            />
            <span>{country.code}</span>
          </label>
        ))}
      </div>
    </details>
  );
}

function FobToolsBar({
  phase,
  deltaEur,
  saving,
  selectedCountryCount,
  onDeltaChange,
  onApply,
  onSelectFilled,
  onSelectUnfilled,
  onSelectAll,
  onClear,
}: {
  phase: boolean;
  deltaEur: string;
  saving: boolean;
  selectedCountryCount: number;
  onDeltaChange: (value: string) => void;
  onApply: BomEditPanelProps["onApplyFobDelta"];
  onSelectFilled: () => void;
  onSelectUnfilled: () => void;
  onSelectAll: () => void;
  onClear: () => void;
}) {
  const [phaseStart, setPhaseStart] = useState(() => {
    const now = new Date();
    return new Date(now.getTime() - now.getTimezoneOffset() * 60_000).toISOString().slice(0, 10);
  });
  const disabled = saving || !selectedCountryCount || (phase && !phaseStart);
  return (
    <div className="bom-edit-fob-tools">
      <span className="bom-edit-card-title bom-edit-ops-title">FOB tools</span>
      <div className="bom-edit-fob-controls">
        {phase && <label>New phase from
          <input type="date" aria-label="New phase start date" value={phaseStart} disabled={saving}
            onChange={event => setPhaseStart(event.target.value)} />
        </label>}
        <input
          type="number"
          step="0.01"
          disabled={saving}
          value={deltaEur}
          placeholder="± EUR"
          onChange={(event) => onDeltaChange(event.target.value)}
          onKeyDown={(event) => {
            if (event.key === "Enter") event.preventDefault();
          }}
          className="bom-edit-fob-delta-input"
        />
        <button
          type="button"
          className="btn btn-sm btn-primary"
          disabled={disabled}
          onClick={() => onApply(undefined, phase ? phaseStart : undefined)}
        >
          {saving ? "Working..." : phase ? "Preview phase" : `Apply to ${selectedCountryCount || 0}`}
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost bom-edit-fob-quick-button is-positive"
          disabled={disabled}
          onClick={() => onApply(200, phase ? phaseStart : undefined)}
        >
          +200
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost bom-edit-fob-quick-button is-negative"
          disabled={disabled}
          onClick={() => onApply(-300, phase ? phaseStart : undefined)}
        >
          -300
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          title="Click: countries with FOB. Double-click: countries without FOB."
          onClick={onSelectFilled}
          onDoubleClick={onSelectUnfilled}
        >
          Filled
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          title="Select every visible country column"
          onClick={onSelectAll}
        >
          All
        </button>
        <button
          type="button"
          className="btn btn-sm btn-ghost"
          title="Clear selected countries"
          onClick={onClear}
        >
          Clear
        </button>
      </div>
    </div>
  );
}
