import { useState } from "react";

import { englishLabel } from "../utils/englishLabel";
import { matchesCompactSearch } from "../utils/searchMatching";

interface SearchSelectShortcut {
  label: string;
  values: string[];
}

export function SearchSelectFilter({
  label,
  options,
  selected,
  onChange,
  showSuvShortcut = false,
  shortcuts = [],
  optionLabel = englishLabel,
  onBrowseModels,
}: {
  label: string;
  options: string[];
  selected: string[];
  onChange: (vals: string[]) => void;
  showSuvShortcut?: boolean;
  shortcuts?: SearchSelectShortcut[];
  optionLabel?: (value: string) => string;
  onBrowseModels?: () => void;
}) {
  const [query, setQuery] = useState("");
  const normalizedQuery = query.toLowerCase().trim();
  const matched = normalizedQuery
    ? options.filter(option => matchesCompactSearch(optionLabel(option), query))
    : options;
  const suvOptions = options.filter((option) => matchesCompactSearch(option, "suv"));
  const selectedSet = new Set(selected);

  return (
    <div className="filter-card">
      <div className="filter-card-head">
        <div className="filter-card-title">{label}</div>
        {onBrowseModels && <button type="button" className="filter-action-btn"
          title="Browse models across brands. Keeps selected models; clears brand, origin and version filters."
          onClick={onBrowseModels}>+ All brands</button>}
        <div className="filter-card-count">{String(selected.length).padStart(2, "0")}</div>
      </div>
      <input
        type="text"
        className="filter-search"
        placeholder={`Search ${label}…`}
        value={query}
        onChange={(event) => setQuery(event.target.value)}
      />
      <div className="filter-actions">
        <button
          type="button"
          className="filter-action-btn"
          onClick={() => {
            const next = new Set(selected);
            matched.forEach((item) => next.add(item));
            onChange(Array.from(next));
          }}
        >
          Select matches
        </button>
        {showSuvShortcut && suvOptions.length > 0 && (
          <button
            type="button"
            className="filter-action-btn"
            onClick={() => onChange(suvOptions)}
          >
            SUVs only
          </button>
        )}
        {shortcuts.map((shortcut) => {
          const validValues = shortcut.values.filter((value) => options.includes(value));
          if (validValues.length === 0) return null;
          return (
            <button
              key={shortcut.label}
              type="button"
              className="filter-action-btn"
              onClick={() => onChange(validValues)}
            >
              {shortcut.label}
            </button>
          );
        })}
        <button type="button" className="filter-action-btn" onClick={() => onChange([])}>
          Clear
        </button>
      </div>
      <div className="filter-options-list">
        {matched.slice(0, 200).map((option) => (
          <label key={option} className="filter-option">
            <input
              type="checkbox"
              checked={selectedSet.has(option)}
              onChange={() =>
                onChange(
                  selectedSet.has(option)
                    ? selected.filter((item) => item !== option)
                    : [...selected, option]
                )
              }
            />
            <span>{optionLabel(option)}</span>
          </label>
        ))}
        {matched.length === 0 && <div className="filter-empty">{onBrowseModels && !options.length ? "Choose All brands to pick models directly." : "No matches"}</div>}
      </div>
      <div className="filter-summary">
        {`${matched.length} matches · ${selected.length} selected`}
      </div>
    </div>
  );
}
