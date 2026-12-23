import { useState } from "react";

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
  english = false,
  optionLabel,
}: {
  label: string;
  options: string[];
  selected: string[];
  onChange: (vals: string[]) => void;
  showSuvShortcut?: boolean;
  shortcuts?: SearchSelectShortcut[];
  english?: boolean;
  optionLabel?: (value: string) => string;
}) {
  const [query, setQuery] = useState("");
  const normalizedQuery = query.toLowerCase().trim();
  const matched = normalizedQuery
    ? options.filter(option => matchesCompactSearch(optionLabel?.(option) ?? option, query))
    : options;
  const suvOptions = options.filter((option) => matchesCompactSearch(option, "suv"));
  const selectedSet = new Set(selected);

  return (
    <div className="filter-card">
      <div className="filter-card-head">
        <div className="filter-card-title">{label}</div>
        <div className="filter-card-count">{String(selected.length).padStart(2, "0")}</div>
      </div>
      <input
        type="text"
        className="filter-search"
        placeholder={`${english ? "Search" : "搜索"} ${label}…`}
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
          {english ? "Select matches" : "全选搜索结果"}
        </button>
        {showSuvShortcut && suvOptions.length > 0 && (
          <button
            type="button"
            className="filter-action-btn"
            onClick={() => onChange(suvOptions)}
          >
            {english ? "SUVs only" : "一键筛选 SUV"}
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
          {english ? "Clear" : "清空"}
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
            <span>{optionLabel?.(option) ?? option}</span>
          </label>
        ))}
        {matched.length === 0 && <div className="filter-empty">{english ? "No matches" : "无匹配项"}</div>}
      </div>
      <div className="filter-summary">
        {english ? `${matched.length} matches · ${selected.length} selected` : `匹配 ${matched.length} 项｜已选 ${selected.length} 项`}
      </div>
    </div>
  );
}
