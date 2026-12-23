import { useMemo, useState } from "react";
import { api } from "../../api/client";
import type { MaterialNotice } from "../../types/orderGenius";
interface Props {
  notices: MaterialNotice[]; onReload: () => void; defaultExpanded?: boolean; compact?: boolean;
  onViewModel: (brand: string, model: string, country?: string, base?: string) => void;
}
interface EventGroup { key: string; notices: MaterialNotice[] }
function groupEvents(notices: MaterialNotice[]): EventGroup[] {
  const groups = new Map<string, EventGroup>();
  for (const notice of notices) {
    const key = JSON.stringify([notice.brand, notice.modelName, notice.date, notice.kind,
      ...(notice.kind === "relation" ? [notice.bomTemplate, notice.target, notice.previousTarget, notice.note, notice.changedBy] : [])]);
    const group = groups.get(key) ?? { key, notices: [] }; group.notices.push(notice); groups.set(key, group);
  }
  return [...groups.values()];
}
export function MaterialNotices({ notices, onReload, defaultExpanded = false, compact = false, onViewModel }: Props) {
  const [busy, setBusy] = useState(false), [error, setError] = useState("");
  const events = useMemo(() => groupEvents(notices), [notices]);
  const count = <span className="mw-count">{events.filter(group => group.notices.some(n => !n.read)).length}</span>;
  const mark = async (group: EventGroup): Promise<void> => {
    setBusy(true); setError(""); const read = group.notices.some(n => !n.read);
    const results = await Promise.allSettled(group.notices.filter(n => n.read !== read).map(n => api.readMaterialNotice(n.key, n.countryCode, read)));
    if (results.some(r => r.status === "rejected")) setError("Some updates failed. Current state reloaded.");
    setBusy(false); onReload();
  };
  if (compact) return <span className="mw-notices-compact" role="status">Reminders {count}</span>;
  return <details className="mw-notices" open={defaultExpanded || undefined}>
    <summary title="Personal reminders · ±30 days">Reminders {count}</summary>
    {events.map(group => {
      const n = group.notices[0], read = group.notices.every(item => item.read);
      return <div key={group.key} className={`mw-notice${read ? " is-read" : ""}`}><span className="mw-notice-dot" />
        <time>{n.date}</time><button type="button" className="mw-link" onClick={() => onViewModel(n.brand, n.modelName, n.countryCode, n.bomTemplate)}>{n.modelName}</button>
        <span>{n.kind === "start" ? "Starts" : n.kind === "end" ? "Ends" : "Replaced"}</span>
        <span title={group.notices.map(item => `${item.countryCode} · ${item.bomTemplate}${item.target ? ` → ${item.target}` : ""}`).join("\n")}>{group.notices.length} records</span>
        <button type="button" disabled={busy} onClick={() => void mark(group)}>{read ? "Mark unread" : "Mark read"}</button>
      </div>;
    })}
    {!events.length ? <span className="mw-muted">No reminders</span> : null}
    {error ? <p role="alert">{error}</p> : null}
  </details>;
}
