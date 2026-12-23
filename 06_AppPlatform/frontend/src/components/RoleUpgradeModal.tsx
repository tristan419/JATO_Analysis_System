import { useState } from "react";
import { api } from "../api/client";
import type { User } from "../contexts/AuthContext";
import { useOrderingBrands } from "../hooks/useOrderingBrands";

interface Props {
  currentRole: string;
  onClose: () => void;
  kind?: "role" | "brands";

}

export function RoleUpgradeModal({ currentRole, onClose, kind = "role" }: Props) {
  const [role, setRole] = useState("editor");
  const [reason, setReason] = useState("");
  const [brands, setBrands] = useState<string[]>([]);
  const brandChoices = useOrderingBrands(kind === "brands");
  const [status, setStatus] = useState<"idle" | "loading" | "done" | "error">("idle");
  const [msg, setMsg] = useState("");

  const submit = async () => {
    setStatus("loading");
    try {
      const response = await api.requestRoleUpgrade({ requested_role: role, reason,
        ...(kind === "brands" ? { requestedBrands: brands } : {}) });
      setMsg(response.status ? `Request submitted. Status: ${response.status}` : "Request submitted.");
      setStatus("done");
    } catch {
      setMsg("Could not submit the request. Try again.");
      setStatus("error");
    }
  };

  return (
    <div className="modal-overlay" onClick={onClose}>
      <div className="modal" onClick={(e) => e.stopPropagation()} style={{ maxWidth: 400 }}>
        <div className="modal-header">
          <h3>{kind === "brands" ? "Request brand access" : "Request Upgrade"}</h3>
          <button className="btn btn-sm" onClick={onClose}>×</button>
        </div>
        <div className="modal-body">
          {status === "done" ? (
            <div className="alert alert-success">{msg}</div>
          ) : (
            <>
              <div className="form-group">
                <label>Current role: <strong>{currentRole}</strong></label>
              </div>
              <div className="form-group">
                {kind === "brands" ? <>
                  <label>Brands</label>
                  <div style={{ display: "flex", flexWrap: "wrap", gap: 12 }}>
                    {brandChoices.error && <span role="alert">{brandChoices.error}</span>}
                    {brandChoices.options.map((brand) => <label key={brand}>
                      <input type="checkbox" checked={brands.includes(brand)} onChange={() => setBrands(
                        brands.includes(brand) ? brands.filter((value) => value !== brand) : [...brands, brand],
                      )} /> {brand}
                    </label>)}
                  </div>
                  <p className="text-muted">Admin approval assigns brands, not a new role.</p>
                </> : <>
                <label>Requested role</label>
                <select className="input" value={role} onChange={(e) => setRole(e.target.value)}>
                  {currentRole === "viewer" && <option value="editor">Editor</option>}
                </select>
                <p style={{ fontSize: 12, color: "#64748b", marginTop: 6 }}>
                  Only an admin can grant admin access.
                </p>
                </>}
              </div>
              <div className="form-group">
                <label>Reason</label>
                <textarea className="input" rows={3} value={reason} onChange={(e) => setReason(e.target.value)} placeholder="Why do you need access?" />
              </div>
              {status === "error" && <div className="alert alert-error">{msg}</div>}
              <div style={{ display: "flex", gap: 8, marginTop: 12 }}>
                <button className="btn btn-primary" onClick={submit} disabled={status === "loading" || (kind === "brands" && (!brands.length || !reason.trim()))}>
                  {status === "loading" ? "Submitting…" : "Submit request"}
                </button>
                <button className="btn btn-secondary" onClick={onClose}>Cancel</button>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}

export function OrderingBrandNotice({ user }: { user: User | null }) {
  const [requestOpen, setRequestOpen] = useState(false);
  if (!user || !["editor", "order_filler"].includes(user.role) || user.brands.length) return null;
  return <div className="alert alert-info" role="status">
    <p style={{ margin: "0 0 8px" }}>No brands assigned. Request access from admin to use this page.</p>
    <button className="btn btn-sm" onClick={() => setRequestOpen(true)}>Request brand access</button>
    {requestOpen && <RoleUpgradeModal currentRole={user.role} kind="brands" onClose={() => setRequestOpen(false)} />}
  </div>;
}

export function AdminRequestsPanel() {
  const [requests, setRequests] = useState<Record<string,unknown>[]>([]);
  const [loaded, setLoaded] = useState(false);

  const load = async () => {
    try {
      const res = await api.listRoleUpgradeRequests({ status: "pending" });
      setRequests((res as Record<string,unknown>).requests as Record<string,unknown>[] || []);
      setLoaded(true);
    } catch { /* ignore */ }
  };

  const review = async (id: string, action: "approved" | "rejected") => {
    try {
      await api.reviewRoleUpgradeRequest(id, { status: action });
      load();
    } catch { /* ignore */ }
  };

  if (!loaded) {
    return <button className="btn btn-sm btn-secondary" onClick={load}>View access requests</button>;
  }

  return (
    <div style={{ marginTop: 8 }}>
      <button className="btn btn-sm btn-secondary" onClick={load} style={{ marginBottom: 8 }}>Refresh</button>
      {requests.length === 0 ? (
        <span className="text-muted">No pending requests</span>
      ) : (
        requests.map((r) => (
          <div key={r.requestId as string} className="trim-card" style={{ marginTop: 4, padding: 8 }}>
            <span><strong>{r.username as string}</strong>: {r.currentRole as string} → {r.requestedRole as string}</span>
            <span className="text-muted" style={{ marginLeft: 8 }}>{r.reason as string || "No reason given"}</span>
            <div style={{ marginTop: 4 }}>
              <button className="btn btn-sm btn-primary" onClick={() => review(r.requestId as string, "approved")}>Approve</button>
              <button className="btn btn-sm btn-secondary" style={{ marginLeft: 4 }} onClick={() => review(r.requestId as string, "rejected")}>Reject</button>
            </div>
          </div>
        ))
      )}
    </div>
  );
}
