import { Navigate } from "react-router-dom";
import { useAuth } from "../contexts/AuthContext";
import type { ReactNode } from "react";
import { isCandidatePreviewOrigin } from "../utils/candidateRuntime";
import { isKnownAppRoute, isRouteAllowedForRole } from "../utils/pageNavigation";

export function RequireRole({ children }: { children: ReactNode }) {
  const { user, token, profileLoaded } = useAuth();

  if (!profileLoaded) {
    // Keep the same animated mark mounted across the static HTML → React handoff.
    return <div className="workspace-access-pending" />;
  }

  if (isCandidatePreviewOrigin(window.location) && !token) {
    const redirect = `${window.location.pathname}${window.location.search}`;
    return (
      <Navigate
        to={`/login?redirect=${encodeURIComponent(redirect)}`}
        replace
      />
    );
  }

  if (user?.role) {
    const path = window.location.pathname;
    if (isKnownAppRoute(path) && !isRouteAllowedForRole(path, user.role)) {
      return <Navigate to="/dashboard" replace />;
    }
  }

  return <>{children}</>;
}
