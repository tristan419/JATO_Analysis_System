import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react";

import { apiUrl } from "../api/core";
import { fetchAuthEndpoint } from "../utils/authFallback";
import { isCandidatePreviewOrigin } from "../utils/candidateRuntime";
import { getOAuthRedirectTarget } from "../utils/oauthRedirect";

const AUTH_PROFILE_REFRESH_DELAY_MS = 30_000;
const AUTH_PROFILE_REFRESH_IDLE_TIMEOUT_MS = 8_000;

type AuthIdleWindow = Window & typeof globalThis & {
  requestIdleCallback?: (callback: () => void, options?: { timeout?: number }) => number;
  cancelIdleCallback?: (handle: number) => void;
};

function scheduleAuthProfileRefresh(callback: () => void): () => void {
  const idleWindow = window as AuthIdleWindow;
  let idleHandle: number | null = null;
  const delayHandle = window.setTimeout(() => {
    if (typeof idleWindow.requestIdleCallback === "function") {
      idleHandle = idleWindow.requestIdleCallback(callback, {
        timeout: AUTH_PROFILE_REFRESH_IDLE_TIMEOUT_MS,
      });
      return;
    }
    callback();
  }, AUTH_PROFILE_REFRESH_DELAY_MS);

  return () => {
    window.clearTimeout(delayHandle);
    if (idleHandle !== null) {
      idleWindow.cancelIdleCallback?.(idleHandle);
    }
  };
}

export interface User {
  username: string;
  role: string;
  email: string | null;
  oauthProvider: string | null;
  avatarUrl: string | null;
  displayName: string | null;
  primaryCountry: string | null;
  secondaryCountries: string[];
  brands: string[];
  preferredLandingPage: string | null;
  profileComplete: boolean;
}

interface AuthContextValue {
  user: User | null;
  token: string | null;
  profileLoaded: boolean;
  login: (username: string, password: string) => Promise<void>;
  refreshUser: (options?: AuthRefreshOptions) => Promise<boolean>;
  updateProfile: (payload: UserProfileUpdate) => Promise<User>;
  logout: () => void;
}

export interface AuthRefreshOptions {
  preserveSession?: boolean;
  requireSession?: boolean;
  signal?: AbortSignal;
}

export interface UserProfileUpdate {
  primaryCountry?: string | null;
  secondaryCountries?: string[];
  preferredLandingPage?: string | null;
  displayName?: string | null;
  brands?: string[];
}

const AuthContext = createContext<AuthContextValue | null>(null);

const STORAGE_TOKEN = "jato_auth_token";
const STORAGE_USER = "jato_user_name";
const STORAGE_ROLE = "jato_user_role";
const STORAGE_PRIMARY_COUNTRY = "jato_primary_country";
const STORAGE_SECONDARY_COUNTRIES = "jato_secondary_countries";
const STORAGE_BRANDS = "jato_brands";
const STORAGE_PREFERRED_LANDING = "jato_preferred_landing_page";

function loginUrlAfterLogout(): string {
  if (isCandidatePreviewOrigin(window.location)) {
    return `${window.location.origin}/login`;
  }
  if (window.location.hostname === "ojeur.cloud" || window.location.hostname === "www.ojeur.cloud") {
    return "https://www.ojeur.cloud/login";
  }
  return `${window.location.origin}/login`;
}

function normalizeUserPayload(data: Record<string, unknown>): User {
  const secondary = Array.isArray(data.secondaryCountries)
    ? data.secondaryCountries.map((item) => String(item)).filter(Boolean)
    : [];
  const primaryCountry = data.primaryCountry
    ? String(data.primaryCountry)
    : null;
  return {
    username: String(data.username ?? ""),
    role: String(data.role ?? "viewer"),
    email: data.email ? String(data.email) : null,
    oauthProvider: data.oauthProvider ? String(data.oauthProvider) : null,
    avatarUrl: data.avatarUrl ? String(data.avatarUrl) : null,
    displayName: data.displayName ? String(data.displayName) : null,
    primaryCountry,
    secondaryCountries: secondary,
    brands: Array.isArray(data.brands) ? data.brands.filter((brand): brand is string => typeof brand === "string") : [],
    preferredLandingPage: data.preferredLandingPage
      ? String(data.preferredLandingPage)
      : null,
    profileComplete: Boolean(data.profileComplete ?? primaryCountry),
  };
}

function storeUser(user: User): void {
  localStorage.setItem(STORAGE_BRANDS, JSON.stringify(user.brands));
  localStorage.setItem(STORAGE_USER, user.username);
  localStorage.setItem(STORAGE_ROLE, user.role);
  if (user.primaryCountry) {
    localStorage.setItem(STORAGE_PRIMARY_COUNTRY, user.primaryCountry);
  } else {
    localStorage.removeItem(STORAGE_PRIMARY_COUNTRY);
  }
  localStorage.setItem(
    STORAGE_SECONDARY_COUNTRIES,
    JSON.stringify(user.secondaryCountries),
  );
  if (user.preferredLandingPage) {
    localStorage.setItem(STORAGE_PREFERRED_LANDING, user.preferredLandingPage);
  } else {
    localStorage.removeItem(STORAGE_PREFERRED_LANDING);
  }
}

function clearStoredAuth(): void {
  localStorage.removeItem(STORAGE_BRANDS);
  localStorage.removeItem(STORAGE_TOKEN);
  localStorage.removeItem(STORAGE_USER);
  localStorage.removeItem(STORAGE_ROLE);
  localStorage.removeItem(STORAGE_PRIMARY_COUNTRY);
  localStorage.removeItem(STORAGE_SECONDARY_COUNTRIES);
  localStorage.removeItem(STORAGE_PREFERRED_LANDING);
}

function loadUser(): User | null {
  const username = localStorage.getItem(STORAGE_USER) || import.meta.env.VITE_USER_NAME || "anonymous";
  const role = localStorage.getItem(STORAGE_ROLE) || "viewer";
  // When running with the dev token (auth disabled), default to admin so
  // the local dev experience matches production admin behavior.
  const effectiveRole = import.meta.env.VITE_AUTH_TOKEN ? "admin" : role;
  let secondaryCountries: string[] = [];
  try {
    const parsed = JSON.parse(
      localStorage.getItem(STORAGE_SECONDARY_COUNTRIES) || "[]",
    );
    if (Array.isArray(parsed)) {
      secondaryCountries = parsed.map((item) => String(item)).filter(Boolean);
    }
  } catch {
    secondaryCountries = [];
  }
  const primaryCountry = localStorage.getItem(STORAGE_PRIMARY_COUNTRY);
  let brands: string[] = [];
  try {
    const stored: unknown = JSON.parse(localStorage.getItem(STORAGE_BRANDS) || "[]");
    if (Array.isArray(stored)) brands = stored.filter((brand): brand is string => typeof brand === "string");
  } catch { /* Missing/invalid cached assignment is not an authorization. */ }
  return {
    username,
    role: effectiveRole,
    email: null,
    oauthProvider: null,
    avatarUrl: null,
    displayName: null,
    primaryCountry,
    secondaryCountries,
    brands,
    preferredLandingPage: localStorage.getItem(STORAGE_PREFERRED_LANDING),
    profileComplete: Boolean(primaryCountry),
  };
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const [user, setUser] = useState<User | null>(loadUser);
  const [token, setToken] = useState<string | null>(
    () => localStorage.getItem(STORAGE_TOKEN) || null,
  );
  const [profileLoaded, setProfileLoaded] = useState(
    () => (
      !isCandidatePreviewOrigin(window.location)
      || !localStorage.getItem(STORAGE_TOKEN)
    ),
  );

  const applyUser = useCallback((nextUser: User) => {
    storeUser(nextUser);
    setUser(nextUser);
  }, []);

  const refreshUser = useCallback(async (options: AuthRefreshOptions = {}): Promise<boolean> => {
    const candidateOrigin = isCandidatePreviewOrigin(window.location);
    const preserveSession = options.preserveSession === true;
    const storedToken = localStorage.getItem(STORAGE_TOKEN);
    const currentToken = candidateOrigin
      ? (storedToken || "").trim()
      : (
        storedToken
        || import.meta.env.VITE_AUTH_TOKEN
        || ""
      ).trim();
    if (!currentToken) {
      setProfileLoaded(true);
      return false;
    }
    const username = localStorage.getItem(STORAGE_USER) || import.meta.env.VITE_USER_NAME || "anonymous";
    let res: Response;
    try {
      res = await fetchAuthEndpoint(options.requireSession ? "/auth/me?requireSession=true" : "/auth/me", {
        cache: options.requireSession ? "no-store" : undefined,
        signal: options.signal,
        headers: {
          "X-Auth-Token": currentToken,
          "X-User-Name": username,
        },
      });
    } catch (error) {
      setProfileLoaded(true);
      throw error;
    }
    if (storedToken !== localStorage.getItem(STORAGE_TOKEN)) return false;
    if (!res.ok) {
      const authenticationRejected = res.status === 401 || res.status === 403;
      if ((candidateOrigin || options.requireSession) && authenticationRejected && !preserveSession) {
        clearStoredAuth();
        setToken(null);
        setUser(null);
      }
      setProfileLoaded(true);
      if (authenticationRejected) return false;
      throw new Error(`Auth profile request failed (${res.status})`);
    }
    const data = await res.json();
    if (storedToken !== localStorage.getItem(STORAGE_TOKEN)) return false;
    applyUser(normalizeUserPayload(data as Record<string, unknown>));
    setProfileLoaded(true);
    return true;
  }, [applyUser]);

  // Handle OAuth callback (token in URL params from Google / Feishu)
  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    if (isCandidatePreviewOrigin(window.location)) {
      if (["token", "username", "role", "isNewUser"].some((key) => params.has(key))) {
        window.history.replaceState(
          {},
          "",
          getOAuthRedirectTarget(window.location, false),
        );
      }
      return;
    }
    const urlToken = params.get("token");
    const urlUser = params.get("username");
    const urlRole = params.get("role");
    const isNewUser = params.get("isNewUser") === "true";
    if (urlToken && urlUser) {
      localStorage.setItem(STORAGE_TOKEN, urlToken);
      localStorage.removeItem("shared-filter-scope");
      setToken(urlToken);
      applyUser({
        username: urlUser,
        role: urlRole || "viewer",
        email: null,
        oauthProvider: "google",
        avatarUrl: null,
        displayName: null,
        primaryCountry: null,
        secondaryCountries: [],
        brands: [],
        preferredLandingPage: null,
        profileComplete: false,
      });
      // Clean URL params and redirect new users to country setup
      if (isNewUser) {
        window.location.replace("/account/profile");
      } else {
        window.history.replaceState({}, "", window.location.pathname);
      }
    }
  }, [applyUser]);

  useEffect(() => {
    // LoginPage performs its own immediate, strict session check.
    if (window.location.pathname === "/login") return;
    const candidateOrigin = isCandidatePreviewOrigin(window.location);
    const currentToken = candidateOrigin
      ? (localStorage.getItem(STORAGE_TOKEN) || "").trim()
      : (
        localStorage.getItem(STORAGE_TOKEN)
        || import.meta.env.VITE_AUTH_TOKEN
        || ""
      ).trim();
    if (!currentToken) {
      setProfileLoaded(true);
      return;
    }
    if (candidateOrigin) {
      void refreshUser().catch(() => undefined);
      return undefined;
    }
    return scheduleAuthProfileRefresh(() => {
      void refreshUser().catch(() => undefined);
    });
  }, [refreshUser, token]);

  const login = useCallback(async (username: string, password: string) => {
    const res = await fetchAuthEndpoint("/auth/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ username, password }),
    });
    if (!res.ok) {
      const msg = await res.text();
      throw new Error(msg || "Login failed");
    }
    const data = await res.json();
    const nextUser = normalizeUserPayload(data as Record<string, unknown>);
    localStorage.setItem(STORAGE_TOKEN, data.token);
    localStorage.removeItem("shared-filter-scope");
    localStorage.removeItem("dashboard-cache");
    setToken(data.token);
    applyUser(nextUser);
  }, [applyUser]);

  const updateProfile = useCallback(async (payload: UserProfileUpdate) => {
    const currentToken = localStorage.getItem(STORAGE_TOKEN);
    const res = await fetch(apiUrl("/auth/me/profile"), {
      method: "PATCH",
      headers: {
        "Content-Type": "application/json",
        ...(currentToken ? { "X-Auth-Token": currentToken } : {}),
        "X-User-Name": localStorage.getItem(STORAGE_USER) || "anonymous",
      },
      body: JSON.stringify({ ...payload, displayName: payload.displayName }),
    });
    if (!res.ok) {
      const msg = await res.text();
      throw new Error(msg || "Profile update failed");
    }
    const nextUser = normalizeUserPayload(await res.json() as Record<string, unknown>);
    localStorage.removeItem("shared-filter-scope");
    localStorage.removeItem("dashboard-cache");
    applyUser(nextUser);
    return nextUser;
  }, [applyUser]);

  const logout = useCallback(() => {
    const currentToken = localStorage.getItem(STORAGE_TOKEN);
    if (currentToken) {
      void fetch(apiUrl("/auth/logout"), {
        method: "POST",
        keepalive: true,
        headers: {
          "X-Auth-Token": currentToken,
          "X-User-Name": localStorage.getItem(STORAGE_USER) || "anonymous",
        },
      }).catch(() => undefined);
    }
    clearStoredAuth();
    setToken(null);
    setUser(null);
    window.location.assign(loginUrlAfterLogout());
  }, []);

  const value = useMemo(
    () => ({ user, token, profileLoaded, login, refreshUser, updateProfile, logout }),
    [user, token, profileLoaded, login, refreshUser, updateProfile, logout],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error("useAuth must be used within AuthProvider");
  return ctx;
}
