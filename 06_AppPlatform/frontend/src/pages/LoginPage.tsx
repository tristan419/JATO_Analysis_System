import { useEffect, useRef, useState, type FormEvent } from "react";
import { Link, useNavigate, useNavigationType, useSearchParams } from "react-router-dom";
import { useAuth } from "../contexts/AuthContext";
import { warmPage } from "../pageImports";
import { fetchAuthEndpoint } from "../utils/authFallback";
import { isCandidatePreviewOrigin } from "../utils/candidateRuntime";
import { isKnownAppRoute, isRouteAllowedForRole } from "../utils/pageNavigation";
import { startOpeningFilm } from "../utils/openingFilm";
import loginLens from "../assets/login-lens.svg?inline";
import "./LoginPage.css";

function EyeIcon({ crossed = false }: { crossed?: boolean }) {
  return (
    <svg aria-hidden="true" width="20" height="20" viewBox="0 0 24 24" fill="none"
      stroke="currentColor" strokeWidth="1.7" strokeLinecap="round">
      <path d="M2 12Q12 -2 22 12Q12 26 2 12Z" />
      <circle cx="12" cy="12" r="3" />
      {crossed && <path d="m3 3 18 18" />}
    </svg>
  );
}

function loginTarget(value: string | null): string {
  if (!value?.startsWith("/") || value.startsWith("//") || value.includes("\\")) return "/dashboard";
  const url = new URL(value, window.location.origin);
  if (url.origin !== window.location.origin || url.pathname.startsWith("//") || url.pathname.toLowerCase().startsWith("/login")
    || !isKnownAppRoute(url.pathname) || url.searchParams.has("token")) return "/dashboard";
  return url.pathname + url.search + url.hash;
}

export function LoginPage() {
  const navigation = useNavigationType();
  const { login, token, refreshUser } = useAuth();
  const [checking, setChecking] = useState(Boolean(token));
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState(() => searchParams.get("oauthError") || "");
  const [showPassword, setShowPassword] = useState(false);
  const [pending, setPending] = useState<"password" | "google" | "entering" | null>(null);
  const panel = useRef<HTMLElement>(null);
  const entering = pending === "entering";
  const candidateOrigin = isCandidatePreviewOrigin(window.location);

  const redirect = loginTarget(searchParams.get("redirect"));
  const viewerTarget = isRouteAllowedForRole(redirect.split(/[?#]/)[0], "viewer") ? redirect : "/dashboard";

  useEffect(() => {
    if (!checking) return;
    const controller = new AbortController();
    const timer = window.setTimeout(() => controller.abort(), 8000);
    let active = true;
    void refreshUser({ requireSession: true, signal: controller.signal })
      .then(valid => {
        if (active && valid) navigate(redirect, { replace: true });
        else if (active) setChecking(false);
      })
      .catch(() => {
        if (!active) return;
        setChecking(false);
        setError("We couldn’t verify your session. Try again or sign in.");
      })
      .finally(() => window.clearTimeout(timer));
    warmPage(redirect.split(/[?#]/)[0]);
    return () => {
      active = false;
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [checking, navigate, redirect, refreshUser]);

  useEffect(() => {
    // Direct visits already attempted playback in the HTML shell, even if the network failed.
    if (!checking && navigation !== "POP" && window.matchMedia?.("(min-width: 791px)").matches) startOpeningFilm();
  }, [checking, navigation]);

  useEffect(() => {
    if (!entering) return;
    const animation = panel.current?.getAnimations?.()[0];
    if (!animation) {
      navigate(redirect, { replace: true });
      return;
    }
    // Switching to reduced motion cancels the animation, not the sign-in.
    let current = true;
    const finish = (): void => { if (current) navigate(redirect, { replace: true }); };
    void animation.finished.then(finish, finish);
    return () => { current = false; };
  }, [entering, navigate, redirect]);

  if (checking) return <div className="workspace-access-pending" />;

  async function handleSubmit(e: FormEvent) {
    e.preventDefault();
    if (pending) return;
    if (!username.trim()) {
      setError("Enter your username to sign in.");
      return;
    }
    setError("");
    setPending("password");
    try {
      const signingIn = login(username.trim(), password);
      warmPage(redirect.split(/[?#]/)[0]);
      await signingIn;
      setPending("entering");
    } catch (err) {
      setError(err instanceof Error && err.message.includes("Invalid credentials")
        ? "Incorrect username or password. Check your details and try again."
        : "Unable to sign in. Check your connection and try again.");
      setPending(null);
    }
  }

  async function handleOAuth() {
    if (pending) return;
    setPending("google");
    setError("");
    try {
      const params = new URLSearchParams({
        redirect,
        frontend_origin: window.location.origin,
      });
      const res = await fetchAuthEndpoint(`/auth/google/auth-url?${params.toString()}`);
      if (!res.ok) throw new Error();
      const { url } = await res.json();
      if (!url) throw new Error();
      window.location.href = url;
    } catch {
      setError("Google sign-in is unavailable. Try again or use your username and password.");
    } finally {
      setPending(null);
    }
  }

  return (
    <main className={entering ? "login-page is-entering" : "login-page"}>
      <div className="login-hero">
        <div className="login-mark" role="img" aria-label="OJEUR — OMODA / JAECOO" />
        <div className="login-caption">
          <span>JATO Analysis System</span>
          Market Intelligence
        </div>
      </div>
      <section className="login-panel" ref={panel} aria-labelledby="login-title" inert={entering}>
        <svg aria-hidden="true" width="0" height="0" style={{ position: "absolute" }}>
          <filter id="login-lens" x="0" y="0" width="100%" height="100%"
            primitiveUnits="objectBoundingBox" colorInterpolationFilters="sRGB">
            <feImage href={loginLens} width="100%" height="100%" preserveAspectRatio="none" result="rim" />
            <feDisplacementMap in="SourceGraphic" in2="rim" scale=".29" xChannelSelector="R" yChannelSelector="G" />
          </filter>
        </svg>
        <form onSubmit={handleSubmit} aria-busy={!!pending}>
          <h1 id="login-title">Sign in</h1>
          <p>Access your OJEUR workspace.</p>
          {error && <div role="alert">{error}</div>}
          <label htmlFor="username">Username</label>
          <input
            id="username" name="username" type="text" required autoComplete="username"
            autoCapitalize="none" spellCheck={false}
            value={username} onChange={e => setUsername(e.target.value)}
          />
          <label htmlFor="password">Password</label>
          <div className="login-password">
            <input
              id="password" name="password" type={showPassword ? "text" : "password"}
              required autoComplete="current-password"
              value={password} onChange={e => setPassword(e.target.value)}
            />
            <button type="button" aria-label={showPassword ? "Hide password" : "Show password"}
              onClick={() => setShowPassword(visible => !visible)}>
              <EyeIcon crossed={showPassword} />
            </button>
          </div>
          <button type="submit" disabled={!!pending}>
            <span>{pending === "password" ? "Signing in…" : "Sign in"}</span>
            <svg aria-hidden="true" width="20" height="20" viewBox="0 0 24 24" fill="none"
              stroke="currentColor" strokeWidth="1.8"><path d={entering ? "m4 12 5 5L20 6" : "M3 12h17m-7-7 7 7-7 7"} /></svg>
          </button>
          <div className="login-divider">or</div>
          {!candidateOrigin && (
            <button className="login-google" type="button" onClick={handleOAuth} disabled={!!pending}>
              <svg width="18" height="18" viewBox="0 0 24 24" aria-hidden="true">
                <path fill="#4285f4" d="M22.56 12.25c0-.78-.07-1.53-.2-2.25H12v4.26h5.92a5.06 5.06 0 0 1-2.2 3.32v2.77h3.57c2.09-1.92 3.27-4.75 3.27-8.1Z" />
                <path fill="#34a853" d="M12 23c2.97 0 5.46-.98 7.29-2.65l-3.57-2.77c-.99.66-2.25 1.06-3.72 1.06-2.86 0-5.29-1.93-6.16-4.53H2.18v2.84A11 11 0 0 0 12 23Z" />
                <path fill="#fbbc05" d="M5.84 14.11a6.6 6.6 0 0 1 0-4.22V7.05H2.18a11 11 0 0 0 0 9.9Z" />
                <path fill="#ea4335" d="M12 5.36c1.62 0 3.06.56 4.2 1.64l3.15-3.15A10.6 10.6 0 0 0 12 1a11 11 0 0 0-9.82 6.05l3.66 2.84C6.71 7.29 9.14 5.36 12 5.36Z" />
              </svg>
              {pending === "google" ? "Connecting…" : "Continue with Google"}
            </button>
          )}
          {candidateOrigin ? (
            <a className="login-viewer" href="https://www.ojeur.cloud/dashboard" rel="noreferrer">
              <EyeIcon /> Continue as Viewer on the live site ↗
            </a>
          ) : token ? (
            <button className="login-viewer" type="button" onClick={() => setChecking(true)}>Retry session check</button>
          ) : (
            <Link className="login-viewer" to={viewerTarget}
              onPointerEnter={() => warmPage(viewerTarget.split(/[?#]/)[0])}
              onFocus={() => warmPage(viewerTarget.split(/[?#]/)[0])}>
              <EyeIcon /> Continue as Viewer
            </Link>
          )}
        </form>
      </section>
      {entering && <span className="login-enter-status" role="status">Opening workspace…</span>}
    </main>
  );
}
