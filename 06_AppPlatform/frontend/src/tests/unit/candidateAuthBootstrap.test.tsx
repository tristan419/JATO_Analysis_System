// @vitest-environment jsdom

import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter, Outlet, Route, Routes } from "react-router-dom";
import { useState } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { OAuthGate } from "../../App";
import { RequireRole } from "../../components/RequireRole";
import { AuthProvider, useAuth } from "../../contexts/AuthContext";
import { LoginPage } from "../../pages/LoginPage";
import { fetchAuthEndpoint } from "../../utils/authFallback";

vi.mock("../../utils/authFallback", () => ({
  fetchAuthEndpoint: vi.fn(),
}));

function useOrigin(
  hostname: string,
  port: string,
  search = "",
  pathname = "/",
  hash = "",
  replace = vi.fn(),
): void {
  vi.stubGlobal("location", {
    hostname,
    origin: port ? `http://${hostname}:${port}` : `https://${hostname}`,
    port,
    pathname,
    search,
    hash,
    replace,
  });
}

function AuthState(): React.ReactElement {
  const { token, user } = useAuth();
  return (
    <div>
      <span data-testid="username">{user?.username ?? "none"}</span>
      <span data-testid="role">{user?.role ?? "none"}</span>
      <span data-testid="token">{token ?? "none"}</span>
    </div>
  );
}

function RefreshProbe({ requireSession = false }: { requireSession?: boolean }): React.ReactElement {
  const { refreshUser } = useAuth();
  const [result, setResult] = useState("idle");
  return (
    <div>
      <span data-testid="refresh-result">{result}</span>
      <button
        type="button"
        onClick={() => {
          setResult("pending");
          void refreshUser({ preserveSession: true, requireSession })
            .then((isValid) => setResult(isValid ? "valid" : "invalid"))
            .catch(() => setResult("error"));
        }}
      >
        Probe auth
      </button>
    </div>
  );
}

afterEach(() => {
  cleanup();
  localStorage.clear();
  vi.clearAllMocks();
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});

beforeEach(() => {
  vi.stubEnv("VITE_AUTH_TOKEN", "");
  vi.stubEnv("VITE_USER_NAME", "");
  vi.stubEnv("VITE_USER_ROLE", "");
});

describe("Candidate auth bootstrap", () => {
  it("renders Dashboard after redirecting a Viewer within the same guarded layout", async () => {
    useOrigin("www.ojeur.cloud", "", "", "/product/order-genius");
    render(
      <MemoryRouter initialEntries={["/product/order-genius"]}>
        <AuthProvider>
          <Routes>
            <Route element={<RequireRole><Outlet /></RequireRole>}>
              <Route path="/product/order-genius" element={<div>Orders</div>} />
              <Route path="/dashboard" element={<div>Dashboard</div>} />
            </Route>
          </Routes>
        </AuthProvider>
      </MemoryRouter>,
    );

    expect(await screen.findByText("Dashboard")).toBeTruthy();
    expect(screen.queryByText("Orders")).toBeNull();
  });

  it("does not create an admin identity without an application login", () => {
    useOrigin("candidate.ojeur.cloud", "");

    render(<AuthProvider><AuthState /></AuthProvider>);

    expect(screen.getByTestId("username").textContent).toBe("anonymous");
    expect(screen.getByTestId("role").textContent).toBe("viewer");
    expect(screen.getByTestId("token").textContent).toBe("none");
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
  });

  it("sends an unauthenticated Candidate route to the existing login page", async () => {
    useOrigin("candidate.ojeur.cloud", "");

    render(
      <MemoryRouter initialEntries={["/"]}>
        <AuthProvider>
          <Routes>
            <Route path="/login" element={<div>JATO login page</div>} />
            <Route
              path="/"
              element={<RequireRole><div>Candidate app</div></RequireRole>}
            />
          </Routes>
        </AuthProvider>
      </MemoryRouter>,
    );

    expect(await screen.findByText("JATO login page")).toBeTruthy();
    expect(screen.queryByText("Candidate app")).toBeNull();
  });

  it("uses the username/password login page without unavailable Candidate OAuth", () => {
    useOrigin("candidate.ojeur.cloud", "");

    render(
      <MemoryRouter initialEntries={["/login"]}>
        <AuthProvider><LoginPage /></AuthProvider>
      </MemoryRouter>,
    );

    expect(screen.getByLabelText("Username")).toBeTruthy();
    const password = screen.getByLabelText("Password") as HTMLInputElement;
    expect(password.type).toBe("password");
    fireEvent.change(password, { target: { value: "sample" } });
    fireEvent.click(screen.getByRole("button", { name: "Show password" }));
    expect(password.type).toBe("text");
    expect(password.value).toBe("sample");
    fireEvent.click(screen.getByRole("button", { name: "Hide password" }));
    expect(password.type).toBe("password");
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
    expect(screen.queryByText("Continue with Google")).toBeNull();
    expect(screen.getByRole("link", { name: /Continue as Viewer/ }).getAttribute("href"))
      .toBe("https://www.ojeur.cloud/dashboard");
  });

  it.each(["finish", "cancel", "none"])("enters the requested page after sign-in (%s motion)", async mode => {
    useOrigin("candidate.ojeur.cloud", "", "", "/login");
    vi.mocked(fetchAuthEndpoint).mockResolvedValueOnce(Response.json({ token: "sample", role: "viewer", username: "guest" }));
    render(<MemoryRouter initialEntries={["/login?redirect=/dashboard"]}><AuthProvider><Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route path="/dashboard" element={<div>Dashboard</div>} />
    </Routes></AuthProvider></MemoryRouter>);
    const panel = screen.getByRole("region", { name: "Sign in" });
    let settle: () => void = () => {};
    const finished = new Promise<void>((resolve, reject) => { settle = mode === "finish" ? resolve : reject; });
    if (mode !== "none") Object.defineProperty(panel, "getAnimations", { value: () => [{ finished }] });
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "guest" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "test" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    if (mode !== "none") {
      expect(await screen.findByRole("status")).toBeTruthy();
      expect(panel.hasAttribute("inert")).toBe(true);
      expect(screen.queryByText("Dashboard")).toBeNull();
      settle();
    }
    expect(await screen.findByText("Dashboard")).toBeTruthy();
    expect(fetchAuthEndpoint).toHaveBeenCalledTimes(1);
  });

  it("keeps the form editable when credentials are rejected", async () => {
    useOrigin("candidate.ojeur.cloud", "", "", "/login");
    vi.mocked(fetchAuthEndpoint).mockResolvedValueOnce(new Response("Invalid credentials", { status: 401 }));
    render(<MemoryRouter><AuthProvider><LoginPage /></AuthProvider></MemoryRouter>);
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "guest" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "test" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect((await screen.findByRole("alert")).textContent).toMatch(/Incorrect username/);
    expect(screen.queryByRole("status")).toBeNull();
    expect(screen.getByRole<HTMLButtonElement>("button", { name: "Sign in" }).disabled).toBe(false);
  });

  it("opens the same-origin Viewer destination without reloading the document", async () => {
    useOrigin("www.ojeur.cloud", "", "", "/login");
    render(<MemoryRouter initialEntries={["/login?redirect=/market/overview"]}>
      <AuthProvider>
        <Routes>
          <Route path="/login" element={<LoginPage />} />
          <Route path="/market/overview" element={<div>Public overview</div>} />
        </Routes>
      </AuthProvider>
    </MemoryRouter>);
    fireEvent.click(screen.getByRole("link", { name: "Continue as Viewer" }));
    expect(await screen.findByText("Public overview")).toBeTruthy();
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
  });

  it("keeps Google login visible on the Active origin", () => {
    useOrigin("www.ojeur.cloud", "");

    render(
      <MemoryRouter initialEntries={["/login"]}>
        <AuthProvider><LoginPage /></AuthProvider>
      </MemoryRouter>,
    );

    expect(screen.getByText("Continue with Google")).toBeTruthy();
  });

  it.each([
    ["/market/overview?country=CH", "/market/overview?country=CH"],
    ["/product/order-genius/cbu", "/dashboard"],
    ["/login", "/dashboard"],
    ["/dashboard?token=bad", "/dashboard"],
    ["//example.com", "/dashboard"],
  ])("keeps only viewer-safe destinations from %s", (target, expected) => {
    useOrigin("www.ojeur.cloud", "", "", "/login");
    render(
      <MemoryRouter initialEntries={["/login?redirect=" + encodeURIComponent(target)]}>
        <AuthProvider><LoginPage /></AuthProvider>
      </MemoryRouter>,
    );
    expect(screen.getByRole("link", { name: "Continue as Viewer" }).getAttribute("href")).toBe(expected);
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
  });

  it.each([null, "google"])("resumes a valid %s session without flashing the form", async (oauthProvider) => {
    useOrigin("www.ojeur.cloud", "", "", "/login");
    localStorage.setItem("jato_auth_token", "saved");
    vi.mocked(fetchAuthEndpoint).mockResolvedValueOnce(Response.json({ username: "user", role: "viewer", oauthProvider }));
    render(
      <MemoryRouter initialEntries={["/login?redirect=/market/overview"]}>
        <AuthProvider>
          <Routes>
            <Route path="/login" element={<LoginPage />} />
            <Route path="/market/overview" element={<AuthState />} />
          </Routes>
        </AuthProvider>
      </MemoryRouter>,
    );
    expect(screen.queryByLabelText("Username")).toBeNull();
    expect((await screen.findByTestId("username")).textContent).toBe("user");
    expect(fetchAuthEndpoint).toHaveBeenCalledTimes(1);
    expect(vi.mocked(fetchAuthEndpoint).mock.calls[0]?.[0]).toBe("/auth/me?requireSession=true");
  });

  it.each([401, 503])("distinguishes an expired session from a temporary failure (%i)", async (status) => {
    useOrigin("www.ojeur.cloud", "", "", "/login");
    localStorage.setItem("jato_auth_token", "saved");
    vi.mocked(fetchAuthEndpoint).mockResolvedValueOnce(new Response(null, { status }));
    render(<MemoryRouter><AuthProvider><LoginPage /></AuthProvider></MemoryRouter>);
    expect(await screen.findByLabelText("Username")).toBeTruthy();
    expect(localStorage.getItem("jato_auth_token")).toBe(status === 401 ? null : "saved");
    expect(screen.getByText(status === 401 ? "Continue as Viewer" : "Retry session check")).toBeTruthy();
  });

  it("ignores unsupported OAuth callback credentials on Candidate", () => {
    useOrigin(
      "candidate.ojeur.cloud",
      "",
      "?token=active-token&username=admin&role=admin",
    );

    render(<AuthProvider><AuthState /></AuthProvider>);

    expect(screen.getByTestId("username").textContent).toBe("anonymous");
    expect(screen.getByTestId("role").textContent).toBe("viewer");
    expect(screen.getByTestId("token").textContent).toBe("none");
    expect(localStorage.getItem("jato_auth_token")).toBeNull();
  });

  it("rejects Candidate OAuth credentials before providers can store them", () => {
    const replace = vi.fn();
    useOrigin(
      "candidate.ojeur.cloud",
      "",
      "?token=active-token&username=admin&role=admin&country=DK",
      "/product/order-genius",
      "#bom",
      replace,
    );

    render(<OAuthGate><div>Candidate app</div></OAuthGate>);

    expect(screen.queryByText("Candidate app")).toBeNull();
    expect(localStorage.getItem("jato_auth_token")).toBeNull();
    expect(localStorage.getItem("jato_user_name")).toBeNull();
    expect(localStorage.getItem("jato_user_role")).toBeNull();
    expect(replace).toHaveBeenCalledWith(
      "/product/order-genius?country=DK#bom",
    );
  });

  it("validates a stored Candidate session against auth/me immediately", async () => {
    useOrigin("candidate.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "candidate-token");
    localStorage.setItem("jato_user_name", "admin");
    localStorage.setItem("jato_user_role", "admin");
    vi.mocked(fetchAuthEndpoint).mockResolvedValue(Response.json({
      username: "admin",
      role: "admin",
      primaryCountry: null,
      secondaryCountries: [],
      preferredLandingPage: null,
      profileComplete: false,
    }));

    render(<AuthProvider><AuthState /></AuthProvider>);

    expect(screen.getByTestId("username").textContent).toBe("admin");
    expect(screen.getByTestId("role").textContent).toBe("admin");
    expect(screen.getByTestId("token").textContent).toBe("candidate-token");

    await waitFor(() => expect(fetchAuthEndpoint).toHaveBeenCalledTimes(1));
    const [, init] = vi.mocked(fetchAuthEndpoint).mock.calls[0] ?? [];
    const headers = new Headers(init?.headers);
    expect(headers.get("X-User-Name")).toBe("admin");
    expect(headers.get("X-Auth-Token")).toBe("candidate-token");
  });

  it("preserves Active stored identity and does not refresh without a token", () => {
    useOrigin("www.ojeur.cloud", "");
    localStorage.setItem("jato_user_name", "active-user");
    localStorage.setItem("jato_user_role", "editor");

    render(<AuthProvider><AuthState /></AuthProvider>);

    expect(screen.getByTestId("username").textContent).toBe("active-user");
    expect(screen.getByTestId("role").textContent).toBe("editor");
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
  });

  it("asks Active to verify the real session without clearing cached drafts or redirecting", async () => {
    useOrigin("www.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "expired-token");
    localStorage.setItem("jato_user_name", "admin");
    vi.mocked(fetchAuthEndpoint).mockResolvedValueOnce(new Response(null, { status: 401 }));

    render(<AuthProvider><AuthState /><RefreshProbe requireSession /></AuthProvider>);
    fireEvent.click(screen.getByRole("button", { name: "Probe auth" }));

    await waitFor(() => expect(screen.getByTestId("refresh-result").textContent).toBe("invalid"));
    expect(fetchAuthEndpoint).toHaveBeenCalledWith("/auth/me?requireSession=true", expect.objectContaining({ cache: "no-store" }));
    expect(localStorage.getItem("jato_auth_token")).toBe("expired-token");
    expect(screen.getByTestId("username").textContent).toBe("admin");
  });

  it("returns an invalid result without probing when Candidate has no token", async () => {
    useOrigin("candidate.ojeur.cloud", "");

    render(
      <AuthProvider>
        <RefreshProbe />
      </AuthProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: "Probe auth" }));
    await waitFor(() => expect(screen.getByTestId("refresh-result").textContent).toBe("invalid"));
    expect(fetchAuthEndpoint).not.toHaveBeenCalled();
  });

  it("clears an invalid Candidate session instead of granting access", async () => {
    useOrigin("candidate.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "invalid-token");
    localStorage.setItem("jato_user_name", "admin");
    localStorage.setItem("jato_user_role", "admin");
    vi.mocked(fetchAuthEndpoint).mockResolvedValue(
      new Response("Unauthorized", { status: 401 }),
    );

    render(<AuthProvider><AuthState /></AuthProvider>);

    await waitFor(() => expect(fetchAuthEndpoint).toHaveBeenCalledTimes(1));
    await waitFor(() => {
      expect(screen.getByTestId("username").textContent).toBe("none");
    });
    expect(localStorage.getItem("jato_auth_token")).toBeNull();
    expect(screen.getByTestId("role").textContent).toBe("none");
    expect(screen.getByTestId("token").textContent).toBe("none");
  });

  it("preserves the Candidate session when a probe cannot reach auth/me", async () => {
    useOrigin("candidate.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "candidate-token");
    localStorage.setItem("jato_user_name", "admin");
    localStorage.setItem("jato_user_role", "admin");
    vi.mocked(fetchAuthEndpoint).mockRejectedValue(new Error("network down"));

    render(
      <AuthProvider>
        <AuthState />
        <RefreshProbe />
      </AuthProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: "Probe auth" }));
    await waitFor(() => expect(screen.getByTestId("refresh-result").textContent).toBe("error"));
    expect(localStorage.getItem("jato_auth_token")).toBe("candidate-token");
    expect(screen.getByTestId("username").textContent).toBe("admin");
  });

  it("keeps a Candidate session for a preserved 401 probe while reporting invalid", async () => {
    useOrigin("candidate.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "expired-token");
    localStorage.setItem("jato_user_name", "admin");
    localStorage.setItem("jato_user_role", "admin");
    vi.mocked(fetchAuthEndpoint)
      .mockResolvedValueOnce(Response.json({
        username: "admin",
        role: "admin",
        primaryCountry: null,
        secondaryCountries: [],
        preferredLandingPage: null,
        profileComplete: false,
      }))
      .mockResolvedValueOnce(new Response("Unauthorized", { status: 401 }));

    render(
      <AuthProvider>
        <AuthState />
        <RefreshProbe />
      </AuthProvider>,
    );

    await waitFor(() => expect(fetchAuthEndpoint).toHaveBeenCalledTimes(1));
    fireEvent.click(screen.getByRole("button", { name: "Probe auth" }));
    await waitFor(() => expect(screen.getByTestId("refresh-result").textContent).toBe("invalid"));
    expect(localStorage.getItem("jato_auth_token")).toBe("expired-token");
    expect(screen.getByTestId("username").textContent).toBe("admin");
  });

  it("does not clear a Candidate session for an auth service failure", async () => {
    useOrigin("candidate.ojeur.cloud", "");
    localStorage.setItem("jato_auth_token", "candidate-token");
    localStorage.setItem("jato_user_name", "admin");
    localStorage.setItem("jato_user_role", "admin");
    vi.mocked(fetchAuthEndpoint).mockResolvedValue(new Response("Service unavailable", { status: 503 }));

    render(
      <AuthProvider>
        <AuthState />
        <RefreshProbe />
      </AuthProvider>,
    );

    fireEvent.click(screen.getByRole("button", { name: "Probe auth" }));
    await waitFor(() => expect(screen.getByTestId("refresh-result").textContent).toBe("error"));
    expect(localStorage.getItem("jato_auth_token")).toBe("candidate-token");
    expect(screen.getByTestId("username").textContent).toBe("admin");
  });
});
