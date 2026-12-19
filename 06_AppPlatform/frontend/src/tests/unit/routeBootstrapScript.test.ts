import { describe, expect, it } from "vitest";

import indexHtml from "../../../index.html?raw";
import mainEntry from "../../main.tsx?raw";

describe("route bootstrap script", () => {
  it("applies cached route decisions before React loads", () => {
    const cachedDecisionBranch = indexHtml.match(
      /var cachedDecision = readDecision\(decisionKey\);[\s\S]*?if \(cachedDecision\) \{[\s\S]*?redirectTo\(cachedDecision\.target, cachedDecision\);[\s\S]*?return;[\s\S]*?\}/,
    );

    expect(cachedDecisionBranch?.[0]).toBeTruthy();
    expect(cachedDecisionBranch?.[0]).not.toContain("targetHost(cachedDecision.target) === host");
  });

  it("does not block cross-host early redirects on build fingerprint mismatch", () => {
    expect(indexHtml).not.toContain("applyBuildGuard");
    expect(indexHtml).not.toContain("not verified against current");
  });

  it("keeps China-local browser signals on www whenever the www probe works", () => {
    expect(indexHtml).toContain("if (cn.ok && profile.prefersChinaRoute) {");
    expect(indexHtml).toContain("www probe succeeded and the browser has China-local signals; keep the domestic route");
    expect(indexHtml).not.toContain("intl.ms + marginMs < cn.ms");
  });

  it("keeps current www users on the domestic entry after a single www probe failure", () => {
    expect(indexHtml).toContain('if (currentTarget === "cn") {');
    expect(indexHtml).toContain("www is the current entry; keep the domestic route when only the www probe failed once");
  });

  it("does not wait for the intl probe before booting China-local www traffic", () => {
    expect(indexHtml).toContain('var cnProbePromise = probe("cn");');
    expect(indexHtml).toContain('var intlProbePromise = probe("intl");');
    expect(indexHtml).toContain("if (decisionSettled) return;");
    expect(indexHtml).toContain("cnProbePromise.then(function (cn) {");
    expect(indexHtml).toContain("if (profile.prefersChinaRoute && cn.ok) {");
    expect(indexHtml).toContain("completeDecision(cn, null);");
    expect(indexHtml).toContain("Promise.all([cnProbePromise, intlProbePromise]).then(function (results) {");
  });

  it("lets non-China intl browsers boot React without waiting for route probes", () => {
    const directIntlBranch = indexHtml.match(
      /if \(currentTarget === "intl" && !profile\.prefersChinaRoute\) \{[\s\S]*?start the Cloudflare route immediately\.[\s\S]*?return;[\s\S]*?\}/,
    );
    const branchIndex = indexHtml.indexOf('if (currentTarget === "intl" && !profile.prefersChinaRoute) {');
    const probeMarkIndex = indexHtml.indexOf("markProbeInFlight();");

    expect(directIntlBranch?.[0]).toBeTruthy();
    expect(branchIndex).toBeGreaterThan(-1);
    expect(probeMarkIndex).toBeGreaterThan(branchIndex);
  });

  it("keeps the app boot blocked while a cross-host redirect is pending", () => {
    expect(indexHtml).toContain("if (nextHost === host) return false;");
    expect(indexHtml).toContain("return true;");
    expect(indexHtml).toContain("var didRedirect = redirectTo(nextTarget, autoPayload);");
    expect(indexHtml).toContain("if (!didRedirect) {");
    expect(indexHtml).toContain("clearProbeInFlight();");
  });

  it("keeps React out of the static entry imports", () => {
    expect(mainEntry).toContain("const PROBE_INFLIGHT_TTL_MS = 2_200;");
    expect(mainEntry).toContain('import("react")');
    expect(mainEntry).toContain('import("react-dom/client")');
    expect(mainEntry).toContain("React.createElement(");
    expect(mainEntry).not.toMatch(/import\s+[^;]+from\s+["']react["']/);
    expect(mainEntry).not.toContain("<React.StrictMode>");
    expect(mainEntry).not.toContain("<App />");
  });

  it("loads CSS and React during route selection but waits for the probe before rendering", () => {
    expect(mainEntry).toContain('const cssPromise = import("./index.css");');
    expect(mainEntry).toContain("const appModulesPromise = Promise.all([");
    expect(mainEntry).not.toContain("await waitForInitialRouteProbe();");
    expect(mainEntry).toMatch(/await Promise\.all\(\[\s*cssPromise,\s*appModulesPromise,\s*waitForInitialRouteProbe\(\),\s*\]\);[\s\S]*ReactDOM\.createRoot/);
  });

  it("renders a static bootstrap placeholder before React starts", () => {
    expect(indexHtml).toContain('<div id="root">');
    expect(indexHtml).toMatch(/<div id="root"><\/div>\s*<div class="bootstrap-loading" role="status"/);
    expect(indexHtml).toContain("Opening workspace…");
    expect(indexHtml).toContain("Checking access…");
    expect(indexHtml).toContain("#root:has(> .workspace-access-pending)");
    expect(indexHtml).toContain("prefers-reduced-motion: reduce");
    expect(indexHtml).not.toContain("Preparing the nearest access route");
  });
});
