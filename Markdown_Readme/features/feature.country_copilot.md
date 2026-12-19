# Add minimum integration API contract tests

## Status
implemented

## Ojeur structured read pilot

- One authenticated admin-only `POST /v1/analysis/assistant-query`: compare
  country registrations, trend a named model, or retrieve the existing
  `powertrain_mix` chart. Reuse Dashboard query functions and dataset version;
  never pass model-generated column names, raw SQL, or exports to the warehouse.
- Normalize country aliases and resolve model/powertrain/channel values against
  actual filter options. Reject ambiguous or unavailable filters, unsupported
  intents and dates beyond common coverage; never widen the query silently.
  Default to the last 12 months through the latest common available month.
- Return the effective filters, per-country latest month, dataset version,
  query ID, data and original Dashboard request together. The source page link
  does not automatically apply the returned filters.
- Acceptance: Swedish/Danish comparison, Swedish Model Y trend and the
  Dashboard powertrain chart match the existing routes on the same snapshot.
  Rephrased/normalized filters reproduce the same result; missing fields and
  ambiguous powertrain values do not become zero or all-market queries.
- No anonymous MCP access, separate warehouse, or change to monthly update.
  An Active pilot requires separate approval and uses the existing release gates.
- Local verification: 221 tests passed. One existing Country Chat model-option
  test also fails with the unmodified semantic module and is outside this pilot.

### ChatGPT MCP pilot

- One read-only tool, `query_ojeur_market_data`, uses the same request schema,
  aggregate query and dataset version as the existing Ojeur endpoint. This
  V1 tool does not export raw data. No additional warehouse, web session, or
  pasted API key.
- ChatGPT account linking requires an OAuth issuer supporting S256 PKCE, MCP
  discovery, a ChatGPT client, and resource-bound tokens. The existing Ojeur
  Google sign-in is an OAuth client, not this issuer. Use an established
  provider. Bind only enrolled pilot identities (issuer and exact OAuth `sub`)
  to existing Ojeur account UUIDs in server configuration. Do not bind by
  email, accept a caller-supplied account ID, or grant access just from a role
  claim in the token.
- The existing FastAPI service hosts the MCP route and discovery path. It is
  off by default, requires both `APP_RELEASE_ROLE=active` and
  `OJEUR_MCP_ENABLE_ACTIVE=true`, and cannot be enabled on Candidate by a
  shared environment file. The existing nginx installer forwards only `/mcp`
  and `/.well-known/oauth-protected-resource/mcp` for this feature. Configure `OJEUR_MCP_ISSUER`,
  `OJEUR_MCP_JWKS_URL`, `OJEUR_MCP_RESOURCE_URL` (ending in `/mcp`), and
  `OJEUR_MCP_CLIENT_ID`, and `OJEUR_MCP_ACCOUNT_LINKS` (a JSON object mapping
  exact OAuth subjects to one distinct UUID each, from that environment's
  account store). Active requires the exact audience `https://www.ojeur.cloud/mcp`.
  Use the exact issuer URL from discovery. The issuer must mint RS256 access
  tokens for that resource, with `scope=analysis:assistant:read` and the
  configured `client_id` (or `azp`). No custom account claim is needed. Each
  tool call checks the linked account's current status and Dashboard read role.
  This is market analytics, not the country/brand-scoped ordering data. The
  site's existing `assistant-query` API remains admin-only. Candidate must use
  its sandbox account DB and published JATO snapshot.
- Release with the existing gates and the enable flag off. Install the nginx
  routes through the existing installer, then activate only with the scoped
  OAuth client, a verified subject-to-account mapping, and the usual Active
  restart approval. Verify discovery, 401 for anonymous requests, and a
  successful linked sign-in. On disconnect a previously issued JWT may stay
  valid until expiry; removing the account link (or disabling MCP) and
  restarting via the approved Active workflow closes the pilot immediately.
- In ChatGPT, verify the three Dashboard parity cases above, including one
  call per supported question and clear handling of ambiguous filters. Never
  answer a missing or unauthorized value as zero.
- Local contract check: from `06_AppPlatform/backend`, run
  `python -m pytest -q tests/integration/test_api_contracts.py tests/unit/test_security.py`
  with the backend requirements installed. The test uses a synthetic signed
  token and test dataset; it does not prove live OAuth enrollment or deployment.

### Gemini web (separate OAuth client)

- Keep the existing ChatGPT client in `OJEUR_MCP_CLIENT_ID`. Optional
  `OJEUR_MCP_ADDITIONAL_CLIENT_IDS` is a comma-separated list of exact,
  separately registered OAuth client IDs. Omit it to keep the original
  client only. No client secrets are needed on the resource server.
- In Gemini's Connectors → Create custom app, enter the Active MCP URL.
  For manual registration copy the redirect URI Gemini generates for this
  connection. Register that exact URI on a dedicated third-party web
  application, not a wildcard. Enable only user-delegated
  `analysis:assistant:read` for the Active API; do not grant client
  credentials, anonymous access or Management API permissions.
- Enter that application's credentials only in Gemini's additional settings.
  The same issuer, audience, subject binding and current account checks apply.
  Verify a real tools/list and a read-only query after release. A successful
  Google or Auth0 login alone does not prove the MCP server accepted the token.
  Removing the additional ID at the next service restart disables that client.

### Market Query V2

Use `describe_schema.dashboardFields` to select the same columns as the site.
For raw rows, `columns: ["*"]` selects every authorized source field; months
are represented by the registrations metric, and source YTD snapshots must not
be added across months. The normal scan, response and export limits still apply.

- `list_datasets`, `list_countries`, `describe_schema` and
  `get_field_values` discover the published JATO registrations snapshot.
  Field IDs and types come from Parquet. Country/month coverage comes from
  observed numeric cells; a true zero counts and a blank does not. Past
  source-level zero imputation cannot be undone without source coverage data.
  Country-specific fields can be grouped or filtered where they exist.
- `query_data` and `compare_data` use the same service as
  `POST /v1/analysis/market-query`. Null `filters.countries` means all
  published markets. Use exact discovered field IDs under `fields` for typed
  membership or `ranges` for inclusive numeric/date ranges. Select either
  `group_by` with optional Month/Quarter/Year, or `columns` for paginated
  raw configuration rows; there is no arbitrary SQL. Use `datasetVersion`
  and `nextOffset` for a stable continuation, and retry on version conflict.
- Registration volume is summed from monthly values, not configuration
  counts or annual columns. Numeric field metrics are unweighted avg/min/max
  of matching configurations with observed registrations data in the bucket.
  Market share is a percentage within the selected markets and period
  (split by country if grouped); other criteria do not narrow the denominator
  unless explicitly listed in `share_base_filters`. Rank is by registrations
  within each output period. MoM/YoY return percent change; YTD/R12 return
  cumulative registrations; a missing window or zero comparison denominator
  yields null. Comparisons use monthly rows (Month is added when no time
  grouping was selected). A cross-market comparison requires the complete
  window in every selected country so its market footprint cannot change.
  Current-period and comparison-window coverage gaps are returned separately
  even if the remaining markets have usable totals.
- `get_chart_data` calls the existing Dashboard chart dispatcher with the
  same group, chart and effective request. `export_data` runs the same query
  without the page offset, creates CSV/JSON/XLSX, and returns a bounded MCP
  file resource. Authenticated clients can download larger results through
  `POST /v1/analysis/market-query/export` with `{query, format, max_rows}`.
  Exports do not create public links or store files. The export fails rather
  than truncating when rows/size exceed the limit. ChatGPT file rendering must
  be verified in the personal plugin.
- The V2 pilot is restricted to linked admins and exposes only the published
  market dataset, not the database schema at large, protected fields, PI/FOB,
  or files. Newly published months, countries, and fields in that snapshot
  are picked up automatically. Independent data sources still need an
  approved published dataset and modelled permissions; no cross-source joins
  are enabled. No new dependencies or tables.
- V1 and its permissions are unchanged. On Active, V2 tool registration is
  opt-in via `OJEUR_MCP_ENABLE_V2=true` alongside the existing MCP flag,
  after review and normal release approval. Candidate can validate the
  authenticated site API against the sandbox; its public MCP stays disabled.
  Refresh the plugin tool list after enabling V2 and verify the cross-market,
  model-trend, and existing chart samples against the same Dashboard snapshot.

## Category
backend · source: codex

## Summary
Added route-level TestClient contract tests for Market Scan deck custom time range, Analysis query, Country Chat, request validation, and frontend API path/type sync.

## Backend

- 06_AppPlatform/backend/tests/integration/test_api_contracts.py

## Tests

- **backendPytest**: 5 passed (tests/integration/test_api_contracts.py)

## Linked Dev Events

- `dev_evt_20260518_010411_331753`

## Docs

- Markdown_Readme/features/feature.country_copilot.md

## Next Steps

- Wire contract tests into CI diagnostics
- Expand only when a regression repeats

*Auto-generated by Hermes DevSync. Last updated: 2026-05-29T06:03:28.511036+00:00*
