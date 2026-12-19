"""Optional Ojeur MCP resource server. It does not issue credentials."""

import base64
import json
import os
from typing import Annotated
from urllib.parse import urlsplit
from uuid import UUID

import anyio
import jwt
from fastapi import HTTPException
from mcp.server.auth.middleware.auth_context import get_access_token
from mcp.server.auth.provider import AccessToken
from mcp.server.auth.settings import AuthSettings
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import BlobResourceContents, CallToolResult, EmbeddedResource, ToolAnnotations
from pydantic import Field

from app.api.market_query_schemas import MarketExport, MarketFilters, MarketQuery, Name
from app.api.schemas import AssistantAnalysisRequest
from app.core.security import UserContext, is_admin
from app.db.models import User
from app.db.session import get_session_factory
from app.services.assistant_analysis_service import run_assistant_analysis
from app.services import market_query_service as market
from app.services.market_query_export import export_market_query

SCOPE = "analysis:assistant:read"
MCP_HTTP_PATH = "/mcp"
MCP_METADATA_PATH = f"/.well-known/oauth-protected-resource{MCP_HTTP_PATH}"
READ_TOOL = {
    "annotations": ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False),
    "meta": {"securitySchemes": [{"type": "oauth2", "scopes": [SCOPE]}]},
    "structured_output": True,
}


def _linked_account() -> UserContext:
    token = get_access_token()
    if not token or not token.subject or SCOPE not in token.scopes:
        raise ToolError("Connect your Ojeur account to query market data.")
    with get_session_factory()() as db:
        account = db.get(User, UUID(token.subject))
        if not account or not account.is_active:
            raise ToolError("The linked Ojeur account is unavailable.")
        return UserContext(role=account.role, name=account.username)


def _run(func, *args, **kwargs):
    try:
        return func(*args, **kwargs)
    except HTTPException as exc:
        raise ToolError(json.dumps(exc.detail, ensure_ascii=False)) from None


class OjeurTokenVerifier:
    def __init__(
        self, issuer: str, jwks_url: str, resource: str, client_ids: frozenset[str],
        account_links: dict[str, UUID],
    ):
        self.issuer = issuer
        self.resource = resource
        self.client_ids = client_ids
        self.account_links = account_links
        self.jwks = jwt.PyJWKClient(jwks_url, timeout=5)

    async def verify_token(self, token: str) -> AccessToken | None:
        return await anyio.to_thread.run_sync(self._verify, token)

    def _verify(self, token: str) -> AccessToken | None:
        try:
            key = self.jwks.get_signing_key_from_jwt(token).key
            claims = jwt.decode(
                token, key, algorithms=["RS256"], issuer=self.issuer, audience=self.resource,
                options={"require": ["exp", "sub"]},
            )
        except (jwt.PyJWTError, KeyError, ValueError, TypeError, AttributeError):
            return None
        subject = claims["sub"]
        client = claims.get("client_id", claims.get("azp"))
        if not isinstance(subject, str) or not isinstance(client, str) or client not in self.client_ids:
            return None
        if claims.get("azp", client) != client:
            return None
        account_id = self.account_links.get(subject)
        if account_id is None:
            return None
        scope = claims.get("scope")
        return AccessToken(
            token=token, client_id=client, subject=str(account_id),
            scopes=scope.split() if isinstance(scope, str) else [],
            expires_at=claims["exp"], resource=self.resource,
        )


def create_server(
    issuer: str, jwks_url: str, resource: str, client_id: str,
    account_links: dict[str, str],
    *,
    enable_v2: bool = False,
    additional_client_ids: tuple[str, ...] = (),
) -> FastMCP:
    resource_url = urlsplit(resource)
    if (
        any(not cid.strip() or cid != cid.strip() or cid == "*" for cid in (client_id, *additional_client_ids))
        or any(parts.scheme != "https" or not parts.hostname or parts.username or parts.password
               for parts in map(urlsplit, (issuer, jwks_url, resource)))
        or resource_url.path != MCP_HTTP_PATH or resource_url.query or resource_url.fragment
    ):
        raise ValueError("Configure HTTPS issuer, JWKS, /mcp resource and OAuth client ID")
    if not isinstance(account_links, dict) or not account_links or any(
        not isinstance(subject, str) or not subject.strip() or not isinstance(account_id, str)
        for subject, account_id in account_links.items()
    ):
        raise ValueError("Configure OAuth subjects mapped to existing Ojeur account UUIDs")
    account_ids = {subject: UUID(account_id) for subject, account_id in account_links.items()}
    if len(set(account_ids.values())) != len(account_ids):
        raise ValueError("Each Ojeur account must have a separate OAuth identity")
    auth = AuthSettings(issuer_url=issuer, resource_server_url=resource, required_scopes=[SCOPE])
    if str(auth.issuer_url) != issuer:
        raise ValueError("Use the exact canonical OAuth issuer URL, including any trailing slash")
    server = FastMCP(
        "Ojeur Market Data", host="127.0.0.1", port=8765,
        stateless_http=True, json_response=True,
        transport_security=TransportSecuritySettings(
            allowed_hosts=[resource_url.netloc, "127.0.0.1:*", "localhost:*"],
            allowed_origins=[f"https://{resource_url.netloc}"],
        ),
        token_verifier=OjeurTokenVerifier(issuer, jwks_url, resource, frozenset((client_id, *additional_client_ids)), account_ids),
        auth=auth,
    )

    @server.tool(**READ_TOOL)
    def query_ojeur_market_data(query: AssistantAnalysisRequest) -> dict[str, object]:
        """Read Ojeur registration totals: compare 2–5 countries, trend a model,
        or retrieve the existing powertrain mix chart. Query once per question.
        Use the returned figures and effective filters; missing data is not zero.
        """
        return _run(run_assistant_analysis, query, _linked_account(), dashboard_reader=True)

    if enable_v2:
        _register_v2(server)
    return server


def _register_v2(server: FastMCP) -> None:
    def read(func, *args):
        if not is_admin(_linked_account().role):
            raise ToolError("Market Query V2 is limited to administrators during the pilot.")
        return _run(func, *args)

    @server.tool(**READ_TOOL)
    def list_datasets() -> dict[str, object]:
        """Discover authorized published datasets. Start here if the dataset is unknown."""
        return read(market.list_datasets)

    @server.tool(**READ_TOOL)
    def list_countries(dataset: Name = market.DATASET) -> dict[str, object]:
        """Read actual markets and observed months, including reported zero months."""
        return read(market.list_countries, dataset)

    @server.tool(**READ_TOOL)
    def describe_schema(dataset: Name = market.DATASET) -> dict[str, object]:
        """Discover field IDs, types, definitions, Dashboard mappings, chart IDs, source snapshots and valid metrics."""
        return read(market.describe_schema, dataset)

    @server.tool(**READ_TOOL)
    def get_field_values(
        field: Name, dataset: Name = market.DATASET, filters: MarketFilters | None = None,
        search: Annotated[str, Field(max_length=200)] = "",
        limit: Annotated[int, Field(ge=1, le=200)] = 50,
        offset: Annotated[int, Field(ge=0, le=100_000)] = 0,
    ) -> dict[str, object]:
        """Find actual field values under current filters. Reuse returned values in query_data."""
        return read(market.get_field_values, dataset, field, filters or MarketFilters(), search, limit, offset)

    @server.tool(**READ_TOOL)
    def query_data(query: MarketQuery) -> dict[str, object]:
        """Read registrations, rankings or market shares grouped by actual fields. Null countries means all markets.
        Without time_range, snapshots use the latest month covered by every selected market. Set
        latest_per_country=true for individually dated snapshots. Explicit time groups instead show up to 12 months.
        Use columns instead of group_by for raw rows; columns=["*"] reads all authorized raw fields. Pass datasetVersion as
        dataset_version and nextOffset as offset to continue the same result. Null is unknown, not zero.
        """
        return read(market.market_query, query)

    @server.tool(**READ_TOOL)
    def compare_data(query: MarketQuery) -> dict[str, object]:
        """Compare markets, models or time periods. Set comparisons to MoM, YoY, YTD or R12 as needed.
        Omit time_range and time group for the latest common month. Use latest_per_country=true
        only for separately dated results, not a same-month ranking.
        Monthly comparison rows need complete source windows; unavailable comparisons return null.
        """
        return read(market.market_query, query)

    @server.tool(**READ_TOOL)
    def get_chart_data(
        group: Name, chart: Name, dataset: Name = market.DATASET, filters: MarketFilters | None = None,
        limit: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> dict[str, object]:
        """Run an existing Dashboard chart using its exact group and chart IDs from describe_schema."""
        return read(market.get_chart_data, dataset, group, chart, filters or MarketFilters(), limit)

    @server.tool(**READ_TOOL)
    def export_data(request: MarketExport) -> CallToolResult:
        """Export an authorized query to CSV, JSON or XLSX. Use the same query and dataset version.
        Large files must use the authenticated POST /v1/analysis/market-query/export endpoint.
        """
        content, metadata = read(export_market_query, request)
        if len(content) > 750_000:
            raise ToolError("Export too large for MCP. Use the authenticated export endpoint or narrow the query.")
        return CallToolResult(
            structuredContent=metadata,
            content=[EmbeddedResource(
                type="resource", resource=BlobResourceContents(
                    uri=f"ojeur://exports/{metadata['filename']}", mimeType=metadata["mimeType"],
                    blob=base64.b64encode(content).decode("ascii"),
                ),
            )],
        )


def create_release_server() -> FastMCP:
    resource = os.environ["OJEUR_MCP_RESOURCE_URL"]
    release_host = {"active": "www.ojeur.cloud", "candidate": "candidate.ojeur.cloud"}.get(
        os.getenv("APP_RELEASE_ROLE", "")
    )
    if urlsplit(resource).netloc != release_host:
        raise ValueError("The Ojeur MCP resource must match the configured release environment")
    return create_server(
        os.environ["OJEUR_MCP_ISSUER"], os.environ["OJEUR_MCP_JWKS_URL"], resource,
        os.environ["OJEUR_MCP_CLIENT_ID"], json.loads(os.environ["OJEUR_MCP_ACCOUNT_LINKS"]),
        enable_v2=os.environ.get("OJEUR_MCP_ENABLE_V2") == "true",
        additional_client_ids=tuple(cid.strip() for cid in os.getenv("OJEUR_MCP_ADDITIONAL_CLIENT_IDS", "").split(",") if cid.strip()),
    )
