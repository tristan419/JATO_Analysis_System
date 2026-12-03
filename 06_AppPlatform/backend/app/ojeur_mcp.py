"""Optional Ojeur MCP resource server. It does not issue credentials."""

import json
import os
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
from mcp.types import ToolAnnotations

from app.api.schemas import AssistantAnalysisRequest
from app.core.security import UserContext
from app.db.models import User
from app.db.session import get_session_factory
from app.services.assistant_analysis_service import run_assistant_analysis

SCOPE = "analysis:assistant:read"
MCP_HTTP_PATH = "/mcp"
MCP_METADATA_PATH = f"/.well-known/oauth-protected-resource{MCP_HTTP_PATH}"


class OjeurTokenVerifier:
    def __init__(
        self, issuer: str, jwks_url: str, resource: str, client_id: str,
        account_links: dict[str, UUID],
    ):
        self.issuer = issuer
        self.resource = resource
        self.client_id = client_id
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
        if not isinstance(subject, str) or claims.get("client_id", claims.get("azp")) != self.client_id:
            return None
        account_id = self.account_links.get(subject)
        if account_id is None:
            return None
        scope = claims.get("scope")
        return AccessToken(
            token=token, client_id=self.client_id, subject=str(account_id),
            scopes=scope.split() if isinstance(scope, str) else [],
            expires_at=claims["exp"], resource=self.resource,
        )


def create_server(
    issuer: str, jwks_url: str, resource: str, client_id: str,
    account_links: dict[str, str],
) -> FastMCP:
    resource_url = urlsplit(resource)
    if (
        not client_id.strip()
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
        token_verifier=OjeurTokenVerifier(issuer, jwks_url, resource, client_id, account_ids),
        auth=auth,
    )

    @server.tool(
        annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False),
        meta={"securitySchemes": [{"type": "oauth2", "scopes": [SCOPE]}]},
        structured_output=True,
    )
    def query_ojeur_market_data(query: AssistantAnalysisRequest) -> dict[str, object]:
        """Read Ojeur registration totals: compare 2–5 countries, trend a model,
        or retrieve the existing powertrain mix chart. Query once per question.
        Use the returned figures and effective filters; missing data is not zero.
        """
        token = get_access_token()
        if not token or not token.subject or SCOPE not in token.scopes:
            raise ToolError("Connect your Ojeur account to query market data.")
        with get_session_factory()() as db:
            account = db.get(User, UUID(token.subject))
            if not account or not account.is_active:
                raise ToolError("The linked Ojeur account is unavailable.")
            user = UserContext(role=account.role, name=account.username)
        try:
            return run_assistant_analysis(query, user, dashboard_reader=True)
        except HTTPException as exc:
            raise ToolError(json.dumps(exc.detail, ensure_ascii=False)) from None

    return server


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
    )
