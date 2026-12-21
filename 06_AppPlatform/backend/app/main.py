import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
from starlette.types import Receive, Scope, Send

from app.api.cache_headers import response_has_cache_control
from app.api.routes.assistant import router as assistant_router
from app.api.routes.auth import router as auth_router
from app.api.routes.analysis import router as analysis_router
from app.api.routes.data_management import router as data_management_router
from app.api.routes.engineering import router as engineering_router
from app.api.routes.filters import router as filters_router
from app.api.routes.health import router as health_router
from app.api.routes.market_scan import router as market_scan_router
from app.api.routes.metadata import router as metadata_router
from app.api.routes.msrp_monthly_update import router as msrp_monthly_update_router, swiss_router
from app.api.routes.msrp import router as msrp_router
from app.api.routes.msrp_links import router as msrp_links_router
from app.api.routes.msrp_workflow import router as msrp_workflow_router
from app.api.routes.platform_db import router as platform_db_router
from app.api.routes.review import router as review_router
from app.api.routes.hermes import router as hermes_router
from app.api.routes.engineering_config import router as engineering_config_router
from app.api.routes.presence import router as presence_router
from app.api.routes.review_cases import router as review_cases_router
from app.api.routes.msrp_dryrun_dashboard import router as msrp_dryrun_dashboard_router
from app.api.routes.coc_match import router as coc_match_router
from app.api.routes.advanced_analysis import router as advanced_analysis_router
from app.api.routes.order_genius import router as order_genius_router
from app.api.routes.material_assets import router as material_assets_router
from app.api.routes.lease_comparison import router as lease_comparison_router
from app.api.routes.order_genius_vehicle_allocation import router as order_genius_vehicle_allocation_router
from app.core.config import (
    API_PREFIX,
    APP_NAME,
    APP_VERSION,
    AUTH_REQUIRED,
    CORS_ORIGINS,
)
from app.core.security import get_authenticated_user
from app.core.startup_validation import run_startup_validation

run_startup_validation()

_mcp_server = None
_mcp_paths: frozenset[str] = frozenset()
if os.getenv("APP_RELEASE_ROLE") == "active" and os.getenv("OJEUR_MCP_ENABLE_ACTIVE") == "true":
    from app.ojeur_mcp import MCP_HTTP_PATH, MCP_METADATA_PATH, create_release_server

    _mcp_server = create_release_server()
    _mcp_paths = frozenset({MCP_HTTP_PATH, MCP_METADATA_PATH})


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if _mcp_server is None:
        yield
    else:
        async with _mcp_server.session_manager.run():
            yield


class PageDataGZip(GZipMiddleware):
    # Only bulk JSON reads. Leave authentication, exports and MCP streams alone.
    post_paths = frozenset({
        f"{API_PREFIX}/analysis/overview",
        f"{API_PREFIX}/market-scan/deck",
        f"{API_PREFIX}/market-scan/hero-product-deck",
        f"{API_PREFIX}/market-scan/swiss-regions/query",
        f"{API_PREFIX}/advanced-analysis/transfer-mart",
        f"{API_PREFIX}/advanced-analysis/competitor-set",
        f"{API_PREFIX}/market-scan/positioning-pricing-deck",
        f"{API_PREFIX}/market-scan/version-comparison-deck",
        f"{API_PREFIX}/order-genius/matrix/batch",
    })

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and (
            (scope["method"] == "POST" and scope["path"] in self.post_paths)
            or (scope["method"] == "GET" and scope["path"] == f"{API_PREFIX}/market-scan/swiss-regions")
        ):
            # Starlette checks for a substring, which also matches gzip;q=0.
            encodings = Headers(scope=scope).get("accept-encoding", "")
            if any(token.strip() == "gzip" for token in encodings.split(",")):
                await super().__call__(scope, receive, send)
                return
        await self.app(scope, receive, send)


app = FastAPI(title=APP_NAME, version=APP_VERSION, lifespan=lifespan)
app.add_middleware(PageDataGZip, minimum_size=4096, compresslevel=5)
if _mcp_server is not None:
    mcp_asgi = _mcp_server.streamable_http_app()
    for location in sorted(_mcp_paths):
        app.add_route(location, mcp_asgi, include_in_schema=False)

_AUTH_PUBLIC_PATHS = frozenset(
    {
        "/healthz",
        "/readyz",
        f"{API_PREFIX}/auth/login",
    }
)


@app.middleware("http")
async def enforce_required_auth(request: Request, call_next):
    if (
        AUTH_REQUIRED
        and request.method != "OPTIONS"
        and request.url.path not in _AUTH_PUBLIC_PATHS
        # The exact MCP routes use the SDK's OAuth middleware, not site sessions.
        and request.url.path not in _mcp_paths
    ):
        try:
            get_authenticated_user(
                request.headers.get("X-Auth-Token"),
                request.headers.get("X-User-Name", "anonymous"),
            )
        except HTTPException as exc:
            return JSONResponse(
                status_code=exc.status_code,
                content={"detail": exc.detail},
                headers=exc.headers,
            )
    return await call_next(request)


@app.middleware("http")
async def add_default_api_cache_control(request: Request, call_next):
    response = await call_next(request)
    if (
        request.url.path.startswith(f"{API_PREFIX}/")
        and not response_has_cache_control(response)
    ):
        response.headers["Cache-Control"] = "no-store"
    return response

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health_router)
app.include_router(metadata_router, prefix=API_PREFIX)
app.include_router(filters_router, prefix=API_PREFIX)
app.include_router(analysis_router, prefix=API_PREFIX)
app.include_router(assistant_router, prefix=API_PREFIX)
app.include_router(market_scan_router, prefix=API_PREFIX)
app.include_router(data_management_router, prefix=API_PREFIX)
app.include_router(platform_db_router, prefix=API_PREFIX)
app.include_router(engineering_router, prefix=API_PREFIX)
app.include_router(engineering_config_router, prefix=API_PREFIX)
app.include_router(msrp_router, prefix=API_PREFIX)
app.include_router(msrp_links_router, prefix=API_PREFIX)
app.include_router(msrp_workflow_router, prefix=API_PREFIX)
app.include_router(msrp_monthly_update_router, prefix=API_PREFIX)
app.include_router(swiss_router, prefix=API_PREFIX)
app.include_router(review_router, prefix=API_PREFIX)
app.include_router(review_cases_router, prefix=API_PREFIX)
app.include_router(msrp_dryrun_dashboard_router, prefix=API_PREFIX)
app.include_router(hermes_router, prefix=API_PREFIX)
app.include_router(auth_router, prefix=API_PREFIX)
app.include_router(presence_router, prefix=API_PREFIX)
app.include_router(coc_match_router, prefix=API_PREFIX)
app.include_router(order_genius_router, prefix=API_PREFIX)
app.include_router(material_assets_router, prefix=API_PREFIX)
app.include_router(order_genius_vehicle_allocation_router, prefix=API_PREFIX)
app.include_router(lease_comparison_router, prefix=API_PREFIX)
app.include_router(advanced_analysis_router, prefix=API_PREFIX)
