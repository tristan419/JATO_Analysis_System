from dataclasses import dataclass
from typing import Callable

from fastapi import Depends, Header, HTTPException

from app.core.config import AUTH_ENABLED, AUTH_REQUIRED, TOKEN_ROLE_MAP
from app.services.auth_service import session_store


ROLE_LEVEL = {
    "viewer": 1,
    "order_filler": 1,
    "editor": 2,
    "admin": 3,
    "developer": 3,
}

ORDERING_BRANDS = ("OMODA", "JAECOO", "EXLANTIX", "LEPAS", "CHERY", "ICAR")


def ordering_brand_options(session) -> list[str]:
    """Keep pre-launch brands assignable; discover additional brands from the BOM, not JATO."""
    from app.infra.order_genius_repository import list_distinct_brands
    from app.services.ordering_normalization import normalize_brand
    actual = {normalize_brand(raw) for raw in list_distinct_brands(session, include_inactive=True)}
    return [*ORDERING_BRANDS, *sorted(actual.difference(ORDERING_BRANDS, {""}))]


def is_admin(role: str) -> bool:
    return ROLE_LEVEL.get(role, 0) >= ROLE_LEVEL["admin"]


def ordering_brands(session, user: "UserContext") -> set[str] | None:
    """None is unrestricted; an empty assignment always means no brands."""
    if is_admin(user.role):
        return None
    if user.role == "viewer":
        return set()
    from app.db.models import User
    account = session.query(User).filter(User.username == user.name).first()
    assigned = {str(brand).strip().upper() for brand in (account.brands or [])} if account else set()
    return assigned if assigned.issubset(ORDERING_BRANDS) else assigned.intersection(ordering_brand_options(session))


def validate_brand_access(session, user: "UserContext", brand: str | None) -> None:
    allowed = ordering_brands(session, user)
    if allowed is not None and str(brand or "").strip().upper() not in allowed:
        raise HTTPException(403, "Brand not assigned; contact admin / 未获配该品牌，请联系管理员")


def ordering_countries(session, user: "UserContext") -> set[str] | None:
    if is_admin(user.role):
        return None
    from app.db.models import User
    account = session.query(User).filter(User.username == user.name).first()
    return {str(code).strip().upper() for code in
            ([account.primary_country_code] + (account.secondary_country_codes or [])) if code} if account else set()


@dataclass(frozen=True)
class UserContext:
    role: str
    name: str


def _anonymous_viewer(x_user_name: str = "anonymous") -> UserContext:
    return UserContext(
        role="viewer",
        name=str(x_user_name).strip() or "anonymous",
    )


def _token_user(
    x_auth_token: str | None,
    x_user_name: str = "anonymous",
) -> UserContext | None:
    if not x_auth_token:
        return None

    session = session_store.lookup(x_auth_token)
    if session and session.role in ROLE_LEVEL:
        return UserContext(role=session.role, name=session.username)

    if not AUTH_REQUIRED and x_auth_token in TOKEN_ROLE_MAP:
        role = TOKEN_ROLE_MAP[x_auth_token]
        if role not in ROLE_LEVEL:
            raise HTTPException(status_code=403, detail="Invalid role")
        return UserContext(
            role=role,
            name=str(x_user_name).strip() or "anonymous",
        )

    return None


def get_authenticated_user(
    x_auth_token: str | None = Header(default=None),
    x_user_name: str = Header(default="anonymous"),
) -> UserContext:
    user = _token_user(x_auth_token, x_user_name)
    if user is None:
        raise HTTPException(
            status_code=401,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


def get_current_user(
    x_auth_token: str | None = Header(default=None),
    x_user_name: str = Header(default="anonymous"),
) -> UserContext:
    if AUTH_REQUIRED:
        return get_authenticated_user(x_auth_token, x_user_name)
    if not AUTH_ENABLED:
        # Even in dev mode, try token resolution first so role-specific
        # testing (order_filler, editor, etc.) works with real login tokens.
        token_user = _token_user(x_auth_token, x_user_name)
        if token_user:
            return token_user
        return UserContext(
            role="admin",
            name=str(x_user_name).strip() or "anonymous",
        )

    return _token_user(x_auth_token, x_user_name) or _anonymous_viewer(x_user_name)


def require_min_role(min_role: str) -> Callable:
    min_level = ROLE_LEVEL.get(min_role, ROLE_LEVEL["viewer"])

    def dependency(
        user: UserContext = Depends(get_current_user),
    ) -> UserContext:
        current_level = ROLE_LEVEL.get(user.role, 0)
        if current_level < min_level:
            raise HTTPException(status_code=403, detail="Forbidden")
        return user

    return dependency


def require_roles(*allowed_roles: str) -> Callable:
    """Require the user's role to be in the explicit allowed list (level-agnostic)."""

    def dependency(
        user: UserContext = Depends(get_current_user),
    ) -> UserContext:
        if user.role not in allowed_roles and not ("admin" in allowed_roles and is_admin(user.role)):
            raise HTTPException(status_code=403, detail="Forbidden")
        return user

    return dependency


def validate_country_access(session, username: str, role: str, country: str) -> None:
    """Ordering country scope; only administrators can assign countries."""
    if is_admin(role):
        return
    if not country:
        raise HTTPException(status_code=403, detail="Country not assigned / 尚未分配国家")
    from app.db.models import User
    db_user = session.query(User).filter(User.username == username).first()
    if not db_user:
        raise HTTPException(status_code=403, detail="User not found")
    allowed = [db_user.primary_country_code] + (db_user.secondary_country_codes or [])
    allowed = [c for c in allowed if c]
    if country.upper() not in [a.upper() for a in allowed]:
        raise HTTPException(status_code=403, detail=f"Access denied for country: {country}")


def get_optional_user(
    x_auth_token: str | None = Header(default=None),
    x_user_name: str = Header(default="anonymous"),
) -> UserContext:
    name = str(x_user_name).strip() or "anonymous"

    if AUTH_REQUIRED:
        return get_authenticated_user(x_auth_token, name)
    if not AUTH_ENABLED:
        token_user = _token_user(x_auth_token, name)
        if token_user:
            return token_user
        return UserContext(role="admin", name=name)

    return _token_user(x_auth_token, name) or _anonymous_viewer(name)


def optional_viewer(user: UserContext = Depends(get_optional_user)) -> UserContext:
    """Allow anonymous read access while preserving authenticated user context."""
    return user
