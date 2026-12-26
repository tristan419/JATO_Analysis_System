from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.api.routes import order_genius as order_genius_routes
from app.core.security import UserContext
from app.db.models import (
    BrandColourSurchargeRule,
    BrandColourSwatchRule,
    CountryPaymentTermMaster,
    CountrySkuFobResolved,
    FobResolvedHistory,
)
from app.infra import order_genius_repository as repo
from app.services import order_genius_service
from app.services.ordering_normalization import (
    normalize_brand,
    normalize_brand_text,
    resolve_material_brand,
)


_BOM_ADMIN = UserContext(role="admin", name="admin")


class _ScalarResult:
    def __init__(self, values: list[object]):
        self._values = values

    def all(self) -> list[object]:
        return self._values

    def first(self) -> object | None:
        return self._values[0] if self._values else None


class _ExecuteResult:
    def __init__(self, values: list[object]):
        self._values = values

    def scalars(self) -> _ScalarResult:
        return _ScalarResult(self._values)

    def all(self) -> list[object]:
        return self._values

    def scalar_one_or_none(self) -> object | None:
        if len(self._values) > 1:
            raise ValueError("Expected at most one result")
        return self._values[0] if self._values else None


class _FakeSession:
    def __init__(self, execute_values: list[object] | None = None):
        self.execute_values = execute_values or []
        self.added: list[object] = []

    def execute(self, _stmt: object) -> _ExecuteResult:
        return _ExecuteResult(self.execute_values)

    def add(self, row: object) -> None:
        self.added.append(row)


class _QueuedExecuteSession(_FakeSession):
    def __init__(self, execute_batches: list[list[object]]):
        super().__init__()
        self.execute_batches = list(execute_batches)

    def execute(self, _stmt: object) -> _ExecuteResult:
        if not self.execute_batches:
            return _ExecuteResult([])
        return _ExecuteResult(self.execute_batches.pop(0))


class _CreateMaterialSession(_FakeSession):
    def __init__(self) -> None:
        super().__init__()
        self.flushed = False
        self.committed = False
        self.rolled_back = False

    def flush(self) -> None:
        self.flushed = True

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True


def test_normalize_jaecoo_brand_variants() -> None:
    assert normalize_brand("JEACOO") == "JAECOO"
    assert normalize_brand("jecoo") == "JAECOO"
    assert normalize_brand_text("JEACOO JAECOO7") == "JAECOO JAECOO7"


def test_resolve_material_brand_infers_only_known_brand_from_identity() -> None:
    assert resolve_material_brand("", "JAECOO5 ICE", "T71611C") == "JAECOO"
    assert resolve_material_brand("", "OMODA5 EV", "T7000") == "OMODA"
    assert resolve_material_brand("", "J5 ICE", "T71611C") == ""
    assert resolve_material_brand("JAECOO", "J5 ICE", "T71611C") == "JAECOO"


def test_create_material_sku_canonicalizes_jaecoo_and_creates_manual_baseline(
    monkeypatch,
) -> None:
    session = _CreateMaterialSession()
    baseline_id = uuid4()
    reusable_colour_args: dict[str, object] = {}
    baseline_publishers: list[str] = []

    monkeypatch.setattr(
        order_genius_routes.repo,
        "get_sku_by_material_code_any_status",
        lambda *_: None,
    )
    monkeypatch.setattr(order_genius_routes.repo, "get_latest_baseline", lambda *_: None)

    def create_baseline_version(*, published_by: str, **_kwargs: object) -> SimpleNamespace:
        baseline_publishers.append(published_by)
        return SimpleNamespace(baseline_version_id=baseline_id)

    def resolve_colour_attributes(
        _session: object,
        brand: str,
        colour_code: str,
        *,
        colour_name: str,
        colour_hex: str | None,
        colour_hex_supplied: bool,
    ) -> dict:
        reusable_colour_args.update(
            brand=brand,
            colour_code=colour_code,
            colour_name=colour_name,
            colour_hex=colour_hex,
            colour_hex_supplied=colour_hex_supplied,
        )
        return {"colourName": colour_name, "colourHex": "#FFFFFF"}

    monkeypatch.setattr(
        order_genius_routes.repo,
        "create_baseline_version",
        create_baseline_version,
    )
    monkeypatch.setattr(
        order_genius_routes.repo,
        "resolve_colour_attributes",
        resolve_colour_attributes,
    )
    monkeypatch.setattr(
        order_genius_routes.repo,
        "copy_country_material_finance_template",
        lambda *_args, **_kwargs: 0,
    )

    result = order_genius_routes.create_material_sku(
        {
            "materialCode": "T7000Z5BWMY0026",
            "brand": "JEACOO",
            "modelName": "JEACOO5 HEV",
            "powertrain": "HEV",
            "version": "Exclusive-FWD",
                "colour": "Khaki white",
                "colourCode": "bw",
                "colourTier": "single",
        },
        session=session,
        user=SimpleNamespace(name="admin@example.com"),
    )

    created_sku = session.added[0]
    assert created_sku.brand == "JAECOO"
    assert created_sku.model_name == "JAECOO5 HEV"
    assert created_sku.baseline_version_id == baseline_id
    assert created_sku.colour_hex == "#FFFFFF"
    assert reusable_colour_args == {
        "brand": "JAECOO",
        "colour_code": "BW",
        "colour_name": "Khaki white",
        "colour_hex": None,
        "colour_hex_supplied": False,
    }
    assert baseline_publishers == ["admin@example.com"]
    assert session.flushed is True
    assert session.committed is True
    assert session.rolled_back is False
    assert result["materialCode"] == "T7000Z5BWMY0026"


def test_create_material_sku_rejects_duplicate_material_code(monkeypatch) -> None:
    session = _CreateMaterialSession()
    monkeypatch.setattr(
        order_genius_routes.repo,
        "get_sku_by_material_code_any_status",
        lambda *_: SimpleNamespace(material_code="T7000Z5BWMY0026"),
    )

    with pytest.raises(HTTPException) as exc_info:
        order_genius_routes.create_material_sku(
            {
                "materialCode": "T7000Z5BWMY0026",
                "brand": "JAECOO",
                "modelName": "JAECOO5 HEV",
                "powertrain": "HEV",
                "version": "Exclusive-FWD",
                "colour": "Khaki white",
                "colourCode": "BW",
                "colourTier": "single",
            },
            session=session,
            user=SimpleNamespace(name="admin@example.com"),
        )

    assert exc_info.value.status_code == 409
    assert exc_info.value.detail == "Material code already exists: T7000Z5BWMY0026"
    assert session.added == []
    assert session.committed is False


def test_create_material_sku_initializes_automatic_fobs_from_source(monkeypatch) -> None:
    session = _CreateMaterialSession()
    baseline_id = uuid4()
    calls: dict[str, object] = {}
    monkeypatch.setattr(order_genius_routes.repo, "get_sku_by_material_code_any_status", lambda *_: None)
    monkeypatch.setattr(order_genius_routes.repo, "get_latest_baseline", lambda *_: SimpleNamespace(baseline_version_id=baseline_id))
    monkeypatch.setattr(
        order_genius_routes.repo,
        "resolve_colour_attributes",
        lambda *_args, **_kwargs: {"colourName": "Matte silver", "colourHex": "#AAAAAA"},
    )
    monkeypatch.setattr(order_genius_routes.repo, "copy_country_material_finance_template", lambda *_args, **_kwargs: 0)

    def initialize(_session: object, target: str, source: str, **kwargs: object) -> dict[str, object]:
        calls.update(target=target, source=source, kwargs=kwargs)
        return {"sourceMaterialCode": source, "materialCode": target, "rows": 1, "created": 1, "skippedNoBase": 0, "details": []}

    monkeypatch.setattr(order_genius_routes.repo, "initialize_sku_fobs_from_source", initialize)
    result = order_genius_routes.create_material_sku(
        {
            "materialCode": "T7000UEMY0001",
            "brand": "OMODA",
            "modelName": "OMODA7",
            "powertrain": "PHEV",
            "version": "Premium-FWD",
            "colour": "Matte silver",
            "colourCode": "UE",
            "colourTier": "special",
            "sourceMaterialCode": "T7000BWMY0001",
            "automaticFobs": True,
        },
        session=session,
        user=SimpleNamespace(name="admin@example.com"),
    )

    assert calls["target"] == "T7000UEMY0001"
    assert calls["source"] == "T7000BWMY0001"
    assert result["automaticFobs"]["created"] == 1
    assert session.committed is True


def test_initialize_new_dual_uses_single_base_and_resolved_surcharge(monkeypatch) -> None:
    target = SimpleNamespace(
        material_code="TARGET-ZE",
        colour_tier="dual",
        bom_template="T7000**MY0001",
        brand="OMODA",
        model_name="OMODA7 SHS",
        powertrain="PHEV",
        exterior_color_code="ZE",
    )
    source = SimpleNamespace(material_code="SOURCE-BW")
    source_fob = SimpleNamespace(
        baseline_version_id=uuid4(),
        country_code="SE",
        payment_term_code="TT",
        final_fob_eur=15000,
        remark="copied note",
    )
    session = _FakeSession([source_fob])
    rows = iter([target, source])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: next(rows))
    monkeypatch.setattr(repo, "_resolve_colour_surcharge_reprice_base", lambda *_args: {"status": "resolved", "baseFobEur": 15000.0, "candidates": [15000.0]})
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 200.0, "source": "brand_tier"})

    result = repo.initialize_sku_fobs_from_source(
        session,
        target.material_code,
        source.material_code,
    )

    created = session.added[0]
    assert result["created"] == 1
    assert result["skippedNoBase"] == 0
    assert created.base_fob_eur == 15000.0
    assert created.colour_surcharge_eur == 200.0
    assert created.final_fob_eur == 15200.0
    assert created.fob_source_mode == "uploaded_base_plus_colour"
    assert created.material_code == target.material_code


def test_special_colour_rule_precedes_brand_special_default(monkeypatch) -> None:
    sku = SimpleNamespace(
        brand="OMODA",
        model_name="OMODA7",
        bom_template="T7000",
        exterior_color_code="UE",
    )
    special_rule = SimpleNamespace(surcharge_eur=200)
    brand_rule = SimpleNamespace(surcharge_eur=300)
    monkeypatch.setattr(repo, "get_special_colour_surcharge_for_sku", lambda *_, **__: special_rule)
    monkeypatch.setattr(repo, "get_brand_colour_surcharge", lambda *_, **__: brand_rule)

    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, "special")["amount"] == 200

    monkeypatch.setattr(repo, "get_special_colour_surcharge_for_sku", lambda *_, **__: None)
    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, "special")["amount"] == 300


def test_new_dual_base_write_derives_final_from_shared_rule(monkeypatch) -> None:
    sku = SimpleNamespace(
        material_code="T7000ZEMY0001",
        brand="OMODA",
        model_name="OMODA7 SHS",
        bom_template="T7000**MY0001",
        exterior_color_code="ZE",
        colour_tier="dual",
        exterior_color_type="dual",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=uuid4(),
        country_code="SE",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=15000,
        final_fob_eur=15200,
        fob_source_mode="uploaded_base_plus_colour",
        is_active=True,
    )
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 200.0, "source": "brand_tier"})

    result = repo.update_sku_fob_for_country(
        _FakeSession([row]), sku.material_code, "SE", 15500, "TT"
    )

    assert result is row
    assert row.base_fob_eur == 15500
    assert row.colour_surcharge_eur == 200
    assert row.final_fob_eur == 15700


def test_missing_tier_and_missing_rule_never_become_zero(monkeypatch) -> None:
    sku = SimpleNamespace(
        brand="OMODA",
        model_name="OMODA7 SHS",
        bom_template="T7000**MY0001",
        exterior_color_code="ZE",
        colour_tier=None,
        exterior_color_type=None,
    )
    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, None)["status"] == "missing_tier"
    monkeypatch.setattr(repo, "get_special_colour_surcharge_for_sku", lambda *_, **__: None)
    monkeypatch.setattr(repo, "get_brand_colour_surcharge", lambda *_, **__: None)
    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, "dual")["status"] == "missing_rule"


def test_legacy_colour_name_does_not_infer_special_tier() -> None:
    sku = SimpleNamespace(
        colour_tier=None,
        exterior_color_type="matte",
    )

    assert repo.resolve_effective_colour_tier(sku) is None


def test_colour_override_is_bound_to_the_requested_tier(monkeypatch) -> None:
    sku = SimpleNamespace(
        brand="OMODA",
        model_name="OMODA9 SHS",
        bom_template="T6480J1**LX0017",
        exterior_color_code="UE",
    )
    special_rule = SimpleNamespace(surcharge_eur=300)
    dual_rule = SimpleNamespace(surcharge_eur=250)
    defaults = {
        "dual": SimpleNamespace(surcharge_eur=200),
        "special": SimpleNamespace(surcharge_eur=200),
    }
    monkeypatch.setattr(
        repo,
        "get_special_colour_surcharge_for_sku",
        lambda _session, _sku, tier="special", **_kwargs: (
            dual_rule if tier == "dual" else special_rule
        ),
    )
    monkeypatch.setattr(
        repo,
        "get_brand_colour_surcharge",
        lambda _session, _brand, tier, **_kwargs: defaults[tier],
    )

    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, "special")["amount"] == 300
    assert repo.resolve_colour_surcharge_for_sku(_FakeSession(), sku, "dual")["amount"] == 250


def test_upsert_special_colour_surcharge_normalizes_tier() -> None:
    rule = repo.upsert_special_colour_surcharge(
        _FakeSession(),
        "omoda",
        "UE",
        300,
        model_name="OMODA9 SHS",
        colour_tier="DUAL",
    )

    assert rule.brand == "OMODA"
    assert rule.colour_tier == "dual"
    assert rule.surcharge_eur == 300


def test_uploaded_base_plus_colour_uses_unified_special_rule(monkeypatch) -> None:
    sku = SimpleNamespace(
        material_code="T7000UEMY0001",
        brand="OMODA",
        model_name="OMODA7",
        exterior_color_type="special",
        colour_tier="special",
        raw_payload_json={"country_fobs": {"SE": 15000}},
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "get_country_payment_term",
        lambda *_args, **_kwargs: SimpleNamespace(payment_term_code="TT", country_name="SE"),
    )
    monkeypatch.setattr(order_genius_service.repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 200.0, "source": "brand_tier"})
    monkeypatch.setattr(order_genius_service.repo, "upsert_fob_resolved", lambda _session, fob: fob)

    resolved = order_genius_service._resolve_fob_for_sku(
        _FakeSession(),
        "SE",
        sku,
        uuid4(),
        "uploaded_base_plus_colour",
    )

    assert resolved.base_fob_eur == 15000
    assert resolved.colour_surcharge_eur == 200
    assert resolved.final_fob_eur == 15200

    final = order_genius_service._resolve_fob_for_sku(
        _FakeSession(),
        "SE",
        sku,
        uuid4(),
        "uploaded_final_fob",
    )
    assert final.base_fob_eur is None
    assert final.colour_surcharge_eur is None
    assert final.final_fob_eur == 15000


def test_template_base_save_derives_colours_and_keeps_base_after_single_moves(monkeypatch) -> None:
    baseline_id = uuid4()
    single = SimpleNamespace(
        material_code="T7000BWMY0001",
        bom_template="T7000**MY0001",
        colour_tier="single",
        exterior_color_type="single",
        is_active=True,
    )
    dual = SimpleNamespace(
        material_code="T7000ZEMY0001",
        bom_template="T7000**MY0001",
        colour_tier="dual",
        exterior_color_type="dual",
        is_active=True,
    )
    single_fob = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(), baseline_version_id=baseline_id,
        country_code="SE", material_code=single.material_code, payment_term_code="TT",
        final_fob_eur=15000, is_active=True,
    )
    dual_fob = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(), baseline_version_id=baseline_id,
        country_code="SE", material_code=dual.material_code, payment_term_code="TT",
        final_fob_eur=15200, is_active=True,
    )
    session = _QueuedExecuteSession([[single, dual], [single_fob, dual_fob]])
    monkeypatch.setattr(repo, "get_country_payment_term", lambda *_: SimpleNamespace(payment_term_code="TT"))
    monkeypatch.setattr(repo, "get_latest_baseline", lambda *_: SimpleNamespace(baseline_version_id=baseline_id))
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda _session, sku, tier: {"status": "matched_amount", "amount": 200.0 if tier == "dual" else 0.0, "source": "brand_tier"})

    result = repo.update_bom_template_base_fob(
        session,
        "T7000**MY0001",
        [single.material_code, dual.material_code],
        "SE",
        15500,
        changed_by="admin",
    )

    assert result["updated"] == 2
    assert single_fob.base_fob_eur == 15500
    assert single_fob.final_fob_eur == 15500
    assert dual_fob.base_fob_eur == 15500
    assert dual_fob.colour_surcharge_eur == 200
    assert dual_fob.final_fob_eur == 15700
    assert single_fob.fob_source_mode == "template_base"

    session = _QueuedExecuteSession([[dual], [dual_fob]])
    result = repo.update_bom_template_base_fob(
        session,
        "T7000**MY0001",
        [dual.material_code],
        "SE",
        16000,
        changed_by="admin",
    )
    assert result["updated"] == 1
    assert dual_fob.base_fob_eur == 16000
    assert dual_fob.final_fob_eur == 16200


@pytest.mark.parametrize("scenario", ["known", "unknown", "conflict"])
def test_create_material_sku_resolves_known_unknown_and_conflict_rules(
    monkeypatch,
    scenario: str,
) -> None:
    def rule_row(code: str, name: str, colour_hex: str) -> SimpleNamespace:
        return SimpleNamespace(
            material_code=f"RULE-{name}",
            brand="OMODA",
            exterior_color_code=code,
            exterior_color_name=name,
            colour_hex=colour_hex,
        )

    rows = {
        "known": [rule_row("W3", "water blue", "#B6D3FB")],
        "unknown": [],
        "conflict": [
            rule_row("ZF", "Red black", "#19191A|#8B0000"),
            rule_row("ZF", "Ruby black", "#1A1A1A|#8B0000"),
        ],
    }[scenario]
    code, supplied_name = {
        "known": ("W3", "W3"),
        "unknown": ("XY", "Ocean blue"),
        "conflict": ("ZF", "ZF"),
    }[scenario]
    body = {
        "materialCode": f"NEW-{scenario}",
        "brand": "OMODA",
        "modelName": "OMODA5",
        "powertrain": "BEV",
        "version": "Premium",
        "colour": supplied_name,
        "colourCode": code,
        "colourTier": "single",
    }
    if scenario == "unknown":
        body["colourHex"] = "#123456"
    session = _CreateMaterialSession()
    session.execute_values = rows
    monkeypatch.setattr(order_genius_routes.repo, "get_sku_by_material_code_any_status", lambda *_: None)
    monkeypatch.setattr(
        order_genius_routes.repo,
        "get_latest_baseline",
        lambda *_: SimpleNamespace(baseline_version_id=uuid4()),
    )
    monkeypatch.setattr(order_genius_routes.repo, "copy_country_material_finance_template", lambda *_a, **_k: 0)

    result = order_genius_routes.create_material_sku(
        body,
        session=session,
        user=SimpleNamespace(name="admin"),
    )
    created = session.added[0]

    expected = {
        "known": ("water blue", "#B6D3FB"),
        "unknown": ("Ocean blue", "#123456"),
        "conflict": ("ZF", None),
    }[scenario]
    assert (created.exterior_color_name, created.colour_hex) == expected
    assert (result["colourName"], result["colourHex"]) == expected


def test_effective_colour_tier_requires_explicit_saved_value() -> None:
    sku = SimpleNamespace(
        colour_tier=None,
        exterior_color_type="dual",
        exterior_color_name="Black & White",
        colour_hex="#111111|#FFFFFF",
    )

    assert order_genius_service._effective_colour_tier(sku) is None

    sku.colour_tier = "single"
    sku.exterior_color_name = "Matte black"
    assert order_genius_service._effective_colour_tier(sku) == "single"




def _legacy_jaecoo_sku() -> SimpleNamespace:
    return SimpleNamespace(
        material_sku_id=uuid4(),
        material_code="T7000Z5**MY0026",
        bom_template="T7000Z5**MY0026",
        brand="JEACOO",
        model_name="JEACOO5 HEV",
        version="Exclusive-FWD",
        powertrain=None,
        exterior_color_name="Khaki white",
        exterior_color_code="BW",
        exterior_color_type="single",
        colour_tier="single",
        colour_hex=None,
        interior_color_name="Black-Black",
        interior_colour_code="R19",
        interior_package=None,
        edition_tag=None,
        remark=None,
        effective_from_month=None,
        effective_to_month=None,
    )


def test_build_matrix_normalizes_legacy_jaecoo_and_saved_powertrain(monkeypatch) -> None:
    sku = _legacy_jaecoo_sku()
    sku.powertrain = "HEV"
    sku.colour_hex = "#F0ECE0"
    historical = _legacy_jaecoo_sku()
    historical.powertrain = "HEV"
    historical.material_code = "T7000Z5ZEMY0025"
    historical.exterior_color_code = "ZE"
    historical.colour_tier = "dual"
    historical.colour_hex = "#1A1A1A|#F0ECE0"
    fob = SimpleNamespace(final_fob_eur=15300)

    monkeypatch.setattr(
        order_genius_service.repo,
        "get_country_payment_term",
        lambda _session, _country_code, _order_month_hint=None: SimpleNamespace(
            payment_term_code="LC90",
            country_name="Slovakia",
        ),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_skus_including_historical",
        lambda *_args, **_kwargs: [sku],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_fobs_for_country_material_codes",
        lambda _session, _country_code, material_codes, _payment_term_code=None, **_kwargs: (
            {code: fob for code in material_codes}, []
        ),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_quantities_for_country_year",
        lambda *_args, **_kwargs: [SimpleNamespace(
            material_code=historical.material_code,
            order_month=1,
            quantity=2,
            row_version=1,
        )],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_historical_skus_with_quantity",
        lambda *_args, **_kwargs: [historical.material_code],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "get_skus_by_material_codes_any_status",
        lambda *_args, **_kwargs: {historical.material_code: historical},
    )

    result = order_genius_service.build_matrix(
        _FakeSession(),
        "SK",
        2026,
        brand="JAECOO",
        model_name="JAECOO5 HEV",
        powertrain="HEV",
    )

    assert result["totalRows"] == 2
    rows = {row["materialCode"]: row for row in result["rows"]}
    row = rows[sku.material_code]
    assert row["brand"] == "JAECOO"
    assert row["modelName"] == "JAECOO5 HEV"
    assert row["powertrain"] == "HEV"
    assert row["fobEur"] == 15300
    assert row["colourCode"] == "BW"
    assert row["colourTier"] == "single"
    assert row["colourHex"] == "#F0ECE0"
    historical_row = rows[historical.material_code]
    assert historical_row["lifecycleStatus"] == "historical"
    assert historical_row["colourCode"] == "ZE"
    assert historical_row["colourTier"] == "dual"
    assert historical_row["colourHex"] == "#1A1A1A|#F0ECE0"


def test_build_matrix_backfills_interior_and_preserves_paint_tier(monkeypatch) -> None:
    blank = _legacy_jaecoo_sku()
    blank.material_code = "T7000Z5CPMY0026"
    blank.exterior_color_name = "Matte black (Black Edition)"
    blank.exterior_color_code = "CP"
    blank.exterior_color_type = "single"
    blank.colour_tier = "single"
    blank.colour_hex = "#19191A|#8B0000"
    blank.interior_color_name = None

    donor = _legacy_jaecoo_sku()
    donor.material_code = "T7000Z5BWMY0026"
    donor.exterior_color_code = "BW"
    donor.interior_color_name = "Black-Black"

    monkeypatch.setattr(
        order_genius_service.repo,
        "get_country_payment_term",
        lambda _session, _country_code, _order_month_hint=None: SimpleNamespace(
            payment_term_code="LC90",
            country_name="Slovakia",
        ),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_skus_including_historical",
        lambda *_args, **_kwargs: [blank, donor],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_fobs_for_country_material_codes",
        lambda _session, _country_code, material_codes, _payment_term_code=None, **_kwargs: (
            {code: SimpleNamespace(final_fob_eur=15300) for code in material_codes}, []
        ),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_quantities_for_country_year",
        lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_historical_skus_with_quantity",
        lambda *_args, **_kwargs: [],
    )

    result = order_genius_service.build_matrix(_FakeSession(), "SK", 2026)
    by_code = {row["materialCode"]: row for row in result["rows"]}

    assert by_code["T7000Z5CPMY0026"]["interiorColorName"] == "Black-Black"
    assert by_code["T7000Z5CPMY0026"]["colourTier"] == "single"
    assert by_code["T7000Z5CPMY0026"]["colourHex"] == "#19191A|#8B0000"


def test_build_matrix_excludes_cleared_zero_fob(monkeypatch) -> None:
    sku = _legacy_jaecoo_sku()

    monkeypatch.setattr(
        order_genius_service.repo,
        "get_country_payment_term",
        lambda _session, _country_code, _order_month_hint=None: SimpleNamespace(
            payment_term_code="LC90",
            country_name="Slovakia",
        ),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_skus_including_historical",
        lambda *_args, **_kwargs: [sku],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_fobs_for_country_material_codes",
        lambda *_args, **_kwargs: ({}, []),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_quantities_for_country_year",
        lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_historical_skus_with_quantity",
        lambda *_args, **_kwargs: [],
    )

    result = order_genius_service.build_matrix(_FakeSession(), "SK", 2026)

    assert result["rows"] == []
    assert result["totalRows"] == 0


@pytest.mark.parametrize("stored_hex", [None, "#445566"])
def test_list_bom_with_fob_backfills_interior_and_effective_colour_tier(monkeypatch, stored_hex) -> None:
    blank = _legacy_jaecoo_sku()
    blank.material_code = "T7000Z5CPMY0026"
    blank.exterior_color_name = "Matte black (Black Edition)"
    blank.exterior_color_code = "CP"
    blank.exterior_color_type = "single"
    blank.colour_tier = "single"
    blank.interior_color_name = None
    blank.interior_colour_code = None
    blank.interior_package = None
    blank.baseline_version_id = None
    blank.lifecycle_status = "active"
    blank.is_active = True
    blank.effective_from_month = None
    blank.effective_to_month = None
    blank.row_version = 1
    blank.source_sheet_name = None
    blank.source_row_number = None
    blank.raw_payload_json = None
    blank.colour_hex = stored_hex
    blank.colour_code_confirmed = True

    donor = _legacy_jaecoo_sku()
    donor.material_code = "T7000Z5BWMY0026"
    donor.interior_color_name = "Black-Black"
    donor.interior_colour_code = "R19"
    donor.interior_package = "Black-Black"
    donor.baseline_version_id = None
    donor.lifecycle_status = "active"
    donor.is_active = True
    donor.effective_from_month = None
    donor.effective_to_month = None
    donor.row_version = 1
    donor.source_sheet_name = None
    donor.source_row_number = None
    donor.raw_payload_json = None
    donor.colour_hex = None
    donor.colour_code_confirmed = True

    monkeypatch.setattr(repo, "list_active_fob_country_codes", lambda _session: ["NL"])
    monkeypatch.setattr(repo, "list_persistent_colour_standard_map", lambda _session: {
        ("JAECOO", "CP"): BrandColourSwatchRule(brand="JAECOO", colour_code="CP", colour_name="Matte black", colour_hex="#112233"),
    })
    monkeypatch.setattr(
        repo,
        "list_all_material_skus_for_admin",
        lambda *_args, **_kwargs: [blank, donor],
    )

    rows, _countries = repo.list_bom_with_fob(_FakeSession())
    by_code = {row["materialCode"]: row for row in rows}

    assert by_code["T7000Z5CPMY0026"]["interiorColorName"] == "Black-Black"
    assert by_code["T7000Z5CPMY0026"]["interiorColourCode"] == "R19"
    assert by_code["T7000Z5CPMY0026"]["colourTier"] == "single"
    assert by_code["T7000Z5CPMY0026"]["colourHex"] == "#112233"
    assert by_code["T7000Z5CPMY0026"]["storedColourHex"] == stored_hex


def test_build_options_normalizes_legacy_jaecoo_filter_values(monkeypatch) -> None:
    sku = _legacy_jaecoo_sku()
    sku.powertrain = "HEV"

    monkeypatch.setattr(
        order_genius_service.repo,
        "get_country_payment_term",
        lambda *_args, **_kwargs: SimpleNamespace(payment_term_code="LC90"),
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_active_fob_material_codes",
        lambda *_args, **_kwargs: [sku.material_code],
    )
    monkeypatch.setattr(
        order_genius_service.repo,
        "list_active_skus",
        lambda *_args, **_kwargs: [sku],
    )

    result = order_genius_service.build_options(
        _FakeSession(),
        "SK",
        brand="JAECOO",
        model_name="JAECOO5 HEV",
    )

    assert result["brands"] == ["JAECOO"]
    assert result["models"] == ["JAECOO5 HEV"]
    assert result["powertrains"] == ["HEV"]
    assert result["versions"] == ["Exclusive-FWD"]
    assert result["materialCodes"] == ["T7000Z5**MY0026"]
    sku.powertrain = None
    assert order_genius_service.build_options(_FakeSession(), "SK")["powertrains"] == []


@pytest.mark.parametrize("model_name", ["OMODA5 HEV", "OMODA5 BEV", "JAECOO8 SHS"])
@pytest.mark.parametrize("saved,expected", [
    ("ICE", "ICE"), ("BEV", "BEV"), ("HEV", "HEV"), ("PHEV", "PHEV"),
    ("MHEV", "MHEV"), ("REEV", "REEV"), ("FCV", "FCV"), ("EV", "BEV"),
    ("SHS", "PHEV"), ("Other", "OTHER"), (None, ""), ("", ""),
])
def test_powertrain_uses_only_saved_field(model_name, saved, expected) -> None:
    sku = SimpleNamespace(model_name=model_name, powertrain=saved)
    assert repo._extract_canonical_powertrain(sku) == expected
    assert order_genius_service._extract_canonical_pt(sku) == expected
    assert sku.powertrain == saved


def test_create_material_requires_explicit_powertrain() -> None:
    session = _CreateMaterialSession()
    with pytest.raises(HTTPException) as error:
        order_genius_routes.create_material_sku(
            {"modelName": "OMODA5 HEV", "colourTier": "single"},
            session=session,
            user=SimpleNamespace(name="test"),
        )
    assert error.value.status_code == 400
    assert "powertrain" in error.value.detail
    assert session.added == []


def test_list_bom_with_fob_empty_keeps_tuple_shape(monkeypatch) -> None:
    monkeypatch.setattr(repo, "list_all_material_skus_for_admin", lambda *_, **__: [])
    monkeypatch.setattr(
        repo,
        "list_active_fob_country_codes",
        lambda _session: ["LV"],
    )

    assert repo.list_bom_with_fob(_FakeSession()) == ([], ["LV"])


def test_list_ordering_country_options_includes_fob_only_country(monkeypatch) -> None:
    monkeypatch.setattr(
        repo,
        "list_country_payment_terms",
        lambda _session: [
            SimpleNamespace(
                country_code="LV",
                country_name="Latvia",
                payment_term_code="LC90",
                payment_method="LC",
                lc_days=90,
            )
        ],
    )

    result = repo.list_ordering_country_options(_FakeSession(["SK", "LV"]))
    by_code = {item["countryCode"]: item for item in result}

    assert "DE" in by_code
    assert "PT" in by_code
    assert by_code["LV"] == {
        "countryCode": "LV",
        "countryName": "Latvia",
        "paymentTermCode": "LC90",
        "paymentMethod": "LC",
        "lcDays": 90,
    }
    assert by_code["SK"] == {
        "countryCode": "SK",
        "countryName": "Slovakia",
        "paymentTermCode": None,
        "paymentMethod": None,
        "lcDays": None,
    }


def test_list_ordering_country_options_skips_unsupported_country_codes(monkeypatch) -> None:
    monkeypatch.setattr(
        repo,
        "list_country_payment_terms",
        lambda _session: [
            SimpleNamespace(
                country_code="PU",
                country_name="Portugal",
                payment_term_code="TT",
                payment_method="TT",
                lc_days=0,
            )
        ],
    )

    result = repo.list_ordering_country_options(_FakeSession(["PU", "SK"]))
    by_code = {item["countryCode"]: item for item in result}

    assert "PU" not in by_code
    assert by_code["PT"]["countryName"] == "Portugal"
    assert by_code["SK"]["countryName"] == "Slovakia"


def test_upsert_colour_surcharge_creates_normalized_special_rule() -> None:
    fake_session = _FakeSession()

    rule = repo.upsert_colour_surcharge(fake_session, "JEACOO", "Special", 350)

    assert fake_session.added == [rule]
    assert rule.brand == "JAECOO"
    assert rule.colour_type == "special"
    assert rule.surcharge_eur == 350
    assert rule.is_active is True


def test_upsert_colour_surcharge_updates_existing_rule() -> None:
    existing = BrandColourSurchargeRule(
        colour_surcharge_rule_id=uuid4(),
        brand="JAECOO",
        colour_type="dual",
        surcharge_eur=300,
        is_active=True,
    )
    fake_session = _FakeSession([existing])

    rule = repo.upsert_colour_surcharge(fake_session, "JAECOO", "dual", 320)

    assert rule is existing
    assert fake_session.added == []
    assert existing.surcharge_eur == 320


def test_upsert_colour_surcharge_rejects_unknown_type() -> None:
    with pytest.raises(ValueError, match="colourType must be dual or special"):
        repo.upsert_colour_surcharge(_FakeSession(), "OMODA", "single", 0)


def test_colour_rules_group_by_normalized_brand_code_and_fill_placeholder() -> None:
    skus = [
        SimpleNamespace(
            material_code="A",
            brand="JEACOO",
            exterior_color_code="w3",
            exterior_color_name="water blue",
            colour_hex="#b6d3fb",
        ),
        SimpleNamespace(
            material_code="B",
            brand="JAECOO",
            exterior_color_code="W3",
            exterior_color_name="W3",
            colour_hex=None,
        ),
    ]

    rule = repo.build_colour_hex_rules_from_skus(skus)[0]
    assert rule["brand"] == "JAECOO"
    assert rule["colourCode"] == "W3"
    assert rule["status"] == "fillable"
    assert rule["standardColourName"] == "water blue"
    assert rule["standardColourHex"] == "#B6D3FB"
    assert rule["placeholderNameSkuCount"] == 1
    assert rule["previewChanges"] == [
        {
            "materialCode": "B",
            "brand": "JAECOO",
            "colourCode": "W3",
            "oldColourName": "W3",
            "newColourName": "water blue",
            "oldColourHex": None,
            "newColourHex": "#B6D3FB",
        }
    ]


def test_colour_rules_include_known_brand_when_legacy_brand_is_empty() -> None:
    rule = repo.build_colour_hex_rules_from_skus([
        SimpleNamespace(
            material_code="J5-ICE-W3",
            brand="",
            model_name="JAECOO5 ICE",
            bom_template="T71611C",
            exterior_color_code="W3",
            exterior_color_name="Water blue",
            colour_hex="#B6D3FB",
        )
    ])[0]

    assert rule["brand"] == "JAECOO"
    assert rule["colourCode"] == "W3"
    assert rule["status"] == "complete"


def test_colour_rules_report_name_and_swatch_conflicts_independently() -> None:
    skus = [
        SimpleNamespace(
            material_code="A",
            brand="OMODA",
            exterior_color_code="ZF",
            exterior_color_name="Red black",
            colour_hex="#19191A|#8B0000",
        ),
        SimpleNamespace(
            material_code="B",
            brand="OMODA",
            exterior_color_code="ZF",
            exterior_color_name="Ruby black",
            colour_hex="#1A1A1A|#8B0000",
        ),
    ]

    rule = repo.build_colour_hex_rules_from_skus(skus)[0]
    summary = repo.summarize_colour_hex_rules([rule])

    assert rule["status"] == "name_conflict"
    assert rule["hasNameConflict"] is True
    assert rule["hasSwatchConflict"] is True
    assert summary["nameConflict"] == 1
    assert summary["swatchConflict"] == 1
    assert rule["previewChanges"] == []


def test_colour_rules_report_unknown_placeholder_as_missing() -> None:
    rule = repo.build_colour_hex_rules_from_skus([
        SimpleNamespace(
            material_code="A",
            brand="OMODA",
            exterior_color_code="XY",
            exterior_color_name="XY",
            colour_hex=None,
        )
    ])[0]

    assert rule["status"] == "missing"
    assert rule["standardColourName"] is None
    assert rule["standardColourHex"] is None
    assert rule["placeholderNameSkuCount"] == 1
    assert rule["missingSwatchSkuCount"] == 1


@pytest.mark.parametrize(
    "colour_name",
    [
        "Khaki white",
        "Carbon crystal black&Alpine green",
        "Matte gray (UE)",
        "Starlight Aurora",
    ],
)
def test_colour_name_without_a_saved_rule_never_generates_hex(colour_name: str) -> None:
    result = repo.resolve_colour_attributes(_FakeSession(), "OMODA", "ZZ", colour_name=colour_name)
    assert result["colourName"] == colour_name
    assert result["colourHex"] is None
    assert result["source"] == "none"


def test_cross_code_suggestion_checks_entire_group_for_conflicts(monkeypatch) -> None:
    rows = [SimpleNamespace(material_code=code, brand="OMODA", exterior_color_code="BW",
        exterior_color_name=name, colour_hex=hex_value) for code, name, hex_value in [
        ("A", "Khaki white", "#112233"), ("B", "Other white", "#445566"),
    ]]
    monkeypatch.setattr(repo, "_list_colour_rule_candidate_skus", lambda *_: [])
    result = repo.lookup_colour_rule(_FakeSession(rows), "OMODA", "BX", colour_name="Khaki white")
    assert result["source"] == "none"
    assert result["colourHex"] is None
    assert result["nameCandidates"] == []


def test_summarize_invalid_colour_rule_identities_exposes_sample_without_mutation() -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="J5-ICE-W3",
            brand="",
            model_name="JAECOO5 ICE",
            bom_template="T71611C",
            exterior_color_code="W3",
            is_active=True,
        ),
        SimpleNamespace(
            material_code="UNKNOWN-1",
            brand="",
            model_name="J5 ICE",
            bom_template="T71611C",
            exterior_color_code="W3",
            is_active=True,
        ),
    ])

    assert repo.summarize_invalid_colour_rule_identities(session) == {
        "invalidIdentitySkuCount": 1,
        "invalidIdentitySampleMaterialCodes": ["UNKNOWN-1"],
    }


def test_resolve_colour_attributes_reuses_only_unambiguous_rule() -> None:
    standard = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="JAECOO",
            exterior_color_code="BW",
            exterior_color_name="Khaki White",
            colour_hex="#F0ECE0",
        ),
    ])

    result = repo.resolve_colour_attributes(
        standard, "JEACOO", "bw", colour_name="BW",
    )

    assert result["colourName"] == "Khaki White"
    assert result["colourHex"] == "#F0ECE0"
    assert result["source"] == "brand_code_rule"


def test_lookup_colour_rule_uses_unique_name_alias_after_code_miss(monkeypatch) -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="JAECOO",
            model_name="JAECOO5 ICE",
            bom_template="T71611C",
            is_active=True,
            exterior_color_code="BW",
            exterior_color_name="Khaki White (BW)",
            colour_hex="#F0ECE0",
        ),
    ])
    monkeypatch.setattr(repo, "_list_colour_rule_candidate_skus", lambda *_args: [])

    result = repo.lookup_colour_rule(
        session,
        "JEACOO",
        "ZZ",
        colour_name="khaki white",
    )

    assert result["source"] == "name_candidates"
    assert result["colourCode"] == "ZZ"
    assert result["colourName"] is None
    assert result["colourHex"] is None
    assert len(result["nameCandidates"]) == 1
    assert result["nameCandidates"][0]["colourHex"] == "#F0ECE0"


def test_lookup_colour_rule_suggests_saved_swatches_without_adoption(monkeypatch) -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="OMODA",
            model_name="OMODA5 EV",
            bom_template="T7000",
            is_active=True,
            exterior_color_code="BW",
            exterior_color_name="Khaki White",
            colour_hex="#F0ECE0",
        ),
        SimpleNamespace(
            material_code="B",
            brand="OMODA",
            model_name="OMODA9 SHS",
            bom_template="T7001",
            is_active=True,
            exterior_color_code="KW",
            exterior_color_name="Khaki White",
            colour_hex="#F5F0E8",
        ),
    ])
    monkeypatch.setattr(repo, "_list_colour_rule_candidate_skus", lambda *_args: [])

    result = repo.lookup_colour_rule(
        session,
        "OMODA",
        "ZZ",
        colour_name="Khaki White",
    )

    assert result["source"] == "name_candidates"
    assert result["colourHex"] is None
    assert [item["colourCode"] for item in result["nameCandidates"]] == ["BW", "KW"]


def test_lookup_colour_rule_leaves_unknown_code_missing(monkeypatch) -> None:
    session = _FakeSession([])
    monkeypatch.setattr(repo, "_list_colour_rule_candidate_skus", lambda *_args: [])

    result = repo.lookup_colour_rule(
        session,
        "JAECOO",
        "NEW",
        colour_name="Carbon crystal black&Alpine green",
    )

    assert result["source"] == "none"
    assert result["colourName"] is None
    assert result["colourHex"] is None


def test_resolve_colour_attributes_requires_explicit_cross_code_adoption(monkeypatch) -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="JAECOO",
            model_name="JAECOO5 ICE",
            bom_template="T71611C",
            is_active=True,
            exterior_color_code="BW",
            exterior_color_name="Khaki White",
            colour_hex="#F0ECE0",
        ),
    ])
    monkeypatch.setattr(repo, "_list_colour_rule_candidate_skus", lambda *_args: [])

    result = repo.resolve_colour_attributes(
        session,
        "JAECOO",
        "ZZ",
        colour_name="khaki white",
    )

    assert result["colourName"] == "khaki white"
    assert result["colourHex"] is None
    assert result["source"] == "name_candidates"
    adopted = repo.resolve_colour_attributes(session, "JAECOO", "ZZ", colour_name="khaki white", colour_hex="#F0ECE0", colour_hex_supplied=True)
    assert adopted["colourCode"] == "ZZ"
    assert adopted["colourHex"] == "#F0ECE0"


def test_resolve_colour_attributes_preserves_explicit_hex_clear() -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="OMODA",
            exterior_color_code="W3",
            exterior_color_name="water blue",
            colour_hex="#B6D3FB",
        ),
    ])

    result = repo.resolve_colour_attributes(
        session,
        "OMODA",
        "W3",
        colour_name="water blue",
        colour_hex=None,
        colour_hex_supplied=True,
    )

    assert result["colourHex"] is None


def test_set_standard_colour_hex_for_rule_resolves_whole_brand_code() -> None:
    matching = SimpleNamespace(
        material_code="A",
        brand="JAECOO",
        exterior_color_code="BW",
        exterior_color_name="Khaki White",
        colour_hex="#F0ECE0",
        colour_tier="single",
        is_published=True,
        final_fob_eur=14000,
        updated_at_utc=None,
    )
    same_code_other_name = SimpleNamespace(
        material_code="B",
        brand="JAECOO",
        exterior_color_code="BW",
        exterior_color_name="Carbon Black",
        colour_hex="#000000",
        colour_tier="dual",
        is_published=False,
        final_fob_eur=14300,
        updated_at_utc=None,
    )
    fake_session = _FakeSession([matching, same_code_other_name])

    result = repo.set_standard_colour_hex_for_rule(
        fake_session, "JAECOO", "BW", "khaki white", "#ffffff",
    )

    assert result["updated"] == 2
    assert result["materialCodes"] == ["A", "B"]
    assert matching.colour_hex == "#FFFFFF"
    assert matching.updated_at_utc is not None
    assert same_code_other_name.exterior_color_name == "khaki white"
    assert same_code_other_name.colour_hex == "#FFFFFF"
    assert (matching.colour_tier, matching.is_published, matching.final_fob_eur) == (
        "single", True, 14000,
    )
    assert (
        same_code_other_name.colour_tier,
        same_code_other_name.is_published,
        same_code_other_name.final_fob_eur,
    ) == ("dual", False, 14300)
    assert len(fake_session.added) == 1
    standard = fake_session.added[0]
    assert isinstance(standard, BrandColourSwatchRule)
    assert (standard.brand, standard.colour_code, standard.colour_hex) == (
        "JAECOO",
        "BW",
        "#FFFFFF",
    )


def test_persistent_colour_standard_is_authoritative_without_active_skus() -> None:
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(),
        brand="OMODA",
        colour_code="TE",
        colour_name="Matte gray",
        colour_hex="#8A8A8A",
        is_active=True,
    )
    session = _FakeSession([standard])

    result = repo.lookup_colour_rule(session, "OMODA", "TE")

    assert result == {
        "brand": "OMODA",
        "colourCode": "TE",
        "status": "complete",
        "colourName": "Matte gray",
        "colourHex": "#8A8A8A",
        "source": "persistent_rule",
        "hasNameConflict": False,
        "hasSwatchConflict": False,
        "nameCandidates": [],
    }


@pytest.mark.parametrize("hex_values,conflict,expected_hex", [
    ([None, "#112233"], False, "#112233"),
    ([None, None], False, None),
    (["#112233", "#223344"], True, None),
])
def test_name_only_persistent_lookup_reuses_only_unique_same_code_hex(hex_values, conflict, expected_hex) -> None:
    standard = BrandColourSwatchRule(brand="OMODA", colour_code="BW", colour_name="Reviewed white", colour_hex=None, is_active=True)
    skus = [SimpleNamespace(material_code=str(index), brand="OMODA", exterior_color_code="BW",
                            exterior_color_name="Reviewed white", colour_hex=hex_value)
            for index, hex_value in enumerate(hex_values)]
    lookup = repo.lookup_colour_rule(_QueuedExecuteSession([[standard], skus]), "OMODA", "BW")
    assert lookup["colourHex"] == expected_hex
    assert lookup["hasSwatchConflict"] is conflict
    assert lookup["source"] == ("brand_code_rule" if conflict else "persistent_rule")
    assert standard.colour_hex is None  # Query never writes the derived swatch.
    rules = repo.build_colour_hex_rules_from_skus(skus, {("OMODA", "BW"): standard})
    assert lookup["colourHex"] == rules[0]["standardColourHex"]


def test_name_only_standard_preserves_each_swatch_and_repeat_save_changes_nothing() -> None:
    skus = [SimpleNamespace(
        material_code=code, brand="JAECOO", exterior_color_code="ZE",
        exterior_color_name="Old name", colour_hex=hex_value,
        row_version=4, updated_at_utc=None,
    ) for code, hex_value in [("A", None), ("B", "#112233|#F0ECE0")]]
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(), brand="JAECOO", colour_code="ZE",
        colour_name="Old name", colour_hex=None, is_active=True,
    )
    session = _QueuedExecuteSession([skus, [standard], skus, [standard]])
    result = repo.set_standard_colour_hex_for_rule(
        session, "JAECOO", "ZE", "Confirmed name",
    )
    assert result["updated"] == 2
    assert standard.colour_hex is None
    assert [sku.colour_hex for sku in skus] == [None, "#112233|#F0ECE0"]
    assert [sku.row_version for sku in skus] == [5, 5]
    assert repo.resolve_colour_display_values(skus[1], {("JAECOO", "ZE"): standard}) == (
        "Confirmed name", "#112233|#F0ECE0",
    )
    result = repo.set_standard_colour_hex_for_rule(session, "JAECOO", "ZE", "Confirmed name")
    assert result["updated"] == 0
    assert [sku.row_version for sku in skus] == [5, 5]


def test_name_only_standard_keeps_existing_persistent_hex() -> None:
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(), brand="OMODA", colour_code="SY",
        colour_name="Old name", colour_hex="#8BA99A", is_active=True,
    )
    result = repo._upsert_persistent_colour_standard(
        _FakeSession([standard]), "OMODA", "SY", "New name", None,
    )
    assert result.colour_name == "New name"
    assert result.colour_hex == "#8BA99A"


@pytest.mark.parametrize("colour_hex", ["", "#12345", "#112233|", "#112233|#GGHHII"])
def test_shared_standard_rejects_invalid_explicit_hex_before_writing(colour_hex: str) -> None:
    session = _FakeSession([])
    with pytest.raises(ValueError):
        repo.set_standard_colour_hex_for_rule(session, "OMODA", "SY", "Misty Green", colour_hex)
    assert session.added == []


def test_name_only_rule_does_not_hide_missing_hex_or_hex_conflicts() -> None:
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(), brand="OMODA", colour_code="SY",
        colour_name="Confirmed", colour_hex=None, is_active=True,
    )
    skus = [SimpleNamespace(
        material_code=code, brand="OMODA", exterior_color_code="SY",
        exterior_color_name="Confirmed", colour_hex=hex_value,
    ) for code, hex_value in [("A", None), ("B", "#112233"), ("C", "#223344")]]
    rule = repo.list_colour_hex_rules(_QueuedExecuteSession([skus, [standard]]))[0]
    assert rule["hasNameConflict"] is False
    assert rule["hasSwatchConflict"] is True
    assert rule["missingSwatchSkuCount"] == 1
    assert rule["status"] == "swatch_conflict"
    assert len(rule["hexOptions"]) == 2
    assert repo.lookup_colour_rule(_FakeSession([standard]), "OMODA", "SY")["status"] == "missing"


@pytest.mark.parametrize("is_active", [True, False])
def test_shared_colour_display_keeps_historical_record_values(is_active: bool) -> None:
    sku = SimpleNamespace(
        brand="JAECOO", exterior_color_code="CL", is_active=is_active,
        exterior_color_name="Original black", colour_hex="#111111",
    )
    standard = BrandColourSwatchRule(
        brand="JAECOO", colour_code="CL", colour_name="Shared black",
        colour_hex="#222222", is_active=True,
    )
    assert repo.resolve_colour_display_values(sku, {("JAECOO", "CL"): standard}) == (
        ("Shared black", "#222222") if is_active else ("Original black", "#111111")
    )


def test_shared_colour_route_omitted_hex_uses_name_only_path(monkeypatch) -> None:
    session = _CreateMaterialSession()
    received = {}

    def save(_session, **kwargs):
        received.update(kwargs)
        return {"updated": 0}

    monkeypatch.setattr(repo, "set_standard_colour_hex_for_rule", save)
    result = order_genius_routes.set_colour_hex_rule_standard(
        {"brand": "OMODA", "colourCode": "SY", "colourName": "Misty Green"}, session,
        user=_BOM_ADMIN,
    )
    assert received["colour_hex"] is None
    assert result["updated"] == 0
    assert session.committed


def test_shared_colour_display_resolves_same_standard_for_bom_and_matrix() -> None:
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(),
        brand="OMODA",
        colour_code="TE",
        colour_name="Matte gray",
        colour_hex="#8A8A8A",
        is_active=True,
    )
    sku = SimpleNamespace(
        brand="OMODA",
        model_name="OMODA9 SHS",
        bom_template="T7160**MH0001",
        exterior_color_code="TE",
        exterior_color_name="Matte gray",
        colour_hex=None,
    )

    assert repo.resolve_colour_display_values(
        sku,
        {("OMODA", "TE"): standard},
    ) == ("Matte gray", "#8A8A8A")


def test_preview_and_apply_colour_rule_fills_use_same_material_codes() -> None:
    donor = SimpleNamespace(
        material_code="A",
        brand="OMODA",
        exterior_color_code="W3",
        exterior_color_name="water blue",
        colour_hex="#B6D3FB",
        colour_tier="single",
        is_published=True,
        final_fob_eur=14000,
        updated_at_utc=None,
    )
    target = SimpleNamespace(
        material_code="B",
        brand="OMODA",
        exterior_color_code="W3",
        exterior_color_name="W3",
        colour_hex=None,
        colour_tier="dual",
        is_published=False,
        final_fob_eur=14200,
        updated_at_utc=None,
    )
    session = _FakeSession([donor, target])

    preview = repo.preview_colour_rule_fills(session)
    result = repo.apply_colour_rule_fills(
        session,
        [item["materialCode"] for item in preview["items"]],
        preview["fingerprint"],
    )

    assert result["materialCodes"] == ["B"]
    assert target.exterior_color_name == "water blue"
    assert target.colour_hex == "#B6D3FB"
    assert (target.colour_tier, target.is_published, target.final_fob_eur) == (
        "dual", False, 14200,
    )
    assert (donor.colour_tier, donor.is_published, donor.final_fob_eur) == (
        "single", True, 14000,
    )
    assert len(session.added) == 1
    standard = session.added[0]
    assert isinstance(standard, BrandColourSwatchRule)
    assert (standard.brand, standard.colour_code, standard.colour_name, standard.colour_hex) == (
        "OMODA", "W3", "water blue", "#B6D3FB",
    )


def test_colour_rule_apply_fills_missing_name_without_guessing_hex() -> None:
    first = SimpleNamespace(
        material_code="A",
        brand="JAECOO",
        exterior_color_code="BW",
        exterior_color_name="Khaki white",
        colour_hex=None,
        updated_at_utc=None,
    )
    second = SimpleNamespace(
        material_code="B",
        brand="JAECOO",
        exterior_color_code="BW",
        exterior_color_name="BW",
        colour_hex=None,
        updated_at_utc=None,
    )
    session = _FakeSession([first, second])

    preview = repo.preview_colour_rule_fills(session)

    assert preview["ruleCount"] == 1
    assert preview["generatedRuleCount"] == 0
    assert preview["rules"][0] == {
        "brand": "JAECOO",
        "colourCode": "BW",
        "colourName": "Khaki white",
        "colourHex": None,
        "source": "existing_sku",
        "skuCount": 2,
        "hasNameConflict": False,
        "hasSwatchConflict": False,
        "nameOptions": [{
            "colourName": "Khaki white",
            "normalizedColourName": "khaki white",
            "skuCount": 1,
        }],
    }

    result = repo.apply_colour_rule_fills(
        session,
        [item["materialCode"] for item in preview["items"]],
        preview["fingerprint"],
    )

    assert result["rulesCreated"] == 1
    assert result["generatedRules"] == 0
    assert result["updated"] == 1
    assert first.colour_hex is second.colour_hex is None
    assert second.exterior_color_name == "Khaki white"
    assert isinstance(session.added[0], BrandColourSwatchRule)

    session.execute_values.append(session.added[0])
    repeated = repo.preview_colour_rule_fills(session)
    assert repeated["rules"] == []
    assert repeated["items"] == []


def test_colour_rule_preview_excludes_name_conflict_even_with_a_majority() -> None:
    session = _FakeSession([
        SimpleNamespace(
            material_code="A",
            brand="OMODA",
            exterior_color_code="SY",
            exterior_color_name="Mist Green",
            colour_hex=None,
            updated_at_utc=None,
        ),
        SimpleNamespace(
            material_code="B",
            brand="OMODA",
            exterior_color_code="SY",
            exterior_color_name="Mist Green",
            colour_hex=None,
            updated_at_utc=None,
        ),
        SimpleNamespace(
            material_code="C",
            brand="OMODA",
            exterior_color_code="SY",
            exterior_color_name="Misty Green",
            colour_hex=None,
            updated_at_utc=None,
        ),
    ])

    preview = repo.preview_colour_rule_fills(session)

    assert preview["rules"] == []
    assert preview["items"] == []
    assert preview["unresolvedConflictCount"] == 1
    assert preview["unresolvedRuleCount"] == 0
    with pytest.raises(ValueError, match="preview is stale"):
        repo.apply_colour_rule_fills(session, ["A", "B", "C"], preview["fingerprint"])
    assert session.added == []
    assert session.execute_values[2].exterior_color_name == "Misty Green"


def test_colour_rule_batch_excludes_hex_conflicts_and_only_fills_missing_hex() -> None:
    rows = [
        SimpleNamespace(material_code="A", brand="JAECOO", exterior_color_code="ZE",
                        exterior_color_name="Black & Gray", colour_hex="#111111|#777777", updated_at_utc=None),
        SimpleNamespace(material_code="B", brand="JAECOO", exterior_color_code="ZE",
                        exterior_color_name="Black & Gray", colour_hex="#111111|#888888", updated_at_utc=None),
        SimpleNamespace(material_code="C", brand="OMODA", exterior_color_code="BW",
                        exterior_color_name="Khaki white", colour_hex=None, updated_at_utc=None),
        SimpleNamespace(material_code="D", brand="OMODA", exterior_color_code="BW",
                        exterior_color_name="Khaki white", colour_hex="#F0ECE0", updated_at_utc=None),
    ]
    session = _FakeSession(rows)
    preview = repo.preview_colour_rule_fills(session)

    assert preview["unresolvedConflictCount"] == 1
    assert preview["ruleCount"] == 1
    assert [item["materialCode"] for item in preview["items"]] == ["C"]
    result = repo.apply_colour_rule_fills(session, ["C"], preview["fingerprint"])
    assert result["conflicts"] == 1
    assert result["materialCodes"] == ["C"]
    assert rows[0].colour_hex == "#111111|#777777"
    assert rows[1].colour_hex == "#111111|#888888"
    assert rows[0].updated_at_utc is rows[1].updated_at_utc is None
    assert rows[2].colour_hex == "#F0ECE0"


def test_colour_rule_preview_never_regenerates_a_persistent_standard() -> None:
    sku = SimpleNamespace(
        material_code="A",
        brand="OMODA",
        exterior_color_code="UE",
        exterior_color_name="Matte gray",
        colour_hex=None,
        updated_at_utc=None,
    )
    standard = BrandColourSwatchRule(
        brand_colour_swatch_rule_id=uuid4(),
        brand="OMODA",
        colour_code="UE",
        colour_name="Approved matte gray",
        colour_hex="#8A8A8A",
        is_active=True,
    )
    session = _FakeSession([sku, standard])

    preview = repo.preview_colour_rule_fills(session)

    assert preview["rules"] == []
    assert preview["items"] == []
    assert preview["unresolvedConflictCount"] == 1
    assert session.added == []


@pytest.mark.parametrize("hex_value", [None, "#112233"])
def test_existing_standard_fills_only_missing_fields_and_repeats_zero(hex_value) -> None:
    standard = BrandColourSwatchRule(brand="OMODA", colour_code="BW", colour_name="Khaki white",
                                    colour_hex=hex_value, is_active=True)
    first = SimpleNamespace(material_code="A", brand="OMODA", exterior_color_code="BW",
                            exterior_color_name="Khaki white", colour_hex=hex_value, row_version=3)
    missing = SimpleNamespace(material_code="B", brand="OMODA", exterior_color_code="BW",
                              exterior_color_name="", colour_hex=None, row_version=7)
    class ColourSession(_FakeSession):
        def execute(self, stmt):
            model = BrandColourSwatchRule if "brand_colour_swatch_rule" in str(stmt) else SimpleNamespace
            return _ExecuteResult([row for row in self.execute_values if isinstance(row, model)])
    session = ColourSession([first, missing, standard])
    preview = repo.preview_colour_rule_fills(session)
    assert preview["rules"][0]["source"] == "persistent_rule"
    assert [item["materialCode"] for item in preview["items"]] == ["B"]
    assert missing.exterior_color_name == "" and missing.colour_hex is None
    assert session.added == []
    result = repo.apply_colour_rule_fills(session, ["B"], preview["fingerprint"])
    assert result["updated"] == 1 and result["rulesCreated"] == 0
    assert missing.exterior_color_name == "Khaki white" and missing.colour_hex == hex_value
    assert missing.row_version == 8 and first.row_version == 3
    repeated = repo.preview_colour_rule_fills(session)
    assert repeated["items"] == [] and repeated["rules"] == []
    assert repo.apply_colour_rule_fills(session, [], repeated["fingerprint"])["updated"] == 0


@pytest.mark.parametrize("field,value,flag", [
    ("exterior_color_name", "Different white", "hasNameConflict"),
    ("colour_hex", "#445566", "hasSwatchConflict"),
])
def test_standard_mismatch_remains_visible_and_excludes_whole_fill_group(field, value, flag) -> None:
    standard = BrandColourSwatchRule(brand="OMODA", colour_code="BW", colour_name="Khaki white",
                                    colour_hex="#112233", is_active=True)
    row = SimpleNamespace(material_code="A", brand="OMODA", exterior_color_code="BW",
                          exterior_color_name="Khaki white", colour_hex="#112233")
    setattr(row, field, value)
    missing = SimpleNamespace(material_code="B", brand="OMODA", exterior_color_code="BW",
                              exterior_color_name="BW", colour_hex=None)
    session = _FakeSession([row, missing, standard])
    rule = repo.list_colour_hex_rules(session)[0]
    assert rule[flag] is True and rule["fillableSkuCount"] == 0
    lookup = repo.lookup_colour_rule(session, "OMODA", "BW")
    assert lookup[flag] is True
    preview = repo.preview_colour_rule_fills(session)
    assert preview["items"] == [] and preview["unresolvedConflictCount"] == 1
    assert missing.exterior_color_name == "BW" and missing.colour_hex is None


def test_same_name_other_code_cannot_supply_batch_hex() -> None:
    rows = [SimpleNamespace(material_code="A", brand="OMODA", exterior_color_code="BW",
                            exterior_color_name="Khaki white", colour_hex="#112233"),
            SimpleNamespace(material_code="B", brand="OMODA", exterior_color_code="BX",
                            exterior_color_name="BX", colour_hex=None)]
    preview = repo.preview_colour_rule_fills(_FakeSession(rows))
    assert preview["items"] == [] and preview["unresolvedRuleCount"] == 1
    assert preview["generatedRuleCount"] == 0


def test_preview_and_apply_exclude_inactive_skus() -> None:
    def sku(code: str, name: str, colour_hex: str | None, is_active: bool):
        return SimpleNamespace(
            material_code=code,
            brand="OMODA",
            exterior_color_code="W3",
            exterior_color_name=name,
            colour_hex=colour_hex,
            is_active=is_active,
            updated_at_utc=None,
        )

    donor = sku("A", "water blue", "#B6D3FB", True)
    target = sku("B", "W3", None, True)
    inactive = sku("C", "W3", None, False)

    class ActiveOnlySession(_FakeSession):
        def execute(self, stmt: object) -> _ExecuteResult:
            statement_sql = str(stmt).lower()
            assert (
                "material_sku_master.is_active = true" in statement_sql
                or "brand_colour_swatch_rule.is_active = true" in statement_sql
            )
            return _ExecuteResult([row for row in self.execute_values if row.is_active])

    session = ActiveOnlySession([donor, target, inactive])
    preview = repo.preview_colour_rule_fills(session)
    assert [item["materialCode"] for item in preview["items"]] == ["B"]

    repo.apply_colour_rule_fills(session, ["B"], preview["fingerprint"])

    assert target.exterior_color_name == "water blue"
    assert inactive.exterior_color_name == "W3"
    assert inactive.colour_hex is None


@pytest.mark.parametrize("stale_kind", ["source_changed", "missing_code", "extra_code"])
def test_apply_colour_rule_fills_rejects_stale_preview_without_writes(
    stale_kind: str,
) -> None:
    donor = SimpleNamespace(
        material_code="A",
        brand="OMODA",
        exterior_color_code="W3",
        exterior_color_name="water blue",
        colour_hex="#B6D3FB",
        updated_at_utc=None,
    )
    target = SimpleNamespace(
        material_code="B",
        brand="OMODA",
        exterior_color_code="W3",
        exterior_color_name="W3",
        colour_hex=None,
        updated_at_utc=None,
    )
    session = _FakeSession([donor, target])
    preview = repo.preview_colour_rule_fills(session)
    material_codes = [item["materialCode"] for item in preview["items"]]
    if stale_kind == "source_changed":
        donor.colour_hex = "#FFFFFF"
    elif stale_kind == "missing_code":
        material_codes = []
    else:
        material_codes.append("EXTRA")

    with pytest.raises(ValueError, match="preview is stale"):
        repo.apply_colour_rule_fills(
            session,
            material_codes,
            preview["fingerprint"],
        )

    assert target.exterior_color_name == "W3"
    assert target.colour_hex is None
    assert target.updated_at_utc is None
    assert session.added == []


def test_apply_colour_rule_route_maps_stale_preview_to_conflict(monkeypatch) -> None:
    session = _CreateMaterialSession()
    apply = Mock(side_effect=ValueError("stale"))
    monkeypatch.setattr(repo, "apply_colour_rule_fills", apply)

    with pytest.raises(HTTPException) as exc_info:
        order_genius_routes.apply_colour_rule_fills(
            {"materialCodes": ["A"], "previewFingerprint": "old"},
            session=session,
            user=_BOM_ADMIN,
        )

    apply.assert_called_once_with(session, ["A"], "old", allowed_brands=None)
    assert exc_info.value.status_code == 409
    assert session.rolled_back is True
    assert session.committed is False


def test_patch_colour_code_rejects_unassigned_material_brand(monkeypatch) -> None:
    session = _CreateMaterialSession()
    session.execute_values = [SimpleNamespace(material_code="A", brand="OMODA")]
    session.query = Mock()
    session.query.return_value.filter.return_value.first.return_value = SimpleNamespace(brands=["JAECOO"])
    lookup = Mock()
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lookup)
    with pytest.raises(HTTPException) as error:
        order_genius_routes.patch_colour_code(
            "A", {"colourCode": "ZZ"}, session=session, user=UserContext(role="editor", name="editor"),
        )
    assert error.value.status_code == 403
    lookup.assert_not_called()
    assert not session.committed and not session.added


def test_patch_colour_code_saves_name_and_hex_without_rekey(monkeypatch) -> None:
    session = _CreateMaterialSession()
    sku = SimpleNamespace(
        material_code="T7000NHX4MY0002",
        brand="OMODA",
        exterior_color_code="X4",
        exterior_color_name="X4",
        colour_hex="#94A3B8",
        colour_code_confirmed=True,
        bom_template="T7000NH**MY0002",
    )
    monkeypatch.setattr(order_genius_routes.repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(
        order_genius_routes.repo,
        "update_bom_template_material_codes",
        lambda *_args, **_kwargs: pytest.fail("name/swatch edit must not rekey"),
    )

    result = order_genius_routes.patch_colour_code(
        sku.material_code,
        {
            "colourCode": "X4",
            "colourName": "Carbon crystal black / aviation silver",
            "colourHex": "#1A1A1A|#C8C0B8",
        },
        session=session,
        user=_BOM_ADMIN,
    )

    assert result["materialCode"] == sku.material_code
    assert result["colourName"] == "Carbon crystal black / aviation silver"
    assert result["colourHex"] == "#1A1A1A|#C8C0B8"
    cleared = order_genius_routes.patch_colour_code(
        sku.material_code,
        {"colourCode": "X4", "colourName": result["colourName"], "colourHex": None},
        session=session,
        user=_BOM_ADMIN,
    )
    assert cleared["colourHex"] is None
    assert sku.colour_hex is None
    assert session.committed is True


def test_patch_colour_code_changed_code_rekeys_and_saves_name_hex(monkeypatch) -> None:
    session = _CreateMaterialSession()
    sku = SimpleNamespace(
        material_code="T7000NHX4MY0002",
        brand="OMODA",
        exterior_color_code="X4",
        exterior_color_name="Old dual",
        colour_hex="#111111|#CCCCCC",
        colour_code_confirmed=True,
        bom_template="T7000NH**MY0002",
    )
    calls: list[tuple[list[str], str]] = []
    monkeypatch.setattr(order_genius_routes.repo, "get_sku_by_material_code_any_status", lambda *_: sku)

    def rekey(_session, material_codes: list[str], template: str) -> dict[str, str]:
        calls.append((material_codes, template))
        return {sku.material_code: "T7000NHZUMY0002"}

    monkeypatch.setattr(order_genius_routes.repo, "update_bom_template_material_codes", rekey)

    result = order_genius_routes.patch_colour_code(
        sku.material_code,
        {
            "colourCode": "ZU",
            "colourName": "Carbon black / aquatic green",
            "colourHex": "#1A1A1A|#1ABC9C",
        },
        session=session,
        user=_BOM_ADMIN,
    )

    assert calls == [(["T7000NHX4MY0002"], "T7000NH**MY0002")]
    assert result["materialCode"] == "T7000NHZUMY0002"
    assert result["colourName"] == "Carbon black / aquatic green"
    assert result["colourHex"] == "#1A1A1A|#1ABC9C"


def test_patch_colour_code_rejects_unknown_code_without_name(monkeypatch) -> None:
    session = _CreateMaterialSession()
    sku = SimpleNamespace(
        material_code="T7000NHX4MY0002",
        brand="OMODA",
        exterior_color_code="X4",
        exterior_color_name="Old dual",
        colour_hex="#111111|#CCCCCC",
        colour_code_confirmed=True,
        bom_template="T7000NH**MY0002",
    )
    monkeypatch.setattr(order_genius_routes.repo, "get_sku_by_material_code_any_status", lambda *_: sku)

    with pytest.raises(HTTPException) as exc_info:
        order_genius_routes.patch_colour_code(
            sku.material_code,
            {"colourCode": "ZZ"},
            session=session,
            user=_BOM_ADMIN,
        )

    assert exc_info.value.status_code == 400
    assert "requires a non-placeholder colourName" in str(exc_info.value.detail)
    assert sku.exterior_color_code == "X4"
    assert sku.exterior_color_name == "Old dual"
    assert sku.colour_hex == "#111111|#CCCCCC"
    assert session.committed is False


@pytest.mark.parametrize("original_hex", [None, "#123456"])
def test_code_correction_omitted_hex_keeps_original_without_adopting_suggestion(monkeypatch, original_hex) -> None:
    session = _CreateMaterialSession()
    sku = SimpleNamespace(material_code="T7000NHX4MY0002", brand="OMODA", exterior_color_code="X4",
                          exterior_color_name="Original", colour_hex=original_hex,
                          bom_template="T7000NH**MY0002")
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "update_bom_template_material_codes", lambda *_: {sku.material_code: "T7000NHZZMY0002"})
    monkeypatch.setattr(repo, "resolve_colour_attributes", lambda *_args, **_kwargs: pytest.fail("Save must not adopt lookup suggestions"))
    result = order_genius_routes.patch_colour_code(
        sku.material_code, {"colourCode": "ZZ", "colourName": "Khaki white"}, session=session, user=_BOM_ADMIN,
    )
    assert result["colourName"] == "Khaki white" and result["colourHex"] == original_hex
    assert sku.colour_hex == original_hex and session.committed is True


def test_code_correction_rejects_unconfirmed_target_display_difference(monkeypatch) -> None:
    standard = BrandColourSwatchRule(brand="OMODA", colour_code="ZZ", colour_name="Khaki white",
                                    colour_hex="#F2F4F8", is_active=True)
    session = _CreateMaterialSession()
    monkeypatch.setattr(repo, "list_persistent_colour_standard_map", lambda _: {("OMODA", "ZZ"): standard})
    sku = SimpleNamespace(material_code="SOURCE", brand="OMODA", exterior_color_code="BX",
                          exterior_color_name="Khaki white", colour_hex="#123456", bom_template="SOURCE")
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    with pytest.raises(HTTPException) as error:
        order_genius_routes.patch_colour_code(
            "SOURCE", {"colourCode": "ZZ", "colourName": "Khaki white"}, session=session, user=_BOM_ADMIN,
        )
    assert error.value.status_code == 409
    assert "Target colour standard differs" in error.value.detail
    assert sku.exterior_color_code == "BX" and sku.colour_hex == "#123456"
    assert session.committed is False


def test_colour_tier_reprice_reports_each_country_without_overwriting_manual(
    monkeypatch,
) -> None:
    baseline_id = uuid4()
    sku = SimpleNamespace(
        material_code="T7000NHX4MY0002",
        brand="OMODA",
        exterior_color_code="X4",
        colour_tier="dual",
    )

    def fob(country: str, final: float, source: str, base=None, surcharge=None):
        return CountrySkuFobResolved(
            country_sku_fob_id=uuid4(),
            baseline_version_id=baseline_id,
            country_code=country,
            material_code=sku.material_code,
            payment_term_code="LC90",
            uploaded_fob_eur=final,
            base_fob_eur=base,
            colour_surcharge_eur=surcharge,
            final_fob_eur=final,
            fob_source_mode=source,
            is_active=True,
        )

    manual = fob("NL", 1300, "manual_edit")
    manual_with_base = fob("SE", 1300, "manual_edit", 1000, 200)
    no_base = fob("FI", 1100, "uploaded_base_plus_colour")
    updated = fob("AT", 1000, "uploaded_base_plus_colour", 1000, None)
    unchanged = fob("CZ", 1200, "uploaded_base_plus_colour", 1000, 200)
    session = _FakeSession([manual, manual_with_base, no_base, updated, unchanged])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 200.0, "source": "brand_tier"})
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda _session, _sku, country, *_args: (
            {"status": "missing", "baseFobEur": None, "candidates": []}
            if country in {"NL", "FI"}
            else {"status": "resolved", "baseFobEur": 1000.0, "candidates": [1000.0]}
        ),
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code)
    details = {item["countryCode"]: item for item in result["details"]}

    # The unchanged final price still needs one metadata normalization pass:
    # uploaded_fob_eur is rewritten to the trusted Single base so future
    # recalculations cannot treat the derived final value as a new base.
    assert result["updated"] == 3
    assert result["unchanged"] == 0
    assert result["skippedManual"] == 1
    assert result["skippedNoBase"] == 1
    assert details["NL"]["reason"] == "manual_fob"
    assert details["FI"]["reason"] == "missing_single_base"
    assert details["AT"]["newFinalFobEur"] == 1200
    assert details["AT"]["colourSurchargeEur"] == 200
    assert manual_with_base.final_fob_eur == 1200
    assert manual_with_base.uploaded_fob_eur == 1000
    assert manual_with_base.fob_source_mode == "template_base"
    assert details["CZ"]["status"] == "updated"
    assert unchanged.uploaded_fob_eur == 1000
    assert manual.final_fob_eur == 1300


def test_colour_tier_reprice_uses_single_base_for_existing_dual_row(
    monkeypatch,
) -> None:
    baseline_id = uuid4()
    sku = SimpleNamespace(
        material_code="T7160RGZKMH0001",
        bom_template="T7160RG**MH0001",
        brand="OMODA",
        model_name="OMODA9 SHS",
        exterior_color_code="ZK",
        colour_tier="dual",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=baseline_id,
        country_code="CH",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=19350,
        base_fob_eur=20150,
        colour_surcharge_eur=300,
        final_fob_eur=19350,
        fob_source_mode="copied_from_country",
        fob_source_country_code="CZ",
        is_active=True,
    )
    session = _FakeSession([row])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda *_: {"status": "resolved", "baseFobEur": 19350.0, "candidates": [19350.0]},
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code)

    assert result["updated"] == 1
    assert row.base_fob_eur == 19350
    assert row.colour_surcharge_eur == 300
    assert row.final_fob_eur == 19650
    assert row.fob_source_mode == "copied_from_country"


def test_colour_tier_reprice_recalculates_template_base_without_freezing_it(
    monkeypatch,
) -> None:
    baseline_id = uuid4()
    sku = SimpleNamespace(
        material_code="T7000ZEMY0001",
        bom_template="T7000**MY0001",
        brand="OMODA",
        exterior_color_code="ZE",
        colour_tier="dual",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=baseline_id,
        country_code="SE",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=15500,
        base_fob_eur=15500,
        colour_surcharge_eur=200,
        final_fob_eur=15700,
        fob_source_mode="template_base",
        is_active=True,
    )
    session = _QueuedExecuteSession([[row], [(15500, "template_base")]])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda *_: {"status": "missing", "baseFobEur": None, "candidates": []},
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code, changed_by="admin")

    assert result["updated"] == 1
    assert row.base_fob_eur == 15500
    assert row.colour_surcharge_eur == 300
    assert row.final_fob_eur == 15800
    assert row.fob_source_mode == "template_base"


def test_colour_tier_reprice_blocks_legacy_exterior_type_when_tier_is_blank(
    monkeypatch,
) -> None:
    sku = SimpleNamespace(
        material_code="T7160LEGACYDUAL",
        bom_template="T7160**MH0001",
        brand="JAECOO",
        exterior_color_code="ZK",
        colour_tier=None,
        exterior_color_type="dual",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=uuid4(),
        country_code="CH",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=19350,
        base_fob_eur=19350,
        final_fob_eur=19350,
        fob_source_mode="copied_from_country",
        is_active=True,
    )
    session = _FakeSession([row])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(
        repo,
        "resolve_colour_surcharge_for_sku",
        lambda _session, _sku, tier: (
            {"status": "missing_tier", "amount": None, "source": None}
            if tier is None
            else {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"}
        ),
    )
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda *_: {"status": "resolved", "baseFobEur": 19350.0, "candidates": [19350.0]},
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code)

    assert result["updated"] == 0
    assert result["skippedMissingTier"] == 1
    assert row.final_fob_eur == 19350
    assert row.colour_surcharge_eur is None


def test_colour_tier_reprice_recalculates_manual_base_with_special_override(
    monkeypatch,
) -> None:
    baseline_id = uuid4()
    sku = SimpleNamespace(
        material_code="T6480J1UELX0017",
        bom_template="T6480J1**LX0017",
        brand="OMODA",
        model_name="OMODA9 SHS",
        exterior_color_code="UE",
        colour_tier="special",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=baseline_id,
        country_code="CH",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=25200,
        base_fob_eur=25200,
        colour_surcharge_eur=200,
        final_fob_eur=25400,
        fob_source_mode="manual_edit",
        is_active=True,
    )
    session = _FakeSession([row])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda *_: {"status": "resolved", "baseFobEur": 25200.0, "candidates": [25200.0]},
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code)

    assert result["updated"] == 1
    assert result["skippedManual"] == 0
    assert row.base_fob_eur == 25200
    assert row.colour_surcharge_eur == 300
    assert row.final_fob_eur == 25500
    assert row.fob_source_mode == "template_base"


def test_colour_surcharge_reprice_audit_classifies_generic_rows_without_writing(monkeypatch) -> None:
    dual = SimpleNamespace(
        material_code="T7160RGZKMH0001",
        brand="JAECOO",
        model_name="JAECOO7 SHS",
        version="Exclusive-FWD",
        powertrain="PHEV",
        bom_template="T7160RG**MH0001",
        exterior_color_code="ZK",
        exterior_color_name="Carbon crystal black&Olive gray",
        exterior_color_type="dual",
        colour_tier="dual",
    )
    explicit = SimpleNamespace(**{**dual.__dict__, "material_code": "T7160RGZNMH0001"})
    ambiguous = SimpleNamespace(**{**dual.__dict__, "material_code": "T7160RGZMMH0001"})

    def row(material_code: str, source: str, final: float, base=None, surcharge=None):
        return SimpleNamespace(
            material_code=material_code,
            country_code="CH",
            payment_term_code="TT",
            final_fob_eur=final,
            base_fob_eur=base,
            colour_surcharge_eur=surcharge,
            fob_source_mode=source,
        )

    rows = [
        row(dual.material_code, "copied_from_country", 19350),
        row(explicit.material_code, "explicit_price_by_payment_term", 19350),
        row(ambiguous.material_code, "copied_from_country", 19350),
    ]
    session = _QueuedExecuteSession([
        [dual, explicit, ambiguous],
        rows,
        [19350],
        [19350],
        [19350, 19400],
    ])
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})

    result = repo.audit_colour_surcharge_reprice(session)
    by_code = {item["materialCode"]: item for item in result["items"]}

    assert result["summary"] == {
        "rows": 3,
        "autoReprice": 2,
        "alreadyCorrect": 0,
        "missingBase": 0,
        "ambiguousBase": 1,
        "explicitFinal": 0,
        "missingTier": 0,
        "missingRule": 0,
        "singleSurchargeConflict": 0,
        "notApplicable": 0,
    }
    assert by_code[dual.material_code]["expectedFinalFobEur"] == 19650
    assert by_code[dual.material_code]["category"] == "auto_reprice"
    assert by_code[explicit.material_code]["category"] == "auto_reprice"
    assert by_code[ambiguous.material_code]["category"] == "ambiguous_base"
    assert result["fingerprint"]
    assert session.added == []


def test_colour_surcharge_audit_does_not_trust_lone_legacy_manual_base(
    monkeypatch,
) -> None:
    sku = SimpleNamespace(
        material_code="T6480J1UELX0017",
        brand="OMODA",
        model_name="OMODA9 SHS",
        version="Comfort-FWD",
        powertrain="PHEV",
        bom_template="T6480J1**LX0017",
        exterior_color_code="UE",
        exterior_color_name="Matte gray",
        exterior_color_type="special",
        colour_tier="special",
    )
    row = SimpleNamespace(
        material_code=sku.material_code,
        country_code="CH",
        payment_term_code="TT",
        final_fob_eur=25400,
        base_fob_eur=25200,
        colour_surcharge_eur=200,
        fob_source_mode="manual_edit",
    )
    session = _QueuedExecuteSession([[sku], [row], []])
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})

    result = repo.audit_colour_surcharge_reprice(session)

    assert result["summary"]["missingBase"] == 1
    assert result["items"][0]["trustedSingleBaseFobEur"] is None
    assert result["items"][0]["expectedFinalFobEur"] is None


def test_colour_surcharge_reprice_audit_keeps_manual_row_ambiguous(
    monkeypatch,
) -> None:
    sku = SimpleNamespace(
        material_code="T6480J1UELX0017",
        brand="OMODA",
        model_name="OMODA9 SHS",
        bom_template="T6480J1**LX0017",
        exterior_color_code="UE",
        exterior_color_type="special",
        colour_tier="special",
    )
    row = SimpleNamespace(
        material_code=sku.material_code,
        country_code="CH",
        payment_term_code="TT",
        final_fob_eur=25400,
        base_fob_eur=25200,
        colour_surcharge_eur=200,
        fob_source_mode="manual_edit",
    )
    session = _QueuedExecuteSession([[sku], [row], [1000, 1200]])
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})

    result = repo.audit_colour_surcharge_reprice(session)

    assert result["summary"] == {
        "rows": 1,
        "autoReprice": 0,
        "alreadyCorrect": 0,
        "missingBase": 0,
        "ambiguousBase": 1,
        "explicitFinal": 0,
        "missingTier": 0,
        "missingRule": 0,
        "singleSurchargeConflict": 0,
        "notApplicable": 0,
    }
    assert result["items"][0]["trustedSingleBaseFobEur"] is None
    assert result["items"][0]["reason"] == "multiple_single_bases_for_template_country"


def test_colour_surcharge_reprice_audit_keeps_explicit_final_without_base_separate(
    monkeypatch,
) -> None:
    sku = SimpleNamespace(
        material_code="T6480J1UELX0017",
        brand="OMODA",
        model_name="OMODA9 SHS",
        bom_template="T6480J1**LX0017",
        exterior_color_code="UE",
        exterior_color_type="special",
        colour_tier="special",
    )
    row = SimpleNamespace(
        material_code=sku.material_code,
        country_code="CH",
        payment_term_code="TT",
        final_fob_eur=25400,
        base_fob_eur=None,
        colour_surcharge_eur=None,
        fob_source_mode="uploaded_final_fob",
    )
    session = _QueuedExecuteSession([[sku], [row], []])
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})

    result = repo.audit_colour_surcharge_reprice(session)

    assert result["summary"]["explicitFinal"] == 1
    assert result["summary"]["missingBase"] == 0
    assert result["items"][0]["reason"] == "explicit_final_without_single_base"


def test_colour_surcharge_reprice_writer_counts_ambiguous_without_writing(
    monkeypatch,
) -> None:
    sku = SimpleNamespace(
        material_code="T7160RGZKMH0001",
        bom_template="T7160RG**MH0001",
        brand="JAECOO",
        exterior_color_code="ZK",
        colour_tier="dual",
    )
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=uuid4(),
        country_code="CH",
        material_code=sku.material_code,
        payment_term_code="TT",
        uploaded_fob_eur=19350,
        base_fob_eur=19350,
        colour_surcharge_eur=300,
        final_fob_eur=19350,
        fob_source_mode="manual_edit",
        is_active=True,
    )
    session = _FakeSession([row])
    monkeypatch.setattr(repo, "get_sku_by_material_code_any_status", lambda *_: sku)
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 300.0, "source": "brand_tier"})
    monkeypatch.setattr(
        repo,
        "_find_colour_surcharge_base_resolution",
        lambda *_: {"status": "ambiguous", "baseFobEur": None, "candidates": [19350.0, 19400.0]},
    )

    result = repo.reprice_sku_colour_surcharge_fobs(session, sku.material_code)

    assert result["updated"] == 0
    assert result["skippedAmbiguous"] == 1
    assert result["skippedManual"] == 0
    assert row.final_fob_eur == 19350


@pytest.mark.parametrize("allowed_countries", [None, {"CH"}])
def test_colour_surcharge_reprice_apply_deduplicates_payment_term_rows(
    monkeypatch, allowed_countries,
) -> None:
    audit_items = [
        {
            "materialCode": "T7160RGZKMH0001",
            "countryCode": "CH",
            "paymentTermCode": "TT",
            "category": "auto_reprice",
        },
        {
            "materialCode": "T7160RGZKMH0001",
            "countryCode": "CH",
            "paymentTermCode": "LC90",
            "category": "auto_reprice",
        },
    ]
    monkeypatch.setattr(
        repo,
        "audit_colour_surcharge_reprice",
        lambda *_args, **_kwargs: {"fingerprint": "fp", "items": audit_items},
    )
    calls: list[dict[str, object]] = []

    def reprice(_session: object, material_code: str, **kwargs: object) -> dict[str, int]:
        calls.append({"materialCode": material_code, **kwargs})
        return {
            "updated": 2,
            "unchanged": 0,
            "skippedManual": 0,
            "skippedNoBase": 0,
            "skippedAmbiguous": 0,
        }

    monkeypatch.setattr(repo, "reprice_sku_colour_surcharge_fobs", reprice)

    result = repo.apply_colour_surcharge_reprice_audit(
        _FakeSession(), "fp", changed_by="admin", allowed_countries=allowed_countries,
    )

    assert calls == [
        {
            "materialCode": "T7160RGZKMH0001",
            "country_code": "CH",
            "allowed_countries": allowed_countries,
            "changed_by": "admin",
        }
    ]
    assert result["totals"] == {
        "requested": 1,
        "updated": 2,
        "unchanged": 0,
        "skipped": 0,
    }




def test_adjust_country_fobs_updates_rows_and_writes_history(monkeypatch) -> None:
    baseline_id = uuid4()
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=baseline_id,
        country_code="SK",
        material_code="T7000SE**MY0001",
        payment_term_code="LC90",
        uploaded_fob_eur=14900,
        final_fob_eur=14900,
        fob_source_mode="copied_from_country",
        is_active=True,
    )
    fake_session = _FakeSession()

    monkeypatch.setattr(
        repo,
        "list_fob_by_country",
        lambda _session, country_code, payment_term_code=None: [row]
        if country_code == "SK"
        else [],
    )
    monkeypatch.setattr(
        repo,
        "get_sku_by_material_code_any_status",
        lambda *_: SimpleNamespace(
            brand="OMODA",
            model_name="OMODA7 SHS",
            bom_template="T7000SE**MY0001",
            exterior_color_code="BW",
            colour_tier="single",
        ),
    )

    monkeypatch.setattr(repo, "_resolve_colour_surcharge_reprice_base", lambda *_: {
        "status": "resolved", "baseFobEur": 14900.0, "candidates": [14900.0],
    })
    result = repo.adjust_country_fobs(fake_session, "SK", 200, changed_by="admin")

    assert result == {
        "countryCode": "SK",
        "deltaEur": 200,
        "rows": 1,
        "adjusted": 1,
        "skippedNegative": 0,
        "unchanged": 0,
        "skippedNoBase": 0,
        "skippedAmbiguous": 0,
        "skippedMissingTier": 0,
        "skippedMissingRule": 0,
    }
    assert row.final_fob_eur == 15100
    assert row.fob_source_mode == "template_base_country_adjust"
    assert row.updated_at_utc is not None
    history = fake_session.added[0]
    assert isinstance(history, FobResolvedHistory)
    assert history.country_code == "SK"
    assert history.material_code == "T7000SE**MY0001"
    assert history.old_final_fob_eur == 14900
    assert history.new_final_fob_eur == 15100
    assert history.changed_by == "admin"


def test_adjust_country_fobs_moves_template_base_and_preserves_surcharge(monkeypatch) -> None:
    baseline_id = uuid4()
    row = CountrySkuFobResolved(
        country_sku_fob_id=uuid4(),
        baseline_version_id=baseline_id,
        country_code="SE",
        material_code="T7000ZE**MY0001",
        payment_term_code="TT",
        uploaded_fob_eur=15500,
        base_fob_eur=15500,
        colour_surcharge_eur=200,
        final_fob_eur=15700,
        fob_source_mode="template_base",
        is_active=True,
    )
    fake_session = _QueuedExecuteSession([[], [(15500, "template_base")]])
    monkeypatch.setattr(
        repo,
        "list_fob_by_country",
        lambda _session, country_code, payment_term_code=None: [row]
        if country_code == "SE"
        else [],
    )
    monkeypatch.setattr(
        repo,
        "get_sku_by_material_code_any_status",
        lambda *_: SimpleNamespace(
            brand="OMODA",
            model_name="OMODA7 SHS",
            bom_template="T7000**MY0001",
            exterior_color_code="ZE",
            colour_tier="dual",
        ),
    )
    monkeypatch.setattr(repo, "resolve_colour_surcharge_for_sku", lambda *_args: {"status": "matched_amount", "amount": 200.0, "source": "brand_tier"})

    result = repo.adjust_country_fobs(fake_session, "SE", 500, changed_by="admin")

    assert result["adjusted"] == 1
    assert row.base_fob_eur == 16000
    assert row.uploaded_fob_eur == 16000
    assert row.colour_surcharge_eur == 200
    assert row.final_fob_eur == 16200
    assert row.fob_source_mode == "template_base_country_adjust"
    history = fake_session.added[0]
    assert isinstance(history, FobResolvedHistory)
    assert history.new_uploaded_fob_eur == 16000
    assert history.new_final_fob_eur == 16200
