from typing import Annotated, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field

from app.api.schemas import AssistantAnalysisRange

Name = Annotated[str, Field(min_length=1, max_length=200)]
Value = str | int | float | bool | None
Comparison = Literal["MoM", "YoY", "YTD", "R12"]
COMPARISONS = get_args(Comparison)


class MarketInput(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class ChartSheet(MarketInput):
    headers: list[Annotated[str, Field(min_length=1, max_length=512)]] = Field(min_length=2, max_length=16384)
    rows: list[list[Annotated[str, Field(max_length=2048)] | int | float | None]] = Field(min_length=1)
    percentages: bool = False


class ChartTable(ChartSheet):
    breakdown: ChartSheet | None = None


class MarketFilters(MarketInput):
    countries: list[Name] | None = Field(default=None, max_length=100)
    time_range: AssistantAnalysisRange | None = None
    fields: dict[Name, list[Value]] = Field(default_factory=dict, max_length=20)
    ranges: dict[Name, tuple[Value, Value]] = Field(default_factory=dict, max_length=12)


class MarketSort(MarketInput):
    field: Name
    direction: Literal["asc", "desc"] = "desc"


class FieldMetric(MarketInput):
    field: Name
    aggregation: Literal["avg", "min", "max"]


class MarketQuery(MarketInput):
    dataset: Name = "registrations"
    filters: MarketFilters = Field(default_factory=MarketFilters)
    latest_per_country: bool = Field(
        default=False, description="Return each market's latest observed month, including Country and Month. Omit time_range."
    )
    group_by: list[Name] = Field(default_factory=list, max_length=8)
    metrics: list[Literal["registrations", "market_share", "rank"] | FieldMetric] = Field(
        default_factory=lambda: ["registrations"], max_length=8
    )
    # Nonempty selects vehicle-data rows instead of aggregation.
    columns: list[Name] = Field(
        default_factory=list, max_length=256,
        description='Raw fields from describe_schema, or ["*"] for all authorized fields. Omit for aggregates.',
    )
    comparisons: list[Comparison] = Field(default_factory=list, max_length=4)
    share_base_filters: list[Name] = Field(default_factory=list, max_length=20)
    order_by: list[MarketSort] = Field(default_factory=list, max_length=8)
    limit: int = Field(default=50, ge=1, le=500)
    offset: int = Field(default=0, ge=0, le=100_000)
    dataset_version: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")


class MarketExport(MarketInput):
    query: MarketQuery
    format: Literal["csv", "json", "xlsx"] = "xlsx"
    max_rows: int = Field(default=10_000, ge=1, le=10_000)
