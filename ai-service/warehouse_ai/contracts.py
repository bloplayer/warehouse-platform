from datetime import date
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    FiniteFloat,
    SecretStr,
    StringConstraints,
    field_validator,
    model_validator,
)


def validate_id(value: object) -> object:
    return str(value) if type(value) is int else value


ObjectId = Annotated[str, BeforeValidator(validate_id), StringConstraints(pattern=r"^[1-9][0-9]{0,18}$")]
ShortText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
Question = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]
Grain = Literal["day", "week", "month", "quarter", "year"]
Status = Literal[
    "SUCCESS", "NO_DATA", "CLARIFY", "NO_PUBLISHED", "MODEL_ERROR", "QUERY_ERROR", "TIMEOUT", "DENIED"
]
Scalar = str | int | FiniteFloat | bool


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class ModelConfig(StrictModel):
    base_url: Annotated[str, StringConstraints(min_length=1, max_length=500)]
    model: ShortText
    api_key: SecretStr = Field(min_length=1, max_length=4096)
    timeout_ms: int = Field(ge=100, le=60000)
    timezone: str = Field(default="Asia/Shanghai", min_length=1, max_length=100)

    @field_validator("base_url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(chr(byte).isspace() or byte < 32 for byte in value.encode("utf-8"))
        ):
            raise ValueError("invalid model base URL")
        parsed.port  # Validate the optional port.
        path = parsed.path.rstrip("/")
        if path.endswith("/chat/completions"):
            value = value.rstrip("/").removesuffix("/chat/completions")
        return value.rstrip("/")

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ValueError, ZoneInfoNotFoundError) as exc:
            raise ValueError("invalid business timezone") from exc
        return value


class Filter(StrictModel):
    field: ShortText
    operator: Literal["=", "!=", ">", ">=", "<", "<=", "IN", "NOT_IN", "IS_NULL", "IS_NOT_NULL"]
    value: Scalar | list[Scalar] | None = None

    @model_validator(mode="after")
    def validate_value(self):
        match self.operator:
            case "IN" | "NOT_IN":
                if not isinstance(self.value, list) or not 1 <= len(self.value) <= 50:
                    raise ValueError("invalid list filter")
            case "IS_NULL" | "IS_NOT_NULL":
                if self.value is not None:
                    raise ValueError("null predicate forbids a value")
            case _:
                if self.value is None or isinstance(self.value, list):
                    raise ValueError("comparison requires a scalar")
        values = self.value if isinstance(self.value, list) else [self.value]
        if any(isinstance(item, str) and len(item) > 500 for item in values):
            raise ValueError("filter value is too long")
        return self


class QueryFields(StrictModel):
    source_id: ObjectId | None = None
    metric_id: ObjectId | None = None
    dimensions: list[ShortText] = Field(default_factory=list, max_length=8)
    filters: list[Filter] = Field(default_factory=list, max_length=10)
    date_from: date | None = None
    date_to: date | None = None
    grain: Grain | None = None

    @model_validator(mode="after")
    def validate_dates(self):
        if self.date_from is not None and self.date_to is not None and self.date_from >= self.date_to:
            raise ValueError("date_to must follow date_from")
        if len(set(self.dimensions)) != len(self.dimensions):
            raise ValueError("dimensions must be unique")
        return self


class ConversationContext(QueryFields):
    question: Question
    pending_clarification: Question | None = None
    missing: list[ShortText] = Field(default_factory=list, max_length=10)


class WorkflowRequest(StrictModel):
    request_id: ShortText
    deadline: AwareDatetime
    question: Question
    context: ConversationContext | None = None
    tool_token: SecretStr = Field(min_length=1, max_length=8192)
    model: ModelConfig


class Intent(QueryFields):
    action: Literal["query", "clarify"]
    follow_up: bool = False
    clarification: Question | None = None
    missing: list[ShortText] = Field(default_factory=list, max_length=10)


class QueryCommand(QueryFields):
    request_id: ShortText
    source_id: ObjectId
    metric_id: ObjectId

    @model_validator(mode="after")
    def validate_period(self):
        if (self.date_from is None) != (self.date_to is None):
            raise ValueError("both date boundaries are required")
        return self


class Column(BaseModel):
    name: str
    type: str = ""
    description: str | None = None


class Table(BaseModel):
    id: ObjectId
    schema_name: str | None = Field(default=None, alias="schema")
    name: str
    description: str | None = None
    columns: list[Column] = Field(default_factory=list)


class Source(BaseModel):
    id: ObjectId
    name: str
    dialect: str = "DORIS"
    tables: list[Table] = Field(default_factory=list)
    relations: list[dict[str, Any]] = Field(default_factory=list)


class Metadata(BaseModel):
    sources: list[Source]


class Metric(BaseModel):
    id: ObjectId
    source_id: ObjectId
    name: str
    description: str | None = None
    synonyms: list[str] = Field(default_factory=list)
    dimensions: list[str] = Field(default_factory=list)
    time_field: str | None = None
    timezone: str | None = None
    grain: Grain | None = None
    unit: str | None = None


class Metrics(BaseModel):
    metrics: list[Metric]


class QueryResult(BaseModel):
    status: Literal["SUCCESS", "NO_DATA", "QUERY_ERROR", "TIMEOUT", "DENIED", "NO_PUBLISHED"]
    columns: list[Column] = Field(default_factory=list)
    rows: list[list[Any]] = Field(default_factory=list, max_length=10001)
    row_count: int = Field(default=0, ge=0)
    truncated: bool = False
    sql: str | None = None
    metric_notes: list[str] = Field(default_factory=list)
    time_range: str | None = None
    freshness: str | None = None
    dataset_id: ObjectId | None = None
    dataset_version: int | None = None
    metric_id: ObjectId | None = None
    metric_version: int | None = None
    updated_at: AwareDatetime | None = None
    error: str | None = None
    error_code: str | None = None
    repairable: bool = False

    @model_validator(mode="after")
    def validate_rows(self):
        if self.row_count != len(self.rows) or any(len(row) != len(self.columns) for row in self.rows):
            raise ValueError("query result shape is inconsistent")
        return self


class Step(StrictModel):
    node: str
    status: str
    duration_ms: int = Field(ge=0)


class WorkflowResponse(StrictModel):
    request_id: str
    status: Status
    answer: str
    clarification: str | None = None
    result: QueryResult | None = None
    error: str | None = None
    steps: list[Step] = Field(default_factory=list)
    resolved_context: ConversationContext | None = None
