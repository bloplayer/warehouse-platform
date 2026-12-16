import json
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from time import monotonic
from typing import Any, TypedDict
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from langgraph.graph import END, START, StateGraph
from pydantic import ValidationError

from warehouse_ai.clients import JavaTools, OpenAIModel, ServiceFailure, remaining_seconds
from warehouse_ai.contracts import (
    ConversationContext,
    Intent,
    Metadata,
    Metric,
    Metrics,
    QueryCommand,
    QueryFields,
    QueryResult,
    Status,
    Step,
    WorkflowRequest,
    WorkflowResponse,
)
from warehouse_ai.periods import relative_period


@dataclass
class Turn:
    request: WorkflowRequest
    steps: list[Step] = field(default_factory=list)
    metadata: Metadata | None = None
    candidates: list[Metric] = field(default_factory=list)
    relative: tuple[date, date] | None = None
    business_today: date | None = None
    intent: Intent | None = None
    metric: Metric | None = None
    command: QueryCommand | None = None
    result: QueryResult | None = None
    context: ConversationContext | None = None
    clarification: str | None = None
    failure: ServiceFailure | None = None
    answer: str = ""
    model_calls: int = 0
    query_calls: int = 0


class State(TypedDict):
    turn: Turn


TERMINAL_MESSAGES: dict[Status, str] = {
    "SUCCESS": "查询成功。",
    "NO_DATA": "查询成功，所选条件下没有返回记录。",
    "CLARIFY": "请补充查询条件。",
    "NO_PUBLISHED": "当前没有已发布且有权限访问的数据集。请联系管理员。",
    "MODEL_ERROR": "模型暂时不可用，请检查配置或稍后重试。",
    "QUERY_ERROR": "查询失败，请调整条件或联系管理员。",
    "TIMEOUT": "查询超过耗时上限，请缩小查询范围后重试。",
    "DENIED": "您没有访问本次请求涉及数据的权限。",
}


class Workflow:
    MODEL_CALL_LIMIT = 2
    QUERY_CALL_LIMIT = 2

    def __init__(self, tools: JavaTools, model: OpenAIModel):
        self.tools = tools
        self.model = model
        builder = StateGraph(State)
        for name, operation in (
            ("understand", self.understand),
            ("retrieve", self.retrieve),
            ("plan", self.plan),
            ("execute", self.execute),
            ("repair", self.repair),
            ("retry", self.execute),
            ("explain", self.explain),
        ):
            builder.add_node(name, self.record(name, operation))
        builder.add_edge(START, "understand")
        builder.add_conditional_edges("understand", self.route("retrieve"), ["retrieve", "explain"])
        builder.add_conditional_edges("retrieve", self.route("plan"), ["plan", "explain"])
        builder.add_conditional_edges("plan", self.route("execute"), ["execute", "explain"])
        builder.add_conditional_edges("execute", self.after_execution, ["repair", "explain"])
        builder.add_conditional_edges("repair", self.route("retry"), ["retry", "explain"])
        builder.add_edge("retry", "explain")
        builder.add_edge("explain", END)
        self.graph = builder.compile()

    @staticmethod
    def record(name, operation):
        async def run(state: State) -> State:
            turn = state["turn"]
            start = monotonic()
            try:
                if name != "explain":
                    remaining_seconds(turn.request)
                await operation(turn)
            except ServiceFailure as exc:
                turn.failure = exc
            finally:
                status = turn.failure.status if turn.failure else "CLARIFY" if turn.clarification else "OK"
                if name in {"execute", "retry"} and turn.result and not turn.failure:
                    status = turn.result.status
                turn.steps.append(Step(node=name, status=status, duration_ms=int((monotonic() - start) * 1000)))
            return {"turn": turn}
        return run

    @staticmethod
    def route(target):
        def choose(state: State):
            turn = state["turn"]
            return "explain" if turn.failure or turn.clarification else target
        return choose

    @staticmethod
    def after_execution(state: State):
        turn = state["turn"]
        result = turn.result
        if (
            not turn.failure and result and result.status == "QUERY_ERROR"
            and result.repairable and result.error_code in {"SYNTAX_ERROR", "DIALECT_ERROR"}
        ):
            return "repair"
        return "explain"

    async def run(self, turn: Turn) -> WorkflowResponse:
        await self.graph.ainvoke({"turn": turn}, config={"recursion_limit": 12})
        return self.response(turn)

    @staticmethod
    def response(turn: Turn) -> WorkflowResponse:
        if turn.failure:
            status = turn.failure.status
        elif turn.clarification:
            status = "CLARIFY"
        elif turn.result:
            status = turn.result.status
        else:
            status = "QUERY_ERROR"
        return WorkflowResponse(
            request_id=turn.request.request_id,
            status=status,
            answer=turn.answer or (turn.failure.message if turn.failure else TERMINAL_MESSAGES[status]),
            clarification=turn.clarification,
            error=turn.failure.message if turn.failure and status != "NO_PUBLISHED" else None,
            steps=turn.steps,
            result=turn.result if status in {"SUCCESS", "NO_DATA"} else None,
            resolved_context=turn.context if status != "DENIED" else None,
        )

    async def understand(self, turn: Turn):
        turn.business_today = datetime.now(ZoneInfo(turn.request.model.timezone)).date()
        turn.relative = relative_period(turn.request.question, turn.business_today)

    async def retrieve(self, turn: Turn):
        request = turn.request
        # Java returns only currently published and authorized definitions. Filter and rank again locally.
        turn.metadata = await self.tools.call(request, "metadata", {}, Metadata)
        if not turn.metadata.sources:
            raise ServiceFailure("NO_PUBLISHED", TERMINAL_MESSAGES["NO_PUBLISHED"])
        response = await self.tools.call(request, "metrics", {}, Metrics)
        visible_sources = {source.id for source in turn.metadata.sources}
        previous = request.context

        def rank(metric: Metric):
            question = request.question.casefold()
            exact = max((len(name) for name in [metric.name, *metric.synonyms] if name and name.casefold() in question), default=0)
            previous_metric = previous is not None and previous.metric_id == metric.id
            comparable = {character for character in question if character.isalnum()}
            description_score = len(comparable.intersection((metric.description or "").casefold()))
            return exact, previous_metric, description_score

        turn.candidates = sorted(
            (item for item in response.metrics if item.source_id in visible_sources), key=rank, reverse=True
        )[:32]
        if not turn.candidates:
            self.clarify(turn, "当前数据集没有可供问数的指标。请确认要使用的业务口径。", ["metric_id"])

    def model_evidence(self, turn: Turn) -> dict[str, Any]:
        request = turn.request
        metric_payload = []
        for item in turn.candidates:
            definition = {
                "id": item.id, "source_id": item.source_id, "name": item.name[:120],
                "description": (item.description or "")[:280], "synonyms": item.synonyms[:8],
                "dimensions": item.dimensions[:40], "time_field": item.time_field, "unit": item.unit,
                "timezone": item.timezone or request.model.timezone, "default_grain": item.grain,
            }
            calendar_day = datetime.now(self.metric_zone(turn, item)).date()
            if calendar_day != turn.business_today:
                definition["business_today"] = calendar_day.isoformat()
            if len(json.dumps([*metric_payload, definition], ensure_ascii=False).encode("utf-8")) > 18000:
                break
            metric_payload.append(definition)
        source_ids = {item["source_id"] for item in metric_payload}
        assert turn.business_today is not None
        return {
            "question": request.question,
            "business_today": turn.business_today.isoformat(),
            "resolved_relative_period": [day.isoformat() for day in turn.relative] if turn.relative else None,
            "previous_conditions": request.context.model_dump(mode="json") if request.context else None,
            "sources": [
                {"id": item.id, "name": item.name[:120], "dialect": item.dialect[:20]}
                for item in (turn.metadata.sources if turn.metadata else [])
                if item.id in source_ids
            ],
            "metrics": metric_payload,
        }

    @staticmethod
    def metric_zone(turn: Turn, metric: Metric) -> ZoneInfo:
        try:
            return ZoneInfo(metric.timezone or turn.request.model.timezone)
        except (ValueError, ZoneInfoNotFoundError):
            return ZoneInfo(turn.request.model.timezone)

    async def choose(self, turn: Turn, evidence: dict[str, Any]) -> Intent:
        if turn.model_calls >= self.MODEL_CALL_LIMIT:
            raise ServiceFailure("MODEL_ERROR", "已用尽本次问数的模型调用次数。")
        turn.model_calls += 1
        return await self.model.choose(turn.request, evidence)

    @staticmethod
    def conditions(turn: Turn, intent: Intent | None) -> dict[str, Any]:
        fields = set(QueryFields.model_fields)
        previous = turn.request.context
        use_previous = previous and (intent is None or intent.follow_up)
        values = previous.model_dump(include=fields) if use_previous else {}
        if intent:
            supplied = intent.model_dump(include=fields, exclude_unset=True)
            if supplied.get("metric_id") and values.get("metric_id") not in {None, supplied["metric_id"]}:
                values = {key: value for key, value in values.items() if key in {"date_from", "date_to", "grain"}}
            values.update(supplied)
        if turn.relative:
            values["date_from"], values["date_to"] = turn.relative
        return values

    @staticmethod
    def context_question(turn: Turn) -> str:
        previous = turn.request.context
        if previous and (previous.pending_clarification or (turn.intent and turn.intent.follow_up)):
            return f"{previous.question[:1200]}；补充：{turn.request.question[:790]}"
        return turn.request.question

    def clarify(self, turn: Turn, question: str, missing: list[str]):
        values = self.conditions(turn, turn.intent)
        if values.get("metric_id") not in {item.id for item in turn.candidates}:
            values.pop("metric_id", None)
        if turn.metadata and values.get("source_id") not in {item.id for item in turn.metadata.sources}:
            values.pop("source_id", None)
        turn.clarification = question
        try:
            turn.context = ConversationContext(
                question=self.context_question(turn), pending_clarification=question, missing=missing, **values
            )
        except ValidationError:
            turn.context = ConversationContext(
                question=self.context_question(turn), pending_clarification=question, missing=missing
            )

    async def plan(self, turn: Turn):
        turn.intent = await self.choose(turn, self.model_evidence(turn))
        self.accept_intent(turn, turn.intent)

    def accept_intent(self, turn: Turn, intent: Intent):
        if intent.action == "clarify":
            self.clarify(turn, intent.clarification or "请确认指标、时间范围以及分组方式。", intent.missing)
            return
        values = self.conditions(turn, intent)
        metric = next((item for item in turn.candidates if item.id == values.get("metric_id")), None)
        if not metric or (values.get("source_id") and values["source_id"] != metric.source_id):
            self.clarify(turn, "请明确要查询的已发布指标和数据集。", ["metric_id"])
            return
        if self.ambiguous_name(turn, metric):
            self.clarify(turn, "找到多个同名或同义的指标，请补充数据集名称或指标口径。", ["source_id", "metric_id"])
            if turn.context:
                turn.context = turn.context.model_copy(update={"metric_id": None, "source_id": None})
            return
        named = self.named_sources(turn, turn.request.question)
        if len(named) == 1 and metric.source_id not in named:
            self.clarify(turn, "所选指标与问题中的数据集不一致，请确认要查询的指标。", ["metric_id"])
            return
        values["source_id"] = metric.source_id
        if turn.relative:
            today = datetime.now(self.metric_zone(turn, metric)).date()
            resolved = relative_period(turn.request.question, today)
            if resolved:
                values["date_from"], values["date_to"] = resolved
        if set(values.get("dimensions", [])) - set(metric.dimensions) or any(
            item["field"] not in metric.dimensions for item in values.get("filters", [])
        ):
            self.clarify(turn, "所选指标不支持这些分组或筛选字段，请确认可用维度。", ["dimensions", "filters"])
            return
        wants_time = bool(values.get("date_from") or values.get("date_to") or values.get("grain"))
        if wants_time and not metric.time_field:
            self.clarify(turn, "所选指标没有已确认的时间字段，请选择支持时间分析的指标。", ["metric_id"])
            return
        if values.get("grain") and not values.get("date_from"):
            self.clarify(turn, "请补充要分析的时间范围。", ["date_from", "date_to"])
            return
        try:
            turn.command = QueryCommand(request_id=turn.request.request_id, **values)
        except ValidationError:
            self.clarify(turn, "请给出完整的起止日期，并确认指标及筛选条件。", ["date_from", "date_to"])
            return
        turn.metric = metric
        turn.context = ConversationContext(question=self.context_question(turn), **values)

    @staticmethod
    def named_sources(turn: Turn, text: str) -> set[str]:
        normalized = text.casefold()
        return {
            item.id for item in (turn.metadata.sources if turn.metadata else [])
            if item.name.strip() and item.name.casefold() in normalized
        }

    @classmethod
    def ambiguous_name(cls, turn: Turn, selected: Metric) -> bool:
        normalized = turn.request.question.casefold()
        selected_terms = {name.casefold() for name in [selected.name, *selected.synonyms] if name}
        if not any(term in normalized for term in selected_terms):
            return False
        named_sources = cls.named_sources(turn, turn.request.question)
        return any(
            other.id != selected.id and (len(named_sources) != 1 or other.source_id in named_sources) and any(
                term.casefold() in selected_terms and term.casefold() in normalized
                for term in [other.name, *other.synonyms] if term
            )
            for other in turn.candidates
        )

    async def execute(self, turn: Turn):
        if not turn.command or turn.query_calls >= self.QUERY_CALL_LIMIT:
            raise ServiceFailure("QUERY_ERROR", "未能生成有效查询计划或超过查询次数。")
        turn.query_calls += 1
        result = await self.tools.call(turn.request, "query", turn.command.model_dump(mode="json"), QueryResult)
        if (
            result.dataset_id is not None and result.dataset_id != turn.command.source_id
            or result.metric_id is not None and result.metric_id != turn.command.metric_id
        ):
            raise ServiceFailure("DENIED", "返回结果与已授权的查询对象不一致。")
        turn.result = result

    async def repair(self, turn: Turn):
        assert turn.command is not None and turn.result is not None
        original = turn.command
        evidence = self.model_evidence(turn)
        evidence["retry"] = {
            "reason": turn.result.error_code,
            "original_plan": original.model_dump(mode="json", exclude={"request_id"}),
        }
        updated = await self.choose(turn, evidence)
        if updated.action != "query":
            self.clarify(turn, updated.clarification or "请确认原查询的统计条件。", updated.missing)
            return
        self.accept_intent(turn, updated)
        if not turn.clarification and turn.command != original:
            turn.command = original
            raise ServiceFailure("QUERY_ERROR", "重试计划改变了原查询的业务条件。请检查条件后重试。")

    async def explain(self, turn: Turn):
        if turn.failure:
            turn.answer = turn.failure.message
            return
        if turn.clarification:
            turn.answer = turn.clarification
            return
        result = turn.result
        if not result:
            turn.answer = TERMINAL_MESSAGES["QUERY_ERROR"]
            return
        if result.status not in {"SUCCESS", "NO_DATA"}:
            turn.answer = TERMINAL_MESSAGES[result.status]
            return
        metric = turn.metric
        assert metric is not None and turn.command is not None
        facts = [f"查询指标为「{metric.name}」。"]
        if result.time_range:
            facts.append(f"统计时间范围为 {result.time_range}。")
        elif turn.command.date_from and turn.command.date_to:
            facts.append(f"统计时间范围为 {turn.command.date_from} 至 {turn.command.date_to}（不含结束日）。")
        grain = turn.command.grain or metric.grain
        if grain:
            grains = {"day": "日", "week": "周", "month": "月", "quarter": "季度", "year": "年"}
            facts.append(f"结果按{grains[grain]}统计。")
        if metric.unit:
            facts.append(f"指标单位为 {metric.unit}。")
        if metric.description:
            facts.append(f"指标口径为 {metric.description}。")
        if result.freshness:
            facts.append(f"数据新鲜度为 {result.freshness}。")
        elif result.updated_at:
            local = result.updated_at.astimezone(ZoneInfo(turn.request.model.timezone))
            facts.append(f"数据更新时间为 {local.isoformat(timespec='seconds')}。")
        if result.truncated:
            facts.append(f"结果保留了前 {result.row_count} 行，已截断。请缩小范围后查看全量统计。")
        elif result.status == "NO_DATA" or result.row_count == 0:
            facts.append("所选条件下没有返回记录。")
        elif result.row_count == 1 and not turn.command.dimensions and (
            len(result.columns) == 1 or len(result.columns) == 2 and grain and result.columns[-1].name == "metric_value"
        ):
            raw = result.rows[0][-1]
            value = numeric_value(raw)
            if value is not None:
                period = str(result.rows[0][0])[:10] if len(result.columns) == 2 else None
                facts.append(f"{period} 的结果为 {value}{metric.unit or ''}。" if period else f"结果为 {value}{metric.unit or ''}。")
            elif raw is None:
                facts.append("数据库返回空值，当前条件下没有可统计的指标值。")
            else:
                facts.append("返回 1 行，指标值见结果表。")
        else:
            facts.append(f"查询返回 {result.row_count} 行，分组结果见结果表。")
            if grain and not turn.command.dimensions:
                comparison = compare_periods(result, metric.unit or "")
                if comparison:
                    facts.append(comparison)
        turn.answer = "".join(facts)


def numeric_value(value: object) -> str | None:
    if type(value) not in {int, float, str} or len(str(value)) > 70:
        return None
    try:
        number = Decimal(str(value))
        return str(value) if number.is_finite() else None
    except InvalidOperation:
        return None


def compare_periods(result: QueryResult, unit: str) -> str | None:
    if len(result.columns) != 2 or len(result.rows) < 2:
        return None
    points = []
    for period, raw in result.rows:
        value = numeric_value(raw)
        if not isinstance(period, str) or value is None:
            return None
        try:
            key = date.fromisoformat(period[:10])
        except ValueError:
            return None
        points.append((key, Decimal(value), value))
    if len({period for period, _, _ in points}) != len(points):
        return None
    start, start_value, start_text = min(points)
    end, end_value, end_text = max(points)
    comparison = "期末值较期初上升" if end_value > start_value else "期末值较期初下降" if end_value < start_value else "期末值与期初持平"
    return f"按首末两个已返回周期比较，{start}为 {start_text}{unit}，{end}为 {end_text}{unit}，{comparison}。"
