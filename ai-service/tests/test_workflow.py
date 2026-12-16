import asyncio
import json
from datetime import UTC, date, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient

from warehouse_ai.app import Settings, create_app
from warehouse_ai.clients import JavaTools, OpenAIModel
from warehouse_ai.contracts import Intent, QueryCommand
from warehouse_ai.periods import relative_period

SERVICE_KEY = "test-service-key-not-for-deployment-012345"
TOOL_TOKEN = "temporary-token-only-for-request"
MODEL_KEY = "key-only-for-model-endpoint"
HEADERS = {"Authorization": f"Bearer {SERVICE_KEY}"}
MODEL = {"base_url": "http://model.example/v1/chat/completions", "model": "stub", "api_key": MODEL_KEY, "timeout_ms": 3000}
SOURCE = {"id": 1, "name": "仓库 B", "dialect": "DORIS", "tables": []}
METRIC = {
    "id": 2, "source_id": 1, "name": "测试计数", "synonyms": ["测试总计"], "description": "有效项计数",
    "dimensions": ["region"], "time_field": "business_date", "unit": "条",
}
RESULT = {
    "status": "SUCCESS", "rows": [[0]], "row_count": 1, "truncated": False,
    "columns": [{"name": "value", "type": "BIGINT"}], "sql": "SELECT COUNT(*) FROM approved_dataset",
    "dataset_id": "1", "dataset_version": 1, "metric_id": "2", "metric_version": 3,
    "updated_at": "2026-08-02T09:00:00Z", "metric_notes": ["已确认口径"],
}


def request(question="测试计数是多少？", **overrides):
    return {
        "request_id": "test-req-001",
        "deadline": (datetime.now(UTC) + timedelta(seconds=10)).isoformat(),
        "question": question,
        "tool_token": TOOL_TOKEN,
        "model": MODEL,
        **overrides,
    }


class Harness:
    def __init__(self):
        self.sources = [SOURCE]
        self.metrics = [METRIC]
        self.tool_requests = []
        self.model_requests = []
        self.choices = []
        self.query_responses = []
        self.model_status = 200
        self.model_failure_detail = "unauthorized key " + MODEL_KEY
        self.tool_client = httpx.AsyncClient(base_url="http://java.example:8080", transport=httpx.MockTransport(self.java))
        self.model = OpenAIModel(frozenset({"model.example"}), transport=httpx.MockTransport(self.openai))
        self.app = create_app(Settings(SERVICE_KEY, "http://java.example:8080", frozenset()),
                              JavaTools(self.tool_client, SERVICE_KEY), self.model)

    def java(self, request):
        assert request.headers["authorization"] == "Bearer " + TOOL_TOKEN
        assert request.headers["x-service-key"] == SERVICE_KEY
        assert MODEL_KEY.encode() not in request.content
        body = json.loads(request.content)
        assert body["request_id"] == "test-req-001"
        self.tool_requests.append((request.url.path, body))
        if request.url.path == "/internal/tools/metadata":
            return httpx.Response(200, json={"sources": self.sources})
        if request.url.path == "/internal/tools/metrics":
            return httpx.Response(200, json={"metrics": self.metrics})
        assert request.url.path == "/internal/tools/query"
        QueryCommand.model_validate(body)
        status, output = self.query_responses.pop(0) if self.query_responses else (200, RESULT)
        return httpx.Response(status, json=output)

    def openai(self, request):
        assert request.url.path == "/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer " + MODEL_KEY
        assert MODEL_KEY.encode() not in request.content
        assert TOOL_TOKEN.encode() not in request.content
        assert SERVICE_KEY.encode() not in request.content
        body = json.loads(request.content)
        assert body["response_format"] == {"type": "json_object"}
        self.model_requests.append(body)
        if self.model_status != 200:
            return httpx.Response(self.model_status, json={"error": {"message": self.model_failure_detail}})
        selected = self.choices.pop(0) if self.choices else {"action": "query", "source_id": "1", "metric_id": "2"}
        return httpx.Response(200, json={
            "id": "chat-1", "object": "chat.completion", "created": 1, "model": "stub",
            "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": json.dumps(selected)}}],
        })

    def workflow(self, body):
        with TestClient(self.app) as client:
            response = client.post("/internal/workflow", json=body, headers=HEADERS)
        assert response.status_code == 200, response.text
        return response.json()


def test_sdk_and_java_contract_are_used_through_http():
    harness = Harness()
    output = harness.workflow(request())
    assert output["status"] == "SUCCESS"
    assert "结果为 0条" in output["answer"]
    assert "有效项计数" in output["answer"] and "数据更新时间" in output["answer"]
    assert output["result"]["metric_version"] == 3
    assert output["resolved_context"]["metric_id"] == "2"
    assert [step["node"] for step in output["steps"]] == ["understand", "retrieve", "plan", "execute", "explain"]
    assert [part[0] for part in harness.tool_requests] == [
        "/internal/tools/metadata", "/internal/tools/metrics", "/internal/tools/query",
    ]
    assert "COUNT(*)" not in str(harness.model_requests)


def test_authentication_and_safe_validation_error():
    harness = Harness()
    with TestClient(harness.app) as client:
        assert client.get("/health").json() == {"status": "ok"}
        assert client.post("/internal/workflow", json=request()).status_code == 401
        bad = request(model={**MODEL, "base_url": "https://invalid-user:secret@model.example/v1"})
        response = client.post("/internal/workflow", headers=HEADERS, json=bad)
        assert response.status_code == 422
        assert "secret" not in response.text and MODEL_KEY not in response.text
        excess = client.post("/internal/workflow", headers=HEADERS, json=request(question="过" * 12000))
        assert excess.status_code == 413


def test_real_adapter_connection_probe_and_host_policy():
    harness = Harness()
    harness.choices = [{"ok": True}]
    with TestClient(harness.app) as client:
        good = client.post("/internal/model/test", json=MODEL, headers=HEADERS)
        denied = client.post("/internal/model/test", json={**MODEL, "base_url": "http://other.example/v1"}, headers=HEADERS)
    assert good.json()["status"] == "SUCCESS"
    assert denied.json()["status"] == "DENIED"
    assert len(harness.model_requests) == 1


def test_unpublished_catalog_has_no_model_call():
    harness = Harness()
    harness.sources = []
    output = harness.workflow(request())
    assert output["status"] == "NO_PUBLISHED"
    assert not harness.model_requests


def test_unknown_metric_and_exact_homonyms_clarify():
    harness = Harness()
    harness.metrics = [METRIC, {**METRIC, "id": 3}]
    output = harness.workflow(request())
    assert output["status"] == "CLARIFY"
    assert output["resolved_context"]["metric_id"] is None
    assert len(harness.tool_requests) == 2
    harness.metrics = [METRIC]
    harness.choices = [{"action": "query", "source_id": "1", "metric_id": "900"}]
    output = harness.workflow(request())
    assert output["status"] == "CLARIFY"
    assert output["resolved_context"]["metric_id"] is None


def test_clarification_then_follow_up_inherits_other_fields_and_resolves_dates():
    first = Harness()
    first.choices = [{"action": "clarify", "metric_id": "2", "source_id": "1", "dimensions": ["region"],
                      "grain": "day", "missing": ["date_from", "date_to"], "clarification": "请问什么时间？"}]
    clarified = first.workflow(request("按地区和天查询测试计数"))
    assert clarified["status"] == "CLARIFY"
    assert clarified["clarification"] == "请问什么时间？"
    second = Harness()
    second.choices = [{"action": "query", "follow_up": True}]
    output = second.workflow(request("上周", context=clarified["resolved_context"]))
    assert output["status"] == "SUCCESS"
    plan = second.tool_requests[-1][1]
    assert plan["metric_id"] == "2" and plan["dimensions"] == ["region"] and plan["grain"] == "day"
    assert date.fromisoformat(plan["date_to"]) - date.fromisoformat(plan["date_from"]) == timedelta(days=7)


def test_relative_day_uses_metric_timezone(monkeypatch):
    class FixedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 2, 2, tzinfo=UTC).astimezone(tz)

    import warehouse_ai.workflow

    monkeypatch.setattr(warehouse_ai.workflow, "datetime", FixedTime)
    harness = Harness()
    harness.metrics = [{**METRIC, "timezone": "America/Los_Angeles", "grain": "day"}]
    output = harness.workflow(request("请查询昨天的测试计数"))
    assert output["status"] == "SUCCESS" and "按日统计" in output["answer"]
    command = harness.tool_requests[-1][1]
    assert command["date_from"] == "2025-12-31" and command["date_to"] == "2026-01-01"


def test_no_data_truncation_and_model_failure_have_separate_states():
    harness = Harness()
    harness.query_responses = [(200, {**RESULT, "status": "NO_DATA", "rows": [], "row_count": 0})]
    empty = harness.workflow(request())
    assert empty["status"] == "NO_DATA" and "没有返回记录" in empty["answer"]
    harness.query_responses = [(200, {**RESULT, "truncated": True, "rows": [[99999]]})]
    truncated = harness.workflow(request())
    assert "已截断" in truncated["answer"] and "99999" not in truncated["answer"]
    harness.model_status = 401
    failed = harness.workflow(request())
    assert failed["status"] == "MODEL_ERROR" and MODEL_KEY not in str(failed)


def test_repair_attempt_is_once_and_permission_denial_never_retries():
    harness = Harness()
    harness.query_responses = [(200, {"status": "QUERY_ERROR", "repairable": True, "error_code": "DIALECT_ERROR"})]
    assert harness.workflow(request())["status"] == "SUCCESS"
    assert len(harness.model_requests) == 2
    assert len([path for path, _ in harness.tool_requests if path.endswith("/query")]) == 2
    denied = Harness()
    denied.query_responses = [(403, {"message": "sensitive details"})]
    output = denied.workflow(request())
    assert output["status"] == "DENIED" and "sensitive details" not in str(output)
    assert len(denied.model_requests) == 1
    assert output["resolved_context"] is None


def test_query_tool_result_for_different_dataset_is_rejected():
    harness = Harness()
    harness.query_responses = [(200, {**RESULT, "dataset_id": "500", "rows": [[99999]]})]
    output = harness.workflow(request())
    assert output["status"] == "DENIED"
    assert output["result"] is None and "99999" not in str(output)


def test_timeout_cancels_model_work():
    class SlowModel:
        cancelled = False

        async def choose(self, _request, _evidence):
            try:
                await asyncio.sleep(10)
            finally:
                self.cancelled = True

    harness = Harness()
    slow = SlowModel()
    harness.app = create_app(Settings(SERVICE_KEY, "http://java.example:8080", frozenset(), timeout_seconds=1),
                             JavaTools(harness.tool_client, SERVICE_KEY), slow)
    output = harness.workflow(request())
    assert output["status"] == "TIMEOUT"
    assert slow.cancelled
    assert len(harness.tool_requests) == 2


@pytest.mark.parametrize(("question", "today", "expected"), [
    ("上月测试", date(2026, 1, 6), (date(2025, 12, 1), date(2026, 1, 1))),
    ("最近三天测试", date(2026, 1, 1), (date(2025, 12, 30), date(2026, 1, 2))),
    ("上季度测试", date(2026, 1, 1), (date(2025, 10, 1), date(2026, 1, 1))),
    ("截至昨天", date(2026, 1, 1), None),
    ("昨天和今天", date(2026, 1, 1), None),
])
def test_relative_to_business_calendar(question, today, expected):
    assert relative_period(question, today) == expected


def test_model_plan_cannot_add_sql_or_invalid_filters():
    with pytest.raises(ValueError):
        Intent.model_validate({"action": "query", "sql": "SELECT 1"})
    with pytest.raises(ValueError):
        Intent.model_validate({"action": "query", "filters": [{"field": "x", "operator": "IN", "value": "a"}]})
