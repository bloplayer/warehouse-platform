"""Run explicit warehouse acceptance scenarios via the public Java API."""

import argparse
import csv
import io
import os
import secrets
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

import httpx


@dataclass(frozen=True)
class Fixture:
    file: str | None
    fields: dict[str, str]
    key: str
    date: str
    dimension: str
    value: str
    condition: str | None
    accepted: str | None
    aggregation: str
    label: str
    alias: str
    unit: str
    expected: Decimal
    source: dict | None = None
    table: str | None = None
    date_range: tuple[str, str] | None = None
    groups: dict[str, Decimal] | None = None
    grain: str = "day"
    size: int = 3


FIXTURES = (
    Fixture(
        "workflow_counts.csv",
        {"case_key": "STRING", "processed_on": "DATE", "queue_code": "STRING", "handled_units": "BIGINT", "record_state": "STRING"},
        "case_key", "processed_on", "queue_code", "handled_units", "record_state", "accepted",
        "SUM", "验收有效处理量", "验收处理总量", "件", Decimal(20),
    ),
    Fixture(
        "signal_readings.csv",
        {"observation_id": "BIGINT", "reading_day": "DATE", "site_id": "STRING", "signal_level": "DECIMAL(18,2)", "validation_code": "STRING"},
        "observation_id", "reading_day", "site_id", "signal_level", "validation_code", "verified",
        "AVG", "验收有效信号均值", "验收信号平均值", "分", Decimal(13),
    ),
)

JDBC_PASSWORD = "only-isolated-test-password"
JDBC_FIXTURES = (
    Fixture(
        None,
        {"sample_id": "BIGINT", "measured_at": "TIMESTAMP", "lab_code": "STRING", "amount": "DECIMAL(12,2)", "updated_at": "TIMESTAMP"},
        "sample_id", "measured_at", "lab_code", "amount", None, None,
        "SUM", "验收采样量", "验收样本合计", "份", Decimal("35.75"),
        {"kind": "MYSQL", "host": "fixture-mysql", "port": 3306, "database": "fixture_observations",
         "username": "fixture_reader", "password": JDBC_PASSWORD},
        "fixture_observations.sample_record", ("2025-06-01", "2025-07-01"),
        {"L1": Decimal("27.50"), "L2": Decimal("8.25")}, "month", 6,
    ),
    Fixture(
        None,
        {"ref": "BIGINT", "event_day": "DATE", "site_name": "STRING", "visitors": "INT", "changed_on": "TIMESTAMP"},
        "ref", "event_day", "site_name", "visitors", None, None,
        "SUM", "验收访客数量", "验收来访人数", "人", Decimal(37),
        {"kind": "POSTGRESQL", "host": "fixture-postgres", "port": 5432, "database": "fixture_access",
         "schema": "conservation", "username": "fixture_reader", "password": JDBC_PASSWORD},
        "conservation.reservation", ("2025-06-01", "2025-07-01"),
        {"北坡": Decimal(30), "谷地": Decimal(7)}, "month", 5,
    ),
)


class AcceptanceFailure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise AcceptanceFailure(message)


def environment(name, default=None):
    result = os.getenv(name, default)
    require(bool(result), f"缺少环境变量 {name}")
    return result


class Platform:
    def __init__(self, base):
        self.http = httpx.Client(base_url=base, trust_env=False, timeout=70, follow_redirects=False)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.http.close()

    def call(self, method, path, body=None, files=None, expected=200, raw=False):
        headers = {}
        if method in {"POST", "PUT", "PATCH", "DELETE"}:
            csrf = self.http.get("/api/auth/csrf")
            require(csrf.is_success, f"读取 CSRF 失败 HTTP {csrf.status_code}")
            token = csrf.json()
            headers[token["headerName"]] = token["token"]
        result = self.http.request(method, path, headers=headers, json=body, files=files)
        choices = {expected} if type(expected) is int else set(expected)
        if result.status_code not in choices:
            try:
                error = result.json()
                code = error.get("code", "") if isinstance(error, dict) else ""
                message = error.get("message", "") if isinstance(error, dict) else ""
            except ValueError:
                code, message = "", ""
            raise AcceptanceFailure(f"{method} {path} 返回 HTTP {result.status_code} {code} {message}")
        if raw or result.status_code in {204, 401, 403, 404}:
            return result
        return result.json()

    def login(self, username, password):
        return self.call("POST", "/api/auth/login", {"username": username, "password": password})

    def wait(self, path, pending, seconds):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            value = self.call("GET", path)
            if value["status"] not in pending:
                return value
            time.sleep(1)
        raise AcceptanceFailure(f"等待 {path} 超时")

    def ask(self, session_id, text):
        ret = self.call("POST", f"/api/sessions/{session_id}/turns", {"question": text, "submissionKey": str(uuid.uuid4())}, expected=202)
        return self.wait(f"/api/turns/{ret['id']}", {"RUNNING", "QUEUED"}, 65)


def configure_model(platform, mode):
    if mode == "stub":
        base = environment("WAREHOUSE_TEST_MODEL_URL", "http://model-stub:8016/v1")
        model = "acceptance-stub"
        key = environment("WAREHOUSE_TEST_MODEL_KEY", "warehouse-test-model-key")
    else:
        base = environment("WAREHOUSE_REAL_MODEL_URL")
        model = environment("WAREHOUSE_REAL_MODEL_NAME")
        key = environment("WAREHOUSE_REAL_MODEL_API_KEY")
    setting = {"baseUrl": base, "model": model, "apiKey": key, "timeoutMs": 15000, "timezone": "Asia/Shanghai"}
    tested = platform.call("POST", "/api/admin/model/test", setting)
    require(tested["status"] == "SUCCESS", f"模型连接探测失败 {tested['status']}")
    saved = platform.call("PUT", "/api/admin/model", setting)
    require(key not in str(saved), "模型配置 API 响应包含密钥")


def create_fixture(platform, fixture, prefix, run_timeout, exercise_recovery=False, exercise_inputs=False):
    source_config = fixture.source
    if fixture.file:
        with (Path(__file__).parent / "fixtures" / fixture.file).open("rb") as stream:
            file_id = platform.call("POST", "/api/admin/uploads", files={"file": (fixture.file, stream, "text/csv")})["fileId"]
        source_config = {"kind": "CSV", "fileId": file_id}
    require(source_config is not None, "验收样本缺少数据源配置")
    source = platform.call("POST", "/api/admin/sources", {"name": f"数据仓库验收 {prefix}", **source_config})
    platform.call("POST", f"/api/admin/sources/{source['id']}/test", {})
    if fixture.table:
        query = urlencode({"table": fixture.table})
        metadata = platform.call("GET", f"/api/admin/sources/{source['id']}/tables?{query}")
        require({column["name"] for column in metadata["columns"]} == set(fixture.fields), "数据源字段与基准不符")
        require(metadata["primaryKey"] == [fixture.key], "数据源主键与基准不符")
    fields = list(fixture.fields)
    model_ids = []
    input_name = f"{prefix}_ods"
    extras = []
    extra_name = f"{prefix}_calendar"
    if exercise_inputs:
        paired = JDBC_FIXTURES[1]
        second = platform.call("POST", "/api/admin/sources", {"name": extra_name, **paired.source})
        extras.append({"sourceId": second["id"], "inputName": extra_name, "table": paired.table,
                       "schema": [{"name": k, "type": v} for k, v in paired.fields.items()], "primaryKey": [paired.key]})
    previous = input_name
    for layer in ("DWD", "DWS", "ADS"):
        name = f"{prefix}_{layer.lower()}"
        checks = [{"kind": "UNIQUE", "columns": [fixture.key]}, {"kind": "ROW_COUNT", "min": fixture.size, "max": fixture.size}]
        if layer == "ADS":
            checks.append({"kind": "NOT_NULL", "columns": [fixture.date, fixture.value]})
        model_spec = {
            "name": name, "layer": layer, "dependsOn": [previous], "grain": [fixture.key],
            "sql": f"SELECT {', '.join(fields)} FROM {previous}", "quality": checks,
        }
        if exercise_inputs and layer == "DWD":
            model_spec["dependsOn"].append(extra_name)
            model_spec["sql"] = (f"SELECT {', '.join('a.' + name for name in fields)}, b.visitors AS matched_count "
                                 f"FROM {previous} a LEFT JOIN {extra_name} b ON CAST(a.measured_at AS DATE) = b.event_day")
            checks.append({"kind": "AGGREGATE", "column": "matched_count", "operation": "SUM", "min": 140, "max": 140})
        created = platform.call("POST", "/api/admin/models", model_spec)
        model_ids.append(created["id"])
        previous = name
    dataset_name = f"{prefix}_dataset"
    job_spec = {
        "name": f"数仓验收 {prefix}", "sourceId": source["id"], "inputName": input_name, "mode": "FULL",
        "schema": [{"name": name, "type": datatype} for name, datatype in fixture.fields.items()],
        "primaryKey": [fixture.key], "modelIds": model_ids, "dataset": dataset_name, "publicationStep": previous,
    }
    if fixture.table:
        job_spec["table"] = fixture.table
    if exercise_inputs:
        job_spec.update(additionalInputs=extras, mode="INCREMENTAL", cursor={"timestampField": "updated_at", "keyField": fixture.key})
    job = platform.call("POST", "/api/admin/jobs", job_spec)
    run = platform.call("POST", f"/api/admin/jobs/{job['id']}/runs", {})
    print(f"已提交 {source_config['kind']} 仓库任务 {run['id']}。", flush=True)
    outcome = platform.wait(f"/api/admin/runs/{run['id']}", {"QUEUED", "RUNNING"}, run_timeout)
    require(outcome["status"] == "SUCCEEDED", f"仓库任务 {run['id']} 未通过 {outcome['status']}")
    print(f"仓库任务 {run['id']} 已通过质量校验。", flush=True)
    datasets = platform.call("GET", "/api/admin/datasets")
    dataset = next((item for item in datasets if item["name"] == dataset_name), None)
    require(dataset is not None, f"任务 {run['id']} 完成但未发布数据集")
    if exercise_inputs:
        for window, expected_batch in [({"start": "2025-06-22T01:00:00Z", "end": "2025-06-22T01:00:01Z"}, 4), ({}, 0)]:
            queued = platform.call("POST", f"/api/admin/jobs/{job['id']}/runs", window)
            batch = platform.wait(f"/api/admin/runs/{queued['id']}", {"RUNNING", "QUEUED"}, run_timeout)
            require(batch["status"] == "SUCCEEDED", f"补数或增量任务 {queued['id']} 失败")
            lineage = next(item for item in batch["evidence"]["lineage"] if item["object"] == input_name)
            require(lineage["batchRows"] == expected_batch and lineage["rows"] == fixture.size, "补数边界或增量快照重复")
        dataset = next(item for item in platform.call("GET", "/api/admin/datasets") if item["id"] == dataset["id"])
        print("跨库关联聚合基准为 140，补数读取 4 行，随后增量读取 0 行，两次快照均保持 6 行。", flush=True)
    if exercise_recovery:
        ads = f"/api/admin/models/{model_ids[-1]}"
        platform.call("PUT", ads, {**model_spec, "sql": model_spec["sql"] + " WHERE 1=0"})
        failed_run = platform.call("POST", f"/api/admin/jobs/{job['id']}/runs", {})
        failed = platform.wait(f"/api/admin/runs/{failed_run['id']}", {"QUEUED", "RUNNING"}, run_timeout)
        require(failed["status"] == "FAILED", "空 ADS 未触发声明的质量规则")
        current = next(item for item in platform.call("GET", "/api/admin/datasets") if item["id"] == dataset["id"])
        require(current["publishedRevision"] == dataset["publishedRevision"] and current["physicalTable"] == dataset["physicalTable"],
                "失败批次更改了当前 ADS 发布版本")
        platform.call("PUT", ads, model_spec)
        after = platform.call("POST", f"/api/admin/jobs/{job['id']}/runs", {})
        recovered = platform.wait(f"/api/admin/runs/{after['id']}", {"QUEUED", "RUNNING"}, run_timeout)
        require(recovered["status"] == "SUCCEEDED", "修复后的重跑未完成")
        dataset = next(item for item in platform.call("GET", "/api/admin/datasets") if item["id"] == dataset["id"])
        require(dataset["runId"] == after["id"], "成功重跑未切换到幂等快照")
    metric_name = f"{fixture.label} {prefix}"
    alias = f"{fixture.alias} {prefix}"
    metric_spec = {
        "name": metric_name, "datasetId": dataset["id"],
        "description": f"验收统计，仅包含 {fixture.accepted} 状态" if fixture.accepted else "验收统计，使用日历区间过滤",
        "unit": fixture.unit, "synonyms": [alias], "dimensions": [fixture.dimension], "grain": fixture.grain,
        "timeField": fixture.date, "timezone": "UTC" if fixture.date_range else "Asia/Shanghai",
        "aggregation": fixture.aggregation, "field": fixture.value,
    }
    if fixture.condition:
        metric_spec["filters"] = [{"field": fixture.condition, "operator": "EQ", "value": fixture.accepted}]
    metric = platform.call("POST", "/api/admin/metrics", metric_spec)
    if exercise_inputs:
        check = platform.call("POST", f"/api/admin/metrics/{metric['id']}/validate", {
            "query": {"grain": "", "dimensions": []},
            "referenceSql": f"SELECT SUM({fixture.value}) FROM dataset",
            "expectedRows": [[139.25]],
        })
        require(check["matches"] and check["referenceResult"]["status"] == "SUCCESS",
                "参考 SQL、指标与人工基准不一致")
    platform.call("POST", f"/api/admin/metrics/{metric['id']}/publish", {})
    return dataset["id"], alias


def verify_value(turn, expected, fixture=None):
    require(turn["status"] == "SUCCESS", f"问数 {turn['id']} 未成功 {turn['status']}")
    result = turn["result"]
    groups = fixture.groups if fixture else None
    expected_size = len(groups) if groups else 1
    require(not result["truncated"] and result["row_count"] == expected_size and len(result["rows"]) == expected_size, "基准对比需要完整结果")
    fields = {value["name"]: (i, value["type"].upper()) for i, value in enumerate(result["columns"])}
    require("metric_value" in fields, "查询结果缺少指标列")
    column, datatype = fields["metric_value"]
    require(any(token in datatype for token in ("INT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT")), "指标 JDBC 类型与基准不符")
    if fixture:
        require("stat_period" in fields, "缺少时间粒度列")
        _, time_type = fields["stat_period"]
        require("DATE" in time_type or "TIMESTAMP" in time_type, "时间粒度列没有保留日期类型")
        if fixture.date_range:
            require(all(bound in result["time_range"] for bound in fixture.date_range), "实际查询未使用基准日期边界")
    if groups:
        group, dtype = fields.get(fixture.dimension, (None, ""))
        require(group is not None and any(token in dtype for token in ("CHAR", "STRING", "TEXT")), "维度类型与基准不符")
        actual_groups = {str(row[group]): Decimal(str(row[column])) for row in result["rows"]}
        require(actual_groups == groups, f"分组值 {actual_groups} 与人工基准 {groups} 不同")
    found = sum((Decimal(str(row[column])) for row in result["rows"]), start=Decimal(0))
    require(found == expected, f"查询值 {found} 与人工基准 {expected} 不同")
    require("SELECT" in result["sql"] and bool(result["dataset_version"]) and bool(result["metric_version"]), "缺少执行与版本证据")


def verify_isolated_fixtures(admin, user, other, args):
    suffix = uuid.uuid4().hex[:10]
    fixtures = JDBC_FIXTURES if args.fixture_source == "jdbc" else FIXTURES
    published = [create_fixture(admin, fixture, f"e2e{index}_{suffix}", args.run_timeout,
                                exercise_recovery=args.exercise_recovery and index == 0,
                                exercise_inputs=args.exercise_inputs and index == 0)
                 for index, fixture in enumerate(fixtures)]
    ids = [dataset_id for dataset_id, _alias in published]
    username = f"e2e_user_{suffix}"
    password = secrets.token_urlsafe(30)
    account = admin.call("POST", "/api/admin/users", {"username": username, "password": password, "role": "USER"})
    user.login(username, password)
    read_grants = f"/api/admin/users/{account['id']}/grants"
    session = user.call("POST", "/api/sessions", {"title": "仓库基准验收"})["id"]
    if args.model_mode == "stub":
        empty = user.ask(session, published[0][1])
        require(empty["status"] in {"DENIED", "NO_PUBLISHED"}, "未授权状态错误")
    admin.call("PUT", read_grants, {"datasetIds": ids}, expected=(200, 204))
    turn_ids = []
    for index, fixture in enumerate(fixtures):
        label = published[index][1]
        question = f"请查询{label}，统计全部历史范围。"
        if fixture.date_range:
            start, end = fixture.date_range
            question = f"请查询{label}，从 {start}（含）到 {end}（不含），按{fixture.dimension}分组。"
        turn = user.ask(session, question)
        verify_value(turn, fixture.expected, fixture)
        turn_ids.append(turn["id"])
        response = user.call("GET", f"/api/turns/{turn['id']}/csv", raw=True)
        table = list(csv.reader(io.StringIO(response.content.decode("utf-8-sig"))))
        require(len(table) == turn["result"]["row_count"] + 1 and "metric_value" in table[0], "CSV 导出与实际返回不符")
        require(int(turn["result"]["dataset_id"]) == ids[index], "结果来自错误数据集")
        if args.model_mode == "stub":
            continued = user.ask(session, "昨天呢？")
            require(continued["status"] == "NO_DATA", "追问继承条件或无数据识别错误")
            require(str(continued["context"]["metric_id"]) == str(turn["result"]["metric_id"]), "追问换用了其他指标")
    other_password = secrets.token_urlsafe(30)
    other_username = f"e2e_peer_{suffix}"
    peer = admin.call("POST", "/api/admin/users", {"username": other_username, "password": other_password, "role": "USER"})
    other.login(other_username, other_password)
    if args.model_mode == "stub" and args.fixture_source == "jdbc":
        admin.call("PUT", f"/api/admin/users/{peer['id']}/grants",
                   {"datasetIds": [ids[1]]}, expected=(200, 204))
        peer_session = other.call("POST", "/api/sessions", {"title": "并发会话"})["id"]
        isolated = user.call("POST", "/api/sessions", {"title": "澄清与并发验收"})["id"]
        require(user.ask(isolated, "我想看一个指标。")["status"] == "CLARIFY", "缺少指标时未要求澄清")
        with ThreadPoolExecutor(max_workers=2) as executor:
            requests = []
            for index, (client, sid) in enumerate([(user, isolated), (other, peer_session)]):
                fixture = fixtures[index]
                begin, end = fixture.date_range
                question = f"{published[index][1]}，从 {begin}（含）到 {end}（不含），按{fixture.dimension}分组。"
                requests.append(executor.submit(client.ask, sid, question))
            for index, pending in enumerate(requests):
                turn = pending.result()
                verify_value(turn, fixtures[index].expected, fixtures[index])
                require(int(turn["result"]["dataset_id"]) == ids[index], "并发问数返回了另一数据集")
        timed = other.ask(peer_session, f"{published[1][1]}验收超时")
        require(timed["status"] == "TIMEOUT" and "result" not in timed, "Python 模型请求超时未正确回传")
    other.call("GET", f"/api/sessions/{session}/turns", expected=(403, 404))
    other.call("GET", f"/api/turns/{turn_ids[0]}", expected=(403, 404))
    admin.call("PUT", read_grants, {"datasetIds": [ids[1]]}, expected=(200, 204))
    historical = user.call("GET", f"/api/turns/{turn_ids[0]}")
    require(historical["status"] == "DENIED" and "result" not in historical, "撤权后历史仍暴露结果")
    user.call("GET", f"/api/turns/{turn_ids[0]}/csv", expected=(403, 404))
    verify_value(user.call("GET", f"/api/turns/{turn_ids[1]}"), fixtures[1].expected, fixtures[1])
    if args.model_mode == "stub":
        failed = user.ask(session, f"{published[1][1]}验收模型故障")
        require(failed["status"] == "MODEL_ERROR", "模型故障未形成明确终态")
        key = str(uuid.uuid4())
        question = {"question": f"{published[1][1]}验收取消", "submissionKey": key}
        submitted = user.call("POST", f"/api/sessions/{session}/turns", question, expected=202)
        repeated = user.call("POST", f"/api/sessions/{session}/turns", question, expected=202)
        require(submitted["id"] == repeated["id"], "幂等重试创建了多条问数任务")
        cancelled = user.call("POST", f"/api/turns/{submitted['id']}/cancel", {})
        require(cancelled["status"] == "CANCELLED" and "result" not in cancelled, "取消任务未阻止结果发布")
    cases = "两套仓库发布、指标基准、CSV、授权撤销和历史隔离"
    if args.model_mode == "stub":
        cases += "、追问、无数据、模型故障、取消和重复提交"
    print(f"通过{cases}验收。")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--model-mode", choices=["stub", "real"], default="stub")
    parser.add_argument("--seed-fixtures", action="store_true", help="Write fixtures to an isolated acceptance deployment")
    parser.add_argument("--fixture-source", choices=["csv", "jdbc"], default="csv", help="Use CSV uploads or the isolated MySQL and PostgreSQL fixtures")
    parser.add_argument("--question", help="Use an existing deployed metric and this question")
    parser.add_argument("--expected", type=Decimal, help="Manually computed numeric benchmark for --question")
    parser.add_argument("--run-timeout", type=int, default=600)
    parser.add_argument("--exercise-recovery", action="store_true", help="Exercise a failed quality run and restore the published data")
    parser.add_argument("--exercise-inputs", action="store_true", help="Join both JDBC sources and check incremental backfill")
    args = parser.parse_args()
    if args.exercise_inputs and (not args.seed_fixtures or args.fixture_source != "jdbc"):
        parser.error("--exercise-inputs requires --seed-fixtures --fixture-source jdbc")
    if not args.seed_fixtures and (not args.question or args.expected is None):
        parser.error("specify --seed-fixtures or both --question and --expected")
    username = environment("WAREHOUSE_E2E_ADMIN_USERNAME")
    password = environment("WAREHOUSE_E2E_ADMIN_PASSWORD")
    with Platform(args.base_url) as admin, Platform(args.base_url) as user, Platform(args.base_url) as other:
        state = admin.call("GET", "/api/auth/bootstrap")
        if not state["initialized"]:
            admin.call("POST", "/api/auth/bootstrap", {
                "token": environment("WAREHOUSE_E2E_BOOTSTRAP_TOKEN"), "username": username, "password": password,
            })
        admin.login(username, password)
        configure_model(admin, args.model_mode)
        if args.seed_fixtures:
            verify_isolated_fixtures(admin, user, other, args)
        else:
            session = admin.call("POST", "/api/sessions", {"title": "真实模型验收"})["id"]
            verify_value(admin.ask(session, args.question), args.expected)
            print("通过模型连接、问数和人工指标基准比对。")


if __name__ == "__main__":
    try:
        main()
    except (AcceptanceFailure, httpx.HTTPError) as error:
        raise SystemExit(str(error)) from None
