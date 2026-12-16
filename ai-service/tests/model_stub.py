"""Deterministic Chat Completions HTTP endpoint for isolated acceptance runs."""

import argparse
import hmac
import json
import os
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TEST_KEY = os.environ.get("WAREHOUSE_TEST_MODEL_KEY", "warehouse-test-model-key")


def plan(evidence):
    question = evidence["question"]
    previous = evidence.get("previous_conditions") or {}
    metrics = evidence["metrics"]
    candidates = [
        metric for metric in metrics
        if any(label and label in question for label in [metric["name"], *metric["synonyms"]])
    ]
    did_follow_up = False
    if not candidates and previous.get("metric_id") and any(word in question for word in ("呢", "只看", "全部", "按")):
        candidates = [metric for metric in metrics if metric["id"] == previous["metric_id"]]
        did_follow_up = True
    if len(candidates) != 1:
        return {"action": "clarify", "clarification": "请确认要查询的指标。", "missing": ["metric_id"]}
    metric = candidates[0]
    response = {"action": "query", "source_id": metric["source_id"], "metric_id": metric["id"], "follow_up": did_follow_up}
    if "按天" in question:
        response["grain"] = "day"
    dates = re.findall(r"\b[0-9]{4}-[0-9]{2}-[0-9]{2}\b", question)
    if len(dates) == 2 and "不含" in question:
        response.update(date_from=dates[0], date_to=dates[1])
    matching = [field for field in metric["dimensions"] if f"按{field}" in question]
    if matching:
        response["dimensions"] = matching
    if "全部维度" in question:
        response["dimensions"] = []
    return response


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def send_json(self, status, body):
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {"status": "ok"})
        else:
            self.send_json(404, {"error": {"message": "unknown stub route"}})

    def do_POST(self):
        if self.path not in {"/v1/chat/completions", "/chat/completions"}:
            self.send_json(404, {"error": {"message": "unknown stub route"}})
            return
        supplied = self.headers.get("Authorization", "").encode("utf-8")
        if not hmac.compare_digest(supplied, f"Bearer {TEST_KEY}".encode("utf-8")):
            self.send_json(401, {"error": {"message": "test model authentication failed"}})
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 65536:
                raise ValueError("invalid request length")
            request = json.loads(self.rfile.read(size))
            content = request["messages"][-1]["content"]
            if content == "测试模型连接和 JSON 应答。":
                output = {"ok": True}
            else:
                evidence = json.loads(content)
                if "验收模型故障" in evidence["question"]:
                    self.send_json(503, {"error": {"message": "test model failure"}})
                    return
                if "验收取消" in evidence["question"]:
                    time.sleep(3)
                if "验收超时" in evidence["question"]:
                    time.sleep(20)
                output = plan(evidence)
        except (KeyError, ValueError, IndexError, TypeError):
            self.send_json(400, {"error": {"message": "invalid test model request"}})
            return
        self.send_json(200, {
            "id": "warehouse-acceptance-stub", "object": "chat.completion", "created": 0, "model": "acceptance-stub",
            "choices": [{
                "index": 0, "finish_reason": "stop",
                "message": {"role": "assistant", "content": json.dumps(output, ensure_ascii=False)},
            }],
        })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8016)
    args = parser.parse_args()
    with ThreadingHTTPServer((args.host, args.port), Handler) as server:
        server.serve_forever()
