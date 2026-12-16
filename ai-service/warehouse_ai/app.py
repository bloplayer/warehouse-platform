import asyncio
import os
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from time import monotonic

import httpx
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel

# The graph state contains user questions and a short-lived tool credential.
os.environ["LANGSMITH_TRACING"] = "false"
os.environ["LANGSMITH_OTEL_ENABLED"] = "false"
os.environ["LANGCHAIN_TRACING_V2"] = "false"
os.environ["OPENAI_LOG"] = ""

from warehouse_ai.clients import JavaTools, OpenAIModel, ServiceFailure, remaining_seconds
from warehouse_ai.contracts import ModelConfig, WorkflowRequest, WorkflowResponse
from warehouse_ai.workflow import Turn, Workflow


@dataclass(frozen=True)
class Settings:
    service_key: str
    java_url: str
    allowed_hosts: frozenset[str]
    timeout_seconds: float = 45
    concurrent_workflows: int = 8

    @classmethod
    def from_environment(cls):
        return cls(
            service_key=os.getenv("WAREHOUSE_SERVICE_KEY", ""),
            java_url=os.getenv("WAREHOUSE_JAVA_URL", "http://backend:8080"),
            allowed_hosts=frozenset(
                value.strip().lower().rstrip(".")
                for value in os.getenv("WAREHOUSE_MODEL_ALLOWED_HOSTS", "").split(",") if value.strip()
            ),
            timeout_seconds=float(os.getenv("WAREHOUSE_WORKFLOW_TIMEOUT_SECONDS", "45")),
            concurrent_workflows=int(os.getenv("WAREHOUSE_WORKFLOW_CONCURRENCY", "8")),
        )

    def __post_init__(self):
        if not 1 <= self.timeout_seconds <= 120 or not 1 <= self.concurrent_workflows <= 64:
            raise ValueError("Invalid workflow resource limits")


class ModelTestResponse(BaseModel):
    status: str
    message: str
    duration_ms: int


async def wait_for_disconnect(request: Request):
    while not await request.is_disconnected():
        await asyncio.sleep(0.15)


def create_app(settings: Settings | None = None, tools=None, model=None):
    settings = settings or Settings.from_environment()
    semaphore = asyncio.Semaphore(settings.concurrent_workflows)
    model = model or OpenAIModel(settings.allowed_hosts)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with httpx.AsyncClient(
            base_url=settings.java_url,
            trust_env=False,
            follow_redirects=False,
            limits=httpx.Limits(max_connections=settings.concurrent_workflows * 2),
        ) as client:
            app.state.workflow = Workflow(tools or JavaTools(client, settings.service_key), model)
            yield

    app = FastAPI(
        title="仓储问数内部接口", version="1.0", openapi_url=None, docs_url=None, redoc_url=None,
        max_body_size=32768, lifespan=lifespan,
    )

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        if request.url.path.startswith("/internal/"):
            candidate = request.headers.get("authorization", "").encode("utf-8")
            expected = ("Bearer " + settings.service_key).encode("utf-8")
            if len(settings.service_key) < 32 or not secrets.compare_digest(candidate, expected):
                return JSONResponse({"code": "SERVICE_AUTH_REQUIRED", "message": "内部服务认证失败。"}, status_code=401)
        return await call_next(request)

    @app.exception_handler(RequestValidationError)
    async def invalid_payload(_request, _error):
        return JSONResponse({"code": "INVALID_REQUEST", "message": "内部请求格式异常。"}, status_code=422)

    @app.get("/health")
    async def health():
        if len(settings.service_key) < 32:
            return JSONResponse({"status": "not_ready"}, status_code=503)
        return {"status": "ok"}

    @app.post("/internal/model/test", response_model=ModelTestResponse)
    async def test_model(payload: ModelConfig):
        start = monotonic()
        status, message = "SUCCESS", "模型连接和 JSON 应答正常。"
        try:
            async with asyncio.timeout(min(settings.timeout_seconds, payload.timeout_ms / 1000)):
                async with semaphore:
                    await model.test(payload)
        except ServiceFailure as exc:
            status, message = exc.status, exc.message
        except TimeoutError:
            status, message = "TIMEOUT", "模型连接测试超时。"
        return ModelTestResponse(status=status, message=message, duration_ms=int((monotonic() - start) * 1000))

    @app.post("/internal/workflow", response_model=WorkflowResponse)
    async def question(payload: WorkflowRequest, request: Request):
        turn = Turn(payload)
        workflow = app.state.workflow

        async def run():
            async with semaphore:
                return await workflow.run(turn)

        async def monitored():
            work = asyncio.create_task(run())
            disconnect = asyncio.create_task(wait_for_disconnect(request))
            try:
                done, _ = await asyncio.wait({work, disconnect}, return_when=asyncio.FIRST_COMPLETED)
                if work in done:
                    return await work
                raise asyncio.CancelledError
            finally:
                for task in (work, disconnect):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(work, disconnect, return_exceptions=True)

        try:
            async with asyncio.timeout(min(remaining_seconds(payload), settings.timeout_seconds)):
                return await monitored()
        except ServiceFailure as exc:
            turn.failure = exc
        except TimeoutError:
            turn.failure = ServiceFailure("TIMEOUT", "问数已超过总耗时上限。")
        return workflow.response(turn)

    return app


app = create_app()
