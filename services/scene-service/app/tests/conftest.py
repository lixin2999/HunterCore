"""scene-service 端点测试夹具（无外部基础设施依赖）。

- ``scene_env``：把替身仓储/缓存/存储/Carla 客户端装配进 ``app.state``（与 lifespan 结构一致），
  路由经 ``Depends`` 读取，测试可整体替换；
- ``client``：ASGI 测试客户端（``raise_app_exceptions=False`` 使全局 500 处理器生效）；
- 认证头：admin（读写执行+评审）、reviewer（仅评审）、operator（读写执行）、viewer（无权限 → 1002）。
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import settings
from app.main import app
from app.services.engine import SceneEngineService
from app.services.export import SceneExportService
from app.services.scenes import SceneService
from app.services.sim_nodes import SimNodeService
from app.services.simulation import SceneSimulationService
from app.services.suite_runner import SuiteRunnerService
from app.services.templates import SceneTemplateService
from app.tests.fakes import (
    FakeCarlaClient,
    FakeSceneCache,
    FakeTopicProvisioner,
    FakeVilSessionStore,
    InMemorySceneRepository,
    InMemorySceneStorage,
    InMemorySimNodeStore,
)
from app.tests.fakes_engine import (
    InMemoryAuditLogRepository,
    InMemoryConcreteScenarioRepository,
    InMemoryGenerationTaskRepository,
    InMemoryLogicalScenarioRepository,
    InMemorySuiteRepository,
    InMemorySuiteRunRepository,
    InMemoryTestCaseRepository,
)

ADMIN_HEADERS = {
    "X-User-Id": "11111111-1111-4111-8111-111111111111",
    "X-Roles": "admin",
}
REVIEWER_HEADERS = {
    "X-User-Id": "44444444-4444-4444-8444-444444444444",
    "X-Roles": "reviewer",
}
OPERATOR_HEADERS = {
    "X-User-Id": "22222222-2222-4222-8222-222222222222",
    "X-Roles": "operator",
}
VIEWER_HEADERS = {
    "X-User-Id": "33333333-3333-4333-8333-333333333333",
    "X-Roles": "viewer",
}

#: 夹具装配的 app.state 键（用例前后清理，避免替身跨用例串扰）
STATE_KEYS: tuple[str, ...] = (
    "scene_repository",
    "scene_service",
    "template_service",
    "export_service",
    "simulation_service",
    "engine_service",
    "sim_node_store",
    "sim_node_service",
    "suite_runner_service",
    "db",
    "redis",
    "storage",
    "carla",
)


@pytest.fixture()
def scene_env() -> Iterator[SimpleNamespace]:
    """装配 app.state 全套替身服务（业务服务构造注入替身仓储/缓存/存储/Carla）。"""
    repository = InMemorySceneRepository()
    cache = FakeSceneCache()
    storage = InMemorySceneStorage()
    carla = FakeCarlaClient()
    vil_sessions = FakeVilSessionStore()
    topic_provisioner = FakeTopicProvisioner()
    sim_node_store = InMemorySimNodeStore()
    scene_service = SceneService(repository, cache, settings)
    app.state.scene_repository = repository
    app.state.scene_service = scene_service
    app.state.template_service = SceneTemplateService(settings)
    app.state.export_service = SceneExportService(scene_service, storage, settings)
    # G-20①：注入 storage 以便产物预签名（与 main.py lifespan 装配一致）
    app.state.simulation_service = SceneSimulationService(
        scene_service,
        carla,
        settings,
        storage=storage,
        sessions=vil_sessions,
        topics=topic_provisioner,
        topic_delete_delay_seconds=0,
    )
    app.state.sim_node_store = sim_node_store
    app.state.sim_node_service = SimNodeService(sim_node_store, settings)
    logical_repository = InMemoryLogicalScenarioRepository()
    concrete_repository = InMemoryConcreteScenarioRepository()
    task_repository = InMemoryGenerationTaskRepository()
    testcase_repository = InMemoryTestCaseRepository()
    suite_repository = InMemorySuiteRepository()
    audit_repository = InMemoryAuditLogRepository()
    app.state.engine_service = SceneEngineService(
        logical_repository,
        concrete_repository,
        task_repository,
        testcase_repository,
        suite_repository,
        settings,
        audit_repository=audit_repository,
    )
    # 测试集批量执行（V1.29.0）：可控时钟 + 快速 sleep（每次巡检推进 ≥1s，
    # 退避/租约在测试内迅速到期，避免真实等待）
    suite_runs_repository = InMemorySuiteRunRepository()
    suite_clock = {"now": time.time()}

    async def _fast_sleep(delay: float) -> None:
        suite_clock["now"] += max(delay, 1.0)

    app.state.suite_runner_service = SuiteRunnerService(
        suite_repository,
        suite_runs_repository,
        testcase_repository,
        concrete_repository,
        settings,
        backend=carla,
        store=sim_node_store,
        topics=topic_provisioner,
        clock=lambda: suite_clock["now"],
        sleep=_fast_sleep,
        poll_interval_seconds=0.01,
    )
    app.state.db = SimpleNamespace(check_connection=lambda: asyncio.sleep(0, result=True))
    app.state.redis = SimpleNamespace(ping=lambda: asyncio.sleep(0, result=True))
    state = SimpleNamespace(
        repository=repository,
        cache=cache,
        storage=storage,
        carla=carla,
        service=scene_service,
        simulation_service=app.state.simulation_service,
        sim_node_store=sim_node_store,
        sim_node_service=app.state.sim_node_service,
        vil_sessions=vil_sessions,
        topic_provisioner=topic_provisioner,
        engine=app.state.engine_service,
        logical_repository=logical_repository,
        concrete_repository=concrete_repository,
        task_repository=task_repository,
        testcase_repository=testcase_repository,
        suite_repository=suite_repository,
        audit_repository=audit_repository,
        suite_runner=app.state.suite_runner_service,
        suite_runs_repository=suite_runs_repository,
        suite_clock=suite_clock,
    )
    try:
        yield state
    finally:
        for key in STATE_KEYS:
            if hasattr(app.state, key):
                delattr(app.state, key)


@pytest.fixture()
async def client(scene_env: SimpleNamespace) -> AsyncIterator[AsyncClient]:
    """ASGI 测试客户端（全局异常处理器生效）。"""
    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    ) as async_client:
        yield async_client


__all__ = [
    "ADMIN_HEADERS",
    "OPERATOR_HEADERS",
    "REVIEWER_HEADERS",
    "VIEWER_HEADERS",
    "client",
    "scene_env",
]
