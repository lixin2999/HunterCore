"""测试集批量执行（V1.29.0）：suite runs 编排 / 路由 / 状态机测试。

覆盖：种子确定性派生、map_id 分组快照、item_ids 过滤、VIL calib_version 阻断、
成功路径（契约字段透传 + eval/回放包引用）、busy 重排队与退避恢复、容量限流、
地图亲和选点、租约超时 CLEANUP 回收、重试上限 FAILED、下发失败孤儿清理、
启动对账、列表/详情端点与 RBAC。
"""
from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID, uuid4

from httpx import AsyncClient

from app.config import settings
from app.models.scene_engine import SuiteRunPhase
from app.schemas.engine import SuiteRunRequest
from app.services.simulation import ACTION_SEMANTICS_EXPECTATION, SPAWN_SEMANTICS_RELATIVE
from app.services.suite_runner import SuiteRunnerService, derive_seed
from app.tests.conftest import (
    ADMIN_HEADERS,
    OPERATOR_HEADERS,
    REVIEWER_HEADERS,
    VIEWER_HEADERS,
)
from app.tests.fakes import FakeCarlaClient, InMemorySimNodeStore, config_payload

SCENE_BASE = "/api/v1/scene"
RESPONSE_FIELDS = {"code", "message", "data", "request_id", "timestamp"}


def _data(response: Any, code: int = 0) -> dict[str, Any]:
    body = response.json()
    assert set(body) == RESPONSE_FIELDS
    assert body["code"] == code
    return body["data"]


def _concrete_row(name: str, map_id: str) -> dict[str, Any]:
    """具体场景造数（content_hash 按名称派生，保证同测试内唯一）。"""
    config = config_payload()
    config["map"] = {**config["map"], "map_id": map_id}
    return {
        "logical_id": "LS-BAS-001",
        "logical_version": "1.1.0",
        "name": name,
        "param_values": {"speed": 1.5},
        "param_vec": [1.5],
        "rarity_p": 0.5,
        "rarity_zone": "Z1",
        "criticality_ci": 1.0,
        "criticality_level": "C1",
        "risk_level": "L1",
        "avoidability": "avoidable",
        "allowed_modes": ["sil", "vil"],
        "vil_safe": True,
        "seed": 1,
        "content_hash": hashlib.sha256(name.encode("utf-8")).hexdigest(),
        "scene_config": config,
        "status": "generated",
    }


async def _make_suite(
    state: Any, items: list[tuple[str, str, str]], *, name: str = "批量回归测试集"
) -> tuple[Any, dict[str, dict[str, Any]]]:
    """造测试集：items = [(item_id, item_type, map_id)]；返回 (suite, 条目信息)。"""
    suite = await state.suite_repository.create(name=name, status="draft")
    entries: list[dict[str, Any]] = []
    info: dict[str, dict[str, Any]] = {}
    for item_id, kind, map_id in items:
        scenario_id = (
            await state.concrete_repository.create_many([_concrete_row(f"场景-{item_id}", map_id)])
        )[0]
        if kind == "test_case":
            case_key = f"TC-{item_id.upper()}"
            await state.testcase_repository.create(
                case_key=case_key,
                name=f"用例-{item_id}",
                logical_id="LS-BAS-001",
                logical_version="1.1.0",
                scenario_id=scenario_id,
                objective="验证批量执行",
                oracle_ref="oracle://LS-BAS-001",
                timeout_seconds=60,
                status="published",
            )
            ref_id = case_key
        else:
            case_key = item_id
            ref_id = str(scenario_id)
        entries.append(
            {"item_id": item_id, "item_type": kind, "ref_id": ref_id, "weight": 1.0}
        )
        info[item_id] = {"case_key": case_key, "scenario_id": scenario_id, "map_id": map_id}
    await state.suite_repository.add_items(suite.suite_id, entries)
    return suite, info


async def _register_node(
    state: Any,
    node_id: str,
    *,
    capacity: int = 2,
    maps: list[str] | None = None,
    running: list[str] | None = None,
) -> None:
    await state.sim_node_store.save_node(
        node_id,
        {
            "capacity": capacity,
            "maps": list(maps or []),
            "running_instance_ids": list(running or []),
            "endpoint_ip": "127.0.0.1",
            "manager_port": 8090,
        },
        now=state.suite_clock["now"],
    )


def _preset_completed(carla: FakeCarlaClient, *, grade: str = "A") -> None:
    """预置终态进度/结果（FakeCarlaClient 固定 instance_id 查表）。"""
    _preset_evaluation(carla, {"grade": grade, "score": 92.5})


def _preset_evaluation(carla: FakeCarlaClient, evaluation: dict[str, Any]) -> None:
    """预置终态 evaluation（V1.30.0 三态 verdict/invalid_reasons 透传用例共用）。"""
    body = {
        "status": "completed",
        "success": True,
        "evaluation": dict(evaluation),
        "success_criteria_result": {"passed": evaluation.get("verdict") != "INVALID"},
        "artifacts": {"eval_json": "minio://hunter-artifacts/eval.json"},
        "replay_bundle": {"manifest": "minio://hunter-artifacts/replay_manifest.json"},
    }
    carla.progress[carla.instance_id] = dict(body)
    carla.results[carla.instance_id] = dict(body)


def _clock_sleep(clock: dict[str, float]) -> Any:
    async def _sleep(delay: float) -> None:
        clock["now"] += max(delay, 1.0)

    return _sleep


def _service(
    state: Any,
    *,
    store: Any = None,
    backend: FakeCarlaClient | None = None,
    lease_grace_seconds: float = 30.0,
) -> SuiteRunnerService:
    """自建调度服务（可控 store/backend/宽限；时钟与夹具共享）。"""
    return SuiteRunnerService(
        state.suite_repository,
        state.suite_runs_repository,
        state.testcase_repository,
        state.concrete_repository,
        settings,
        backend=backend if backend is not None else state.carla,
        store=store,
        topics=state.topic_provisioner,
        clock=lambda: state.suite_clock["now"],
        sleep=_clock_sleep(state.suite_clock),
        poll_interval_seconds=0.01,
        lease_grace_seconds=lease_grace_seconds,
    )


async def _post_run(client: AsyncClient, suite_id: UUID, payload: dict[str, Any]) -> Any:
    return await client.post(
        f"{SCENE_BASE}/suites/{suite_id}/runs", headers=OPERATOR_HEADERS, json=payload
    )


def _request() -> SuiteRunRequest:
    return SuiteRunRequest()


# =====================================================================
# 一、种子派生
# =====================================================================
def test_derive_seed_deterministic_and_distinct() -> None:
    """同 suite+case_key 跨调用一致；不同键不同种子；值域 signed 63bit 正数。"""
    suite_id = uuid4()
    first = derive_seed(suite_id, "TC-A")
    assert first == derive_seed(suite_id, "TC-A")
    assert first == derive_seed(str(suite_id), "TC-A")
    assert first != derive_seed(suite_id, "TC-B")
    assert first != derive_seed(uuid4(), "TC-A")
    assert 0 <= first < 2**63


# =====================================================================
# 二、创建快照（分组 / 过滤 / 校验）
# =====================================================================
async def test_create_run_success_path(client: AsyncClient, scene_env: Any) -> None:
    """成功路径：分组快照 + 契约字段透传 + eval/回放包引用 + 计数器与终态。"""
    state = scene_env
    suite, info = await _make_suite(
        state,
        [("it-1", "test_case", "Town01"), ("it-2", "test_case", "Town02"),
         ("it-3", "concrete_scenario", "Town01")],
    )
    await _register_node(state, "node-a", capacity=4)
    _preset_completed(state.carla, grade="A")

    resp = await _post_run(client, suite.suite_id, {"name": "回归-01"})
    assert resp.status_code == 202
    data = _data(resp)
    run_id = UUID(data["run_id"])
    assert data["total_items"] == 3
    assert data["config"]["map_groups"] == {"Town01": ["it-1", "it-3"], "Town02": ["it-2"]}
    assert data["config"]["seed_policy"].startswith("sha256(")
    assert len(data["items"]) == 3
    for item in data["items"]:
        expected = derive_seed(suite.suite_id, info[item["item_id"]]["case_key"])
        assert item["seed"] == expected

    # BackgroundTasks 已随请求结束跑完调度 → GET 见终态
    detail = _data(
        await client.get(f"{SCENE_BASE}/suites/runs/{run_id}", headers=ADMIN_HEADERS)
    )
    assert detail["status"] == "COMPLETED"
    assert detail["completed_items"] == 3 and detail["failed_items"] == 0
    assert detail["error_message"] is None
    for item in detail["items"]:
        assert item["phase"] == "COMPLETED"
        assert item["grade"] == "A"
        assert item["node_id"] == "node-a"
        assert item["result"]["evaluation"]["grade"] == "A"
        assert item["result"]["replay_bundle"]["manifest"].startswith("minio://")
        assert item["result"]["artifacts"]["eval_json"].startswith("minio://")
        assert item["result"]["sim_id"].startswith("sim-")

    # 下发透传契约字段（run_id/seed/case_key/mode/语义标记/亲和）
    assert len(state.carla.created) == 3
    by_case = {row["case_key"]: row for row in state.carla.created}
    for meta in info.values():
        row = by_case[meta["case_key"]]
        assert row["run_id"] == str(run_id)
        assert row["seed"] == derive_seed(suite.suite_id, meta["case_key"])
        assert row["mode"] == "sil"
        assert row["prefer_node_id"] == "node-a"
        assert row["scene_config"]["spawn_semantics"] == SPAWN_SEMANTICS_RELATIVE
        assert row["scene_config"]["action_semantics"] == ACTION_SEMANTICS_EXPECTATION
        assert row["scene_config"]["map"]["map_id"] == meta["map_id"]
    assert len(state.topic_provisioner.ensured) == 3
    assert len(state.topic_provisioner.deleted) == 3


async def test_create_run_verdict_invalid_passthrough(
    client: AsyncClient, scene_env: Any
) -> None:
    """M5：INVALID + invalid_reasons 过滤去重落库透传；INVALID 时 grade 强制置空。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    await _register_node(state, "node-a", capacity=2)
    _preset_evaluation(
        state.carla,
        {
            "grade": "D",
            "score": 88.0,
            "verdict": "INVALID",
            "invalid_reasons": ["seq_gap", "seq_gap", "bogus", "clock_stalled"],
        },
    )

    resp = await _post_run(client, suite.suite_id, {"name": "无效回归"})
    assert resp.status_code == 202
    run_id = UUID(_data(resp)["run_id"])
    detail = _data(
        await client.get(f"{SCENE_BASE}/suites/runs/{run_id}", headers=ADMIN_HEADERS)
    )
    assert detail["status"] == "COMPLETED"
    item = detail["items"][0]
    assert item["verdict"] == "INVALID"
    assert item["invalid_reasons"] == ["seq_gap", "clock_stalled"]
    assert item["grade"] is None
    assert item["result"]["verdict"] == "INVALID"
    assert item["result"]["invalid_reasons"] == ["seq_gap", "clock_stalled"]
    # 原始 evaluation 摘要原样透传（不在平台侧改写仿真端产物）
    assert item["result"]["evaluation"]["grade"] == "D"

    row = state.suite_runs_repository.items[(run_id, "it-1")]
    assert row.verdict == "INVALID"
    assert list(row.invalid_reasons) == ["seq_gap", "clock_stalled"]
    assert row.grade is None


async def test_create_run_verdict_passed_keeps_grade(
    client: AsyncClient, scene_env: Any
) -> None:
    """M5：PASSED 透传且保留 grade；无 invalid_reasons 时落库为空列表。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    await _register_node(state, "node-a", capacity=2)
    _preset_evaluation(
        state.carla,
        {"grade": "A", "score": 92.5, "verdict": "passed", "invalid_reasons": []},
    )

    resp = await _post_run(client, suite.suite_id, {"name": "通过回归"})
    assert resp.status_code == 202
    run_id = UUID(_data(resp)["run_id"])
    detail = _data(
        await client.get(f"{SCENE_BASE}/suites/runs/{run_id}", headers=ADMIN_HEADERS)
    )
    item = detail["items"][0]
    assert item["verdict"] == "PASSED"
    assert item["invalid_reasons"] == []
    assert item["grade"] == "A"
    assert item["result"]["verdict"] == "PASSED"


async def test_create_run_item_ids_filter_and_unknown(client: AsyncClient, scene_env: Any) -> None:
    """item_ids 子集执行；含未知条目 → 2001。"""
    state = scene_env
    suite, _ = await _make_suite(
        state, [("it-1", "test_case", "Town01"), ("it-2", "test_case", "Town01")]
    )
    await _register_node(state, "node-a")
    _preset_completed(state.carla)

    resp = await _post_run(client, suite.suite_id, {"item_ids": ["it-2"]})
    assert resp.status_code == 202
    data = _data(resp)
    assert data["total_items"] == 1
    assert [item["item_id"] for item in data["items"]] == ["it-2"]

    bad = await _post_run(client, suite.suite_id, {"item_ids": ["it-1", "ghost"]})
    assert bad.status_code == 422
    _data(bad, code=2001)


async def test_create_run_empty_suite_rejected(client: AsyncClient, scene_env: Any) -> None:
    """空测试集 → 2001（无可执行条目）。"""
    suite = await scene_env.suite_repository.create(name="空集", status="draft")
    resp = await _post_run(client, suite.suite_id, {})
    assert resp.status_code == 422
    _data(resp, code=2001)


async def test_create_run_vil_requires_calib_version(client: AsyncClient, scene_env: Any) -> None:
    """VIL 缺 calib_version → 2001；提供后透传到 vil.calibration 与顶层字段。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    await _register_node(state, "node-a")
    _preset_completed(state.carla)

    denied = await _post_run(client, suite.suite_id, {"mode": "vil"})
    assert denied.status_code == 422
    _data(denied, code=2001)

    resp = await _post_run(
        client, suite.suite_id, {"mode": "vil", "calib_version": "calib-v9"}
    )
    assert resp.status_code == 202
    assert _data(resp)["mode"] == "vil"
    row = state.carla.created[0]
    assert row["calib_version"] == "calib-v9"
    assert row["vil"] == {"calibration": {"calib_version": "calib-v9"}}


async def test_create_run_suite_not_found(client: AsyncClient, scene_env: Any) -> None:
    resp = await _post_run(client, uuid4(), {})
    assert resp.status_code == 404
    _data(resp, code=3001)


async def test_suite_run_rbac(client: AsyncClient, scene_env: Any) -> None:
    """创建需 scene:execute（viewer/reviewer 403）；查询需 scene:read（viewer 403）。"""
    suite, _ = await _make_suite(scene_env, [("it-1", "test_case", "Town01")])
    for headers in (VIEWER_HEADERS, REVIEWER_HEADERS):
        resp = await client.post(
            f"{SCENE_BASE}/suites/{suite.suite_id}/runs", headers=headers, json={}
        )
        assert resp.status_code == 403
        _data(resp, code=1002)
    listed = await client.get(
        f"{SCENE_BASE}/suites/{suite.suite_id}/runs", headers=VIEWER_HEADERS
    )
    assert listed.status_code == 403
    _data(listed, code=1002)


# =====================================================================
# 三、调度：busy 重排队 / 容量 / 亲和 / 租约 / 重试上限
# =====================================================================
class _ReleasingStore(InMemorySimNodeStore):
    """前 N 次选点保持 busy，之后释放容量（验证退避后恢复成功）。"""

    def __init__(self, *, release_after: int) -> None:
        super().__init__(lease_seconds=10**6)
        self.calls = 0
        self._release_after = release_after

    async def list_nodes(self, *, online_only: bool, now: float) -> list[dict[str, Any]]:
        self.calls += 1
        if self.calls >= self._release_after:
            for record in self.nodes.values():
                record["running_instance_ids"] = []
        return await super().list_nodes(online_only=online_only, now=now)


async def test_busy_requeue_then_success(scene_env: Any) -> None:
    """节点 busy → PREPARING + retry 递增；容量释放后重下发成功（不失败）。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    store = _ReleasingStore(release_after=2)
    await store.save_node(
        "node-a",
        {"capacity": 1, "maps": [], "running_instance_ids": ["occupied"]},
        now=state.suite_clock["now"],
    )
    _preset_completed(state.carla)
    service = _service(state, store=store)
    run = await service.create_run(suite.suite_id, _request(), "tester")
    await service.execute_run(run.run_id)

    row = state.suite_runs_repository.runs[run.run_id]
    item = state.suite_runs_repository.items[(run.run_id, "it-1")]
    assert row.status == SuiteRunPhase.COMPLETED
    assert item.phase == SuiteRunPhase.COMPLETED
    assert item.retry_count >= 1
    assert item.node_id == "node-a"


async def test_capacity_limit_requeues_second_item(client: AsyncClient, scene_env: Any) -> None:
    """容量 1 + max_parallel 2：第二用例重排队，首用例完成后补位成功。"""
    state = scene_env
    suite, _ = await _make_suite(
        state, [("it-1", "test_case", "Town01"), ("it-2", "test_case", "Town01")]
    )
    await _register_node(state, "node-a", capacity=1, maps=["Town01"])
    _preset_completed(state.carla)

    resp = await _post_run(client, suite.suite_id, {"max_parallel": 2})
    assert resp.status_code == 202
    run_id = UUID(_data(resp)["run_id"])
    detail = _data(
        await client.get(f"{SCENE_BASE}/suites/runs/{run_id}", headers=ADMIN_HEADERS)
    )
    assert detail["status"] == "COMPLETED"
    items = {item["item_id"]: item for item in detail["items"]}
    assert items["it-1"]["phase"] == "COMPLETED" and items["it-1"]["retry_count"] == 0
    assert items["it-2"]["phase"] == "COMPLETED" and items["it-2"]["retry_count"] >= 1


async def test_map_affinity_prefers_loaded_node(client: AsyncClient, scene_env: Any) -> None:
    """地图声明过滤 + 亲和：同地图连续用例复用同一节点，异地图换节点。"""
    state = scene_env
    suite, _ = await _make_suite(
        state,
        [("it-1", "test_case", "Town01"), ("it-2", "test_case", "Town01"),
         ("it-3", "concrete_scenario", "Town02")],
    )
    await _register_node(state, "node-a", capacity=4, maps=["Town01"])
    await _register_node(state, "node-b", capacity=4, maps=["Town02"])
    _preset_completed(state.carla)

    resp = await _post_run(client, suite.suite_id, {"max_parallel": 1})
    assert resp.status_code == 202
    run_id = UUID(_data(resp)["run_id"])
    detail = _data(
        await client.get(f"{SCENE_BASE}/suites/runs/{run_id}", headers=ADMIN_HEADERS)
    )
    assert detail["status"] == "COMPLETED"
    assert [row["prefer_node_id"] for row in state.carla.created] == [
        "node-a", "node-a", "node-b",
    ]


class _RecoveringCarla(FakeCarlaClient):
    """首次 stop（租约回收）后实例转为 completed：验证 CLEANUP → 重排队 → 成功。"""

    async def stop_instance(self, instance_id: str) -> None:
        await super().stop_instance(instance_id)
        body = {"status": "completed", "success": True, "evaluation": {"grade": "B"}}
        self.progress[instance_id] = dict(body)
        self.results[instance_id] = dict(body)


async def test_lease_reclaim_cleanup_and_recovery(scene_env: Any) -> None:
    """租约超时 → CLEANUP + 强制 stop + 幂等清理 → 重排队后恢复 COMPLETED。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    store = InMemorySimNodeStore(lease_seconds=10**6)
    await store.save_node(
        "node-a", {"capacity": 2, "maps": [], "running_instance_ids": []},
        now=state.suite_clock["now"],
    )
    backend = _RecoveringCarla()
    backend.progress[backend.instance_id] = {"status": "running"}
    service = _service(state, store=store, backend=backend, lease_grace_seconds=0.0)
    run = await service.create_run(suite.suite_id, _request(), "tester")
    await service.execute_run(run.run_id)

    item = state.suite_runs_repository.items[(run.run_id, "it-1")]
    assert item.phase == SuiteRunPhase.COMPLETED
    assert item.retry_count == 1
    assert item.grade == "B"
    assert ("stop", backend.instance_id) in backend.controls
    assert state.suite_runs_repository.runs[run.run_id].status == SuiteRunPhase.COMPLETED


async def test_retry_exhaustion_marks_failed(scene_env: Any) -> None:
    """无可用节点 → 指数退避重排队至上限 10 → item/run FAILED（不抛异常）。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    service = _service(state, store=InMemorySimNodeStore())
    run = await service.create_run(suite.suite_id, _request(), "tester")
    await service.execute_run(run.run_id)

    row = state.suite_runs_repository.runs[run.run_id]
    item = state.suite_runs_repository.items[(run.run_id, "it-1")]
    assert item.phase == SuiteRunPhase.FAILED
    assert item.retry_count == 10
    assert "重试" in (item.error_message or "")
    assert row.status == SuiteRunPhase.FAILED
    assert row.failed_items == 1
    assert row.error_message == "1/1 用例失败"
    assert state.carla.created == []


class _BrokenSubmitCarla(FakeCarlaClient):
    """create 成功但 submit 抛非 5001 异常：验证孤儿 stop + item FAILED。"""

    async def submit_scenario(self, instance_id: str, payload: dict[str, Any]) -> None:
        raise RuntimeError("submit exploded")


async def test_dispatch_failure_stops_orphan_and_fails(scene_env: Any) -> None:
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    backend = _BrokenSubmitCarla()
    service = _service(state, store=None, backend=backend)
    run = await service.create_run(suite.suite_id, _request(), "tester")
    await service.execute_run(run.run_id)

    item = state.suite_runs_repository.items[(run.run_id, "it-1")]
    assert item.phase == SuiteRunPhase.FAILED
    assert "下发失败" in (item.error_message or "")
    assert ("stop", backend.instance_id) in backend.controls
    assert state.suite_runs_repository.runs[run.run_id].status == SuiteRunPhase.FAILED


# =====================================================================
# 四、启动对账 / 列表与详情
# =====================================================================
async def test_reconcile_marks_interrupted_runs_error(scene_env: Any) -> None:
    """非终态 run/item 启动对账置 ERROR；终态 run 不受影响。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    interrupted = await state.suite_runner.create_run(suite.suite_id, _request(), "tester")
    finished = await state.suite_runs_repository.create_with_items(
        {
            "suite_id": suite.suite_id,
            "status": SuiteRunPhase.COMPLETED,
            "mode": "sil",
            "total_items": 0,
            "config": {},
            "created_by": "tester",
        },
        [],
    )
    count = await state.suite_runner.reconcile_runs()
    assert count == 1
    row = state.suite_runs_repository.runs[interrupted.run_id]
    assert row.status == SuiteRunPhase.ERROR
    item = state.suite_runs_repository.items[(interrupted.run_id, "it-1")]
    assert item.phase == SuiteRunPhase.ERROR
    assert "启动对账" in (item.error_message or "")
    assert state.suite_runs_repository.runs[finished.run_id].status == SuiteRunPhase.COMPLETED


async def test_list_runs_and_detail_not_found(client: AsyncClient, scene_env: Any) -> None:
    """历史列表（新→旧）+ 详情 404 + 未知 suite 列表 404。"""
    state = scene_env
    suite, _ = await _make_suite(state, [("it-1", "test_case", "Town01")])
    first = await state.suite_runner.create_run(suite.suite_id, _request(), "tester")
    second = await state.suite_runner.create_run(suite.suite_id, _request(), "tester")

    data = _data(
        await client.get(f"{SCENE_BASE}/suites/{suite.suite_id}/runs", headers=ADMIN_HEADERS)
    )
    assert data["total"] == 2
    assert {row["run_id"] for row in data["items"]} == {
        str(first.run_id), str(second.run_id)
    }

    missing = await client.get(f"{SCENE_BASE}/suites/runs/{uuid4()}", headers=ADMIN_HEADERS)
    assert missing.status_code == 404
    _data(missing, code=3001)
    missing_suite = await client.get(
        f"{SCENE_BASE}/suites/{uuid4()}/runs", headers=ADMIN_HEADERS
    )
    assert missing_suite.status_code == 404
    _data(missing_suite, code=3001)