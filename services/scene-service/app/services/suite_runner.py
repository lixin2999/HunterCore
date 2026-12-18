"""测试集批量执行编排（V1.29.0，契约 scene-service.yaml ``parallel_dispatch`` / ``lease_heartbeat``）。

语义（与契约逐条对齐）：
- **分组**：按用例 map_id 分组，同地图用例连续调度并优先复用已加载地图的节点（地图亲和）；
- **确定性**：逐用例 seed = hash(suite_id + case_key)（SHA-256 前 8 字节，截断到 signed 63bit），
  同用例同种子可复现；仿真端据此重置随机种子与控制器内部状态；
- **选点**：sim_nodes 注册表按「空闲容量降序 → node_id 升序」+ 地图声明过滤（复用
  node_dispatch.node_selection 语义），并叠加本 run 在途实例计数（心跳回写有滞后）；
- **busy 策略**：无空闲节点/下发 5001 不失败 —— item 置 PREPARING + 指数退避重排队
  （retry_count 上限 10），替代粗粒度 is busy 阻塞；
- **租约**：lease_deadline = 下发时刻 + 用例 timeout + 宽限；巡检超时未终态 → 强制 stop +
  CLEANUP 幂等回收 → 重排队或 FAILED；
- **状态机**：run 级 status 与 item 级 phase 共用 SuiteRunPhase（enums.md §12）；
- **结果引用**：item.result 存仿真端 eval 摘要 + 产物/回放包 MinIO 指针（透传，不重写）。

下发复用 ``SimRuntimeBackend``（direct / node 两模式无分支）；本服务不创建 VIL 车辆会话
（suite 批量回归以 SIL 为主；VIL 模式仅透传 calib_version 供仿真端阻断校验）。
"""
from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from hunter_common.exceptions import (
    InvalidParameterError,
    ResourceNotFoundError,
    ServiceUnavailableError,
)
from hunter_common.logging import get_logger

from app.config import Settings
from app.models.scene_engine import (
    SuiteItem,
    SuiteRun,
    SuiteRunItem,
    SuiteRunPhase,
    SuiteRunVerdict,
)
from app.repositories.carla import ACTIVE_STATUSES
from app.repositories.engine import (
    ConcreteScenarioRepository,
    SuiteRepository,
    TestCaseRepository,
)
from app.repositories.sim_dispatch import SimRuntimeBackend
from app.repositories.sim_nodes import SimNodeStore
from app.repositories.simulations import TopicProvisioner, carla_topic_names
from app.repositories.suite_runs import SuiteRunRepository
from app.schemas.engine import SuiteRunRequest
from app.services.sim_status import to_platform_status
from app.services.simulation import ACTION_SEMANTICS_EXPECTATION, SPAWN_SEMANTICS_RELATIVE

logger = get_logger("app.services.suite_runner")

#: 具体场景条目缺省执行超时（test_case 条目用自身 timeout_seconds）
DEFAULT_ITEM_TIMEOUT_SECONDS = 300
#: busy 重排队指数退避基数/上限（秒）
BACKOFF_BASE_SECONDS = 1.0
BACKOFF_CAP_SECONDS = 60.0
#: retry_count 上限（与 09_suite_runs.sql CHECK 一致）
MAX_RETRIES = 10
#: 租约宽限（秒）：覆盖仿真端 PREPARING/CLEANUP 阶段开销
LEASE_GRACE_SECONDS = 30
#: 调度巡检间隔（秒）
POLL_INTERVAL_SECONDS = 0.5

#: item 终态集合（run 计数器与收尾判定共用）
_TERMINAL_PHASES = frozenset({SuiteRunPhase.COMPLETED, SuiteRunPhase.FAILED})

#: V1.30.0 INVALID 原因受控词表（与 HUNTER仿真数据接口规范 §7.1 / carla_sensor_data.schema.json 一致）
INVALID_REASONS: tuple[str, ...] = (
    "seq_gap",
    "stream_stalled",
    "clock_stalled",
    "clock_regressed",
    "control_starved",
    "barrier_miss",
    "calibration_mismatch",
    "first_control_timeout",
    "data_barrier_timeout",
)
_VERDICT_VALUES = frozenset(item.value for item in SuiteRunVerdict)


def _normalize_verdict(value: Any) -> str | None:
    """归一化三态判定（仅接受白名单值，非法/缺失返回 None）。"""
    if isinstance(value, SuiteRunVerdict):
        return value.value
    if isinstance(value, str):
        upper = value.strip().upper()
        if upper in _VERDICT_VALUES:
            return upper
    return None


def _normalize_invalid_reasons(value: Any) -> list[str]:
    """过滤为受控词表内的去重原因列表（保持输入顺序）。"""
    if not isinstance(value, (list, tuple)):
        return []
    out: list[str] = []
    for item in value:
        if isinstance(item, str) and item in INVALID_REASONS and item not in out:
            out.append(item)
    return out


def derive_seed(suite_id: UUID | str, case_key: str) -> int:
    """确定性种子派生：SHA-256(suite_id + ":" + case_key) 前 8 字节 → signed 63bit。

    不用内置 ``hash()``（进程盐随机化，跨重启不可复现）；截断到正数域避免
    BigInteger 符号边界与仿真端 ``random.seed`` 负值口径差异。
    """
    digest = hashlib.sha256(f"{suite_id}:{case_key}".encode()).digest()
    return int.from_bytes(digest[:8], "big") & 0x7FFF_FFFF_FFFF_FFFF


def _map_id_of(scene_config: dict[str, Any]) -> str:
    """场景配置 → 地图分组键（缺失/结构异常 = 空串，未解析地图）。"""
    map_section = scene_config.get("map")
    if not isinstance(map_section, dict):
        return ""
    return str(map_section.get("map_id") or "").strip()


@dataclass
class _ItemState:
    """调度器内存态（写穿透到 suite_run_items；GET 端点读 DB，不依赖本态）。"""

    item_id: str
    case_key: str
    ref_id: str
    item_type: str
    map_id: str
    seed: int
    scene_name: str
    scene_config: dict[str, Any]
    timeout_seconds: int
    phase: SuiteRunPhase = SuiteRunPhase.IDLE
    node_id: str | None = None
    instance_id: str | None = None
    sim_id: str | None = None
    lease_deadline: float | None = None
    retry_count: int = 0
    grade: str | None = None
    verdict: str | None = None
    invalid_reasons: list[str] = field(default_factory=list)
    result: dict[str, Any] = field(default_factory=dict)
    error_message: str | None = None
    next_attempt_at: float = 0.0


class SuiteRunnerService:
    """测试集批量执行：创建快照账本 + 后台并发调度 + 租约回收。"""

    def __init__(
        self,
        suites: SuiteRepository,
        runs: SuiteRunRepository,
        testcases: TestCaseRepository,
        concrete: ConcreteScenarioRepository,
        settings: Settings,
        *,
        backend: SimRuntimeBackend,
        store: SimNodeStore | None = None,
        topics: TopicProvisioner | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        poll_interval_seconds: float = POLL_INTERVAL_SECONDS,
        lease_grace_seconds: float = LEASE_GRACE_SECONDS,
    ) -> None:
        self._suites = suites
        self._runs = runs
        self._testcases = testcases
        self._concrete = concrete
        self._settings = settings
        self._backend = backend
        self._store = store
        self._topics = topics
        self._clock = clock
        self._sleep = sleep
        self._poll_interval = max(0.0, poll_interval_seconds)
        self._lease_grace = max(0.0, lease_grace_seconds)

    # =================================================================
    # 创建 / 查询
    # =================================================================

    async def create_run(
        self, suite_id: UUID, request: SuiteRunRequest, user_id: str
    ) -> SuiteRun:
        """快照当前条目创建批量执行（未锁定也可执行；空集/非法引用 → 2001）。"""
        suite = await self._suites.get(suite_id)
        if suite is None:
            raise ResourceNotFoundError("测试集不存在", details={"suite_id": str(suite_id)})
        rows = await self._suites.list_items(suite_id)
        if request.item_ids:
            wanted = set(request.item_ids)
            unknown = wanted - {row.item_id for row in rows}
            if unknown:
                raise InvalidParameterError(
                    "item_ids 含测试集不存在的条目", details={"unknown": sorted(unknown)}
                )
            rows = [row for row in rows if row.item_id in wanted]
        if not rows:
            raise InvalidParameterError(
                "测试集为空，无可执行条目", details={"suite_id": str(suite_id)}
            )
        mode = request.mode.value
        if mode == "vil" and not (request.calib_version or "").strip():
            raise InvalidParameterError(
                "VIL 批量执行必须提供 calib_version（仿真端阻断校验依据）",
                details={"suite_id": str(suite_id)},
            )

        states: list[_ItemState] = []
        for row in rows:
            states.append(await self._resolve_item(suite_id, row))

        map_groups: dict[str, list[str]] = {}
        for state in states:
            map_groups.setdefault(state.map_id, []).append(state.item_id)
        name = request.name or f"{suite.name}-run-{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}"
        config = {
            "mode": mode,
            "max_parallel": request.max_parallel,
            "node_ids": list(request.node_ids or []),
            "calib_version": (request.calib_version or "").strip(),
            "map_groups": map_groups,
            "item_timeouts": {state.item_id: state.timeout_seconds for state in states},
            "seed_policy": "sha256(suite_id:case_key)[:8] & 0x7FFFFFFFFFFFFFFF",
        }
        run = await self._runs.create_with_items(
            {
                "suite_id": suite_id,
                "name": name[:128],
                "status": SuiteRunPhase.PREPARING,
                "mode": mode,
                "total_items": len(states),
                "config": config,
                "created_by": user_id,
            },
            [
                {
                    "item_id": state.item_id,
                    "case_key": state.case_key,
                    "ref_id": state.ref_id,
                    "item_type": state.item_type,
                    "map_id": state.map_id,
                    "seed": state.seed,
                    "phase": SuiteRunPhase.IDLE,
                }
                for state in states
            ],
        )
        logger.info(
            "suite_run_created",
            run_id=str(run.run_id),
            suite_id=str(suite_id),
            total_items=len(states),
            map_groups={key: len(value) for key, value in map_groups.items()},
            mode=mode,
        )
        return run

    async def _resolve_item(self, suite_id: UUID, row: SuiteItem) -> _ItemState:
        """条目 → 可执行快照（case_key / map_id / scene_config / timeout）。"""
        item_type = str(getattr(row.item_type, "value", row.item_type))
        if item_type == "test_case":
            case = await self._testcases.get_by_key(row.ref_id)
            if case is None:
                try:
                    case = await self._testcases.get(UUID(row.ref_id))
                except ValueError:
                    case = None
            if case is None:
                raise InvalidParameterError(
                    "条目引用的测试用例不存在", details={"item_id": row.item_id, "ref_id": row.ref_id}
                )
            if case.scenario_id is None:
                raise InvalidParameterError(
                    "测试用例未绑定具体场景，无法下发",
                    details={"item_id": row.item_id, "case_key": case.case_key},
                )
            scenario = await self._concrete.get(case.scenario_id)
            if scenario is None:
                raise InvalidParameterError(
                    "测试用例绑定的具体场景不存在",
                    details={"item_id": row.item_id, "scenario_id": str(case.scenario_id)},
                )
            case_key = str(case.case_key)
            timeout = int(case.timeout_seconds)
            scene_name = str(case.name)
        else:
            try:
                scenario = await self._concrete.get(UUID(row.ref_id))
            except ValueError as exc:
                raise InvalidParameterError(
                    "concrete_scenario 的 ref_id 必须是 UUID",
                    details={"item_id": row.item_id, "ref_id": row.ref_id},
                ) from exc
            if scenario is None:
                raise InvalidParameterError(
                    "条目引用的具体场景不存在",
                    details={"item_id": row.item_id, "ref_id": row.ref_id},
                )
            case_key = str(row.item_id)
            timeout = DEFAULT_ITEM_TIMEOUT_SECONDS
            scene_name = str(scenario.name)
        scene_config = dict(scenario.scene_config or {})
        if not scene_config:
            raise InvalidParameterError(
                "具体场景缺少可渲染 scene_config",
                details={"item_id": row.item_id, "scenario_id": str(scenario.scenario_id)},
            )
        return _ItemState(
            item_id=str(row.item_id),
            case_key=case_key,
            ref_id=str(row.ref_id),
            item_type=item_type,
            map_id=_map_id_of(scene_config),
            seed=derive_seed(suite_id, case_key),
            scene_name=scene_name,
            scene_config=scene_config,
            timeout_seconds=timeout,
        )

    async def get_run(self, run_id: UUID) -> tuple[SuiteRun, list[SuiteRunItem]]:
        run = await self._runs.get(run_id)
        if run is None:
            raise ResourceNotFoundError("批量执行不存在", details={"run_id": str(run_id)})
        return run, await self._runs.list_items(run_id)

    async def list_runs(
        self, suite_id: UUID, *, page: int, page_size: int
    ) -> tuple[list[SuiteRun], int]:
        if await self._suites.get(suite_id) is None:
            raise ResourceNotFoundError("测试集不存在", details={"suite_id": str(suite_id)})
        return await self._runs.list_page(suite_id, page=page, page_size=page_size)

    async def reconcile_runs(self) -> int:
        """启动对账：服务重启后调度协程已丢失，非终态 run/item 统一置 ERROR（可重新提交）。"""
        active = await self._runs.list_active_runs()
        for run in active:
            for item in await self._runs.list_items(run.run_id):
                if item.phase not in _TERMINAL_PHASES:
                    await self._runs.update_item(
                        run.run_id,
                        item.item_id,
                        phase=SuiteRunPhase.ERROR,
                        error_message="服务重启中断调度（启动对账）",
                    )
            await self._runs.update_run(
                run.run_id,
                status=SuiteRunPhase.ERROR,
                error_message="服务重启中断调度（启动对账），请重新提交",
            )
        if active:
            logger.warning("suite_runs_reconciled", count=len(active))
        return len(active)

    # =================================================================
    # 后台调度（BackgroundTasks 触发；单协程巡检，并发度 = 在途实例数）
    # =================================================================

    async def execute_run(self, run_id: UUID) -> None:
        run = await self._runs.get(run_id)
        if run is None:
            return
        config = dict(run.config or {})
        states = {
            item.item_id: self._state_from_row(item, config)
            for item in await self._runs.list_items(run_id)
        }
        max_parallel = max(1, int(config.get("max_parallel") or 2))
        allowed = {str(node_id) for node_id in config.get("node_ids") or []}
        affinity: dict[str, str] = {}
        try:
            await self._runs.update_run(run_id, status=SuiteRunPhase.RUNNING)
            while True:
                now = self._clock()
                await self._poll_inflight(run, states, now)
                inflight = sum(1 for s in states.values() if s.phase == SuiteRunPhase.RUNNING)
                pending = sorted(
                    (
                        s
                        for s in states.values()
                        if s.phase in (SuiteRunPhase.IDLE, SuiteRunPhase.PREPARING)
                        and s.next_attempt_at <= now
                    ),
                    # 地图分组连续调度（亲和）；同组内 item_id 升序保证确定性
                    key=lambda s: (s.map_id, s.item_id),
                )
                for state in pending:
                    if inflight >= max_parallel:
                        break
                    node_id = await self._select_node(
                        map_id=state.map_id, allowed=allowed, prefer=affinity.get(state.map_id),
                        now=now, states=states,
                    )
                    if node_id is None:
                        await self._requeue(run, state, reason="节点 busy/无可用节点", now=now)
                        continue
                    dispatched = await self._dispatch(run, state, node_id=node_id, config=config)
                    if dispatched:
                        inflight += 1
                        if state.map_id and node_id:
                            affinity[state.map_id] = node_id
                if all(s.phase in _TERMINAL_PHASES for s in states.values()):
                    break
                await self._sleep(self._poll_interval)
            await self._finalize_run(run, states)
        except Exception as exc:
            logger.exception("suite_run_scheduler_failed", run_id=str(run_id))
            await self._runs.update_run(
                run_id, status=SuiteRunPhase.ERROR, error_message=f"{type(exc).__name__}: 调度器异常"
            )

    @staticmethod
    def _state_from_row(item: SuiteRunItem, config: dict[str, Any]) -> _ItemState:
        timeouts = config.get("item_timeouts") or {}
        return _ItemState(
            item_id=str(item.item_id),
            case_key=str(item.case_key),
            ref_id=str(item.ref_id),
            item_type=str(getattr(item.item_type, "value", item.item_type)),
            map_id=str(item.map_id or ""),
            seed=int(item.seed),
            scene_name=str(item.case_key),
            scene_config={},
            timeout_seconds=int(timeouts.get(item.item_id, DEFAULT_ITEM_TIMEOUT_SECONDS)),
            phase=SuiteRunPhase(str(getattr(item.phase, "value", item.phase))),
            node_id=item.node_id,
            instance_id=item.instance_id,
            retry_count=int(item.retry_count),
            grade=item.grade,
            verdict=_normalize_verdict(item.verdict),
            invalid_reasons=_normalize_invalid_reasons(item.invalid_reasons),
            result=dict(item.result or {}),
            error_message=item.error_message,
        )

    async def _select_node(
        self,
        *,
        map_id: str,
        allowed: set[str],
        prefer: str | None,
        now: float,
        states: dict[str, _ItemState],
    ) -> str | None:
        """容量 + 地图亲和选点（node_dispatch.node_selection 语义 + 本 run 在途计数）。

        direct 模式（store=None）返回空串：单端点无节点概念，busy 由仿真端
        EnginePool 重排队兜底。无空闲容量返回 None（调用方重排队，不失败）。
        """
        if self._store is None:
            return ""
        inflight_counts: dict[str, int] = {}
        for state in states.values():
            if state.phase == SuiteRunPhase.RUNNING and state.node_id:
                inflight_counts[state.node_id] = inflight_counts.get(state.node_id, 0) + 1
        candidates: list[tuple[str, int]] = []
        for node in await self._store.list_nodes(online_only=True, now=now):
            node_id = str(node.get("node_id") or "")
            if allowed and node_id not in allowed:
                continue
            maps = node.get("maps")
            declared = (
                tuple(str(m) for m in maps if str(m).strip()) if isinstance(maps, list) else ()
            )
            if map_id and declared and map_id not in declared:
                continue
            capacity = node.get("capacity")
            capacity = capacity if isinstance(capacity, int) and not isinstance(capacity, bool) else 1
            running = node.get("running_instance_ids")
            busy = (len(running) if isinstance(running, list) else 0) + inflight_counts.get(node_id, 0)
            candidates.append((node_id, max(0, capacity - busy)))
        if not candidates:
            return None
        if prefer:
            for node_id, free in candidates:
                if node_id == prefer and free > 0:
                    return node_id
        candidates.sort(key=lambda pair: (-pair[1], pair[0]))
        node_id, free = candidates[0]
        return node_id if free > 0 else None

    async def _dispatch(
        self, run: SuiteRun, state: _ItemState, *, node_id: str, config: dict[str, Any]
    ) -> bool:
        """下发单用例：Topic → create_instance（契约字段透传）→ submit_scenario。"""
        # 场景配置在创建快照时未落库（体积大），下发前按 ref 重解析
        try:
            resolved = await self._resolve_dispatch_config(state)
        except InvalidParameterError as exc:
            await self._fail_item(run, state, error=str(exc))
            return False
        sim_id = f"sim-{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}-{uuid4().hex[:8]}"
        vil_topic, sensor_topic = carla_topic_names(sim_id)
        mode = str(config.get("mode") or "sil")
        calib_version = str(config.get("calib_version") or "")
        instance = None
        try:
            if self._topics is not None:
                await self._topics.ensure_session(sim_id)
            instance = await self._backend.create_instance(
                scene_id=state.ref_id,
                scene_name=state.scene_name,
                scene_config={
                    **resolved,
                    "spawn_semantics": SPAWN_SEMANTICS_RELATIVE,
                    "action_semantics": ACTION_SEMANTICS_EXPECTATION,
                },
                sim_id=sim_id,
                mode=mode,
                vil={"calibration": {"calib_version": calib_version}} if calib_version else None,
                kafka={"vil_state_topic": vil_topic, "sensor_data_topic": sensor_topic},
                run_id=str(run.run_id),
                seed=state.seed,
                calib_version=calib_version or None,
                case_key=state.case_key,
                prefer_node_id=node_id or None,
            )
            await self._backend.submit_scenario(
                instance.instance_id,
                {
                    "sim_id": sim_id,
                    "scene_id": state.ref_id,
                    "scene_config": resolved,
                    "mode": mode,
                    "kafka": {"vil_state_topic": vil_topic, "sensor_data_topic": sensor_topic},
                },
            )
        except ServiceUnavailableError as exc:
            # busy / 节点离线 / 管理 API 不可达：重排队而非失败（契约 busy_policy）
            await self._stop_orphan(instance)
            await self._requeue(run, state, reason=f"下发不可用：{exc.message}", now=self._clock())
            return False
        except Exception as exc:  # noqa: BLE001 - 下发兜底：单用例意外异常置 FAILED，不拖垮整 run
            await self._stop_orphan(instance)
            await self._fail_item(run, state, error=f"{type(exc).__name__}: 下发失败")
            return False
        state.phase = SuiteRunPhase.RUNNING
        state.node_id = node_id or None
        state.instance_id = instance.instance_id
        state.sim_id = sim_id
        state.lease_deadline = self._clock() + state.timeout_seconds + self._lease_grace
        state.error_message = None
        await self._persist_item(run, state)
        logger.info(
            "suite_item_dispatched",
            run_id=str(run.run_id),
            item_id=state.item_id,
            node_id=node_id or None,
            sim_instance_id=instance.instance_id,
            seed=state.seed,
        )
        return True

    async def _resolve_dispatch_config(self, state: _ItemState) -> dict[str, Any]:
        """按 ref 重读具体场景配置（快照账本只存引用，配置以当前库值为准）。"""
        if state.item_type == "test_case":
            case = await self._testcases.get_by_key(state.ref_id)
            if case is None:
                try:
                    case = await self._testcases.get(UUID(state.ref_id))
                except ValueError:
                    case = None
            scenario_id = case.scenario_id if case is not None else None
        else:
            try:
                scenario_id = UUID(state.ref_id)
            except ValueError:
                scenario_id = None
        scenario = await self._concrete.get(scenario_id) if scenario_id is not None else None
        if scenario is None or not scenario.scene_config:
            raise InvalidParameterError(
                "条目引用的具体场景已不可用", details={"item_id": state.item_id}
            )
        state.scene_name = str(scenario.name)
        return dict(scenario.scene_config)

    async def _stop_orphan(self, instance: Any) -> None:
        """create 成功但 submit 失败：先 stop 已建实例再重排队，避免孤儿（幂等）。"""
        if instance is None:
            return
        try:
            await self._backend.stop_instance(instance.instance_id)
        except (ServiceUnavailableError, ResourceNotFoundError):
            pass

    async def _poll_inflight(
        self, run: SuiteRun, states: dict[str, _ItemState], now: float
    ) -> None:
        """在途实例巡检：终态收结果；租约超时强制回收（CLEANUP 幂等路径）。"""
        for state in states.values():
            if state.phase != SuiteRunPhase.RUNNING or not state.instance_id:
                continue
            if state.lease_deadline is not None and now > state.lease_deadline:
                await self._cleanup_item(run, state, reason="租约超时未终态")
                continue
            try:
                snapshot = await self._backend.get_instance(state.instance_id)
            except ResourceNotFoundError:
                await self._cleanup_item(run, state, reason="实例已消失（节点回收/重启）")
                continue
            except ServiceUnavailableError:
                continue  # 节点短暂不可达：下一轮再查，租约兜底
            if to_platform_status(snapshot.status).value in ACTIVE_STATUSES:
                continue
            await self._complete_item(run, state, snapshot_data=dict(snapshot.data),
                                      status=str(snapshot.status))

    async def _complete_item(
        self, run: SuiteRun, state: _ItemState, *, snapshot_data: dict[str, Any], status: str
    ) -> None:
        """终态收结果：eval 摘要 +  grade + 产物/回放包引用（透传仿真端指针）。"""
        data = snapshot_data
        try:
            result_snapshot = await self._backend.get_result(state.instance_id or "")
            data = dict(result_snapshot.data) or data
            status = str(result_snapshot.status) or status
        except (ResourceNotFoundError, ServiceUnavailableError):
            pass  # 结果接口短暂不可用：以进度快照为准，不阻断收尾
        evaluation = data.get("evaluation") if isinstance(data.get("evaluation"), dict) else {}
        grade = evaluation.get("grade") or data.get("grade")
        grade = str(grade) if grade in ("S", "A", "B", "C", "D") else None
        # V1.30.0（M5）：三态判定 + INVALID 原因透传（受控词表过滤去重；INVALID 不入等级统计）
        verdict = _normalize_verdict(evaluation.get("verdict") or data.get("verdict"))
        raw_reasons = evaluation.get("invalid_reasons")
        if not isinstance(raw_reasons, list):
            raw_reasons = data.get("invalid_reasons")
        invalid_reasons = _normalize_invalid_reasons(raw_reasons)
        if verdict == SuiteRunVerdict.INVALID.value:
            grade = None
        platform_status = to_platform_status(status).value
        success = data.get("success")
        completed = platform_status == "succeeded" and success is not False
        state.phase = SuiteRunPhase.COMPLETED if completed else SuiteRunPhase.FAILED
        state.grade = grade
        state.verdict = verdict
        state.invalid_reasons = invalid_reasons
        state.result = {
            key: value
            for key, value in {
                "sim_id": state.sim_id,
                "sim_instance_id": state.instance_id,
                "evaluation": evaluation or None,
                "success": success,
                "success_criteria_result": data.get("success_criteria_result"),
                "artifacts": data.get("artifacts"),
                "replay_bundle": data.get("replay_bundle"),
                "verdict": verdict,
                "invalid_reasons": invalid_reasons,
            }.items()
            if value is not None
        }
        state.error_message = None if completed else str(
            data.get("message") or data.get("failure_reason") or f"仿真终态 {platform_status}"
        )[:300]
        state.lease_deadline = None
        await self._persist_item(run, state)
        await self._delete_topics(state.sim_id)
        await self._refresh_counters(run)

    async def _cleanup_item(self, run: SuiteRun, state: _ItemState, *, reason: str) -> None:
        """幂等清理：强制 stop（best effort）→ CLEANUP → 重排队或 FAILED。"""
        state.phase = SuiteRunPhase.CLEANUP
        await self._persist_item(run, state)
        if state.instance_id:
            try:
                await self._backend.stop_instance(state.instance_id)
            except (ServiceUnavailableError, ResourceNotFoundError):
                pass  # 节点已离线/实例已回收：stop 幂等语义，无需重试
        await self._delete_topics(state.sim_id)
        state.instance_id = None
        state.sim_id = None
        state.lease_deadline = None
        await self._requeue(run, state, reason=reason, now=self._clock())

    async def _requeue(self, run: SuiteRun, state: _ItemState, *, reason: str, now: float) -> None:
        """busy/回收重排队：PREPARING + 指数退避；retry_count 到上限 → FAILED。"""
        if state.retry_count >= MAX_RETRIES:
            await self._fail_item(run, state, error=f"{reason}（重试 {MAX_RETRIES} 次仍失败）")
            return
        state.retry_count += 1
        state.phase = SuiteRunPhase.PREPARING
        state.error_message = reason[:300]
        state.next_attempt_at = now + min(
            BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * (2 ** (state.retry_count - 1))
        )
        await self._persist_item(run, state)
        logger.info(
            "suite_item_requeued",
            run_id=str(run.run_id),
            item_id=state.item_id,
            retry_count=state.retry_count,
            reason=reason,
        )

    async def _fail_item(self, run: SuiteRun, state: _ItemState, *, error: str) -> None:
        state.phase = SuiteRunPhase.FAILED
        state.error_message = error[:300]
        state.lease_deadline = None
        await self._persist_item(run, state)
        await self._refresh_counters(run)

    async def _persist_item(self, run: SuiteRun, state: _ItemState) -> None:
        await self._runs.update_item(
            run.run_id,
            state.item_id,
            phase=state.phase,
            node_id=state.node_id,
            instance_id=state.instance_id,
            lease_deadline=(
                datetime.fromtimestamp(state.lease_deadline, tz=UTC)
                if state.lease_deadline is not None
                else None
            ),
            retry_count=state.retry_count,
            grade=state.grade,
            verdict=state.verdict,
            invalid_reasons=list(state.invalid_reasons),
            result=state.result,
            error_message=state.error_message,
        )

    async def _refresh_counters(self, run: SuiteRun) -> None:
        """按 DB item 终态重算 run 计数器（不依赖内存态，重启/并发安全）。"""
        items = await self._runs.list_items(run.run_id)
        completed = sum(1 for item in items if item.phase == SuiteRunPhase.COMPLETED)
        failed = sum(1 for item in items if item.phase == SuiteRunPhase.FAILED)
        await self._runs.update_run(
            run.run_id, completed_items=completed, failed_items=failed
        )

    async def _finalize_run(self, run: SuiteRun, states: dict[str, _ItemState]) -> None:
        await self._refresh_counters(run)
        row = await self._runs.get(run.run_id)
        failed = int(row.failed_items) if row is not None else 0
        total = int(row.total_items) if row is not None else len(states)
        status = SuiteRunPhase.COMPLETED if failed == 0 else SuiteRunPhase.FAILED
        await self._runs.update_run(
            run.run_id,
            status=status,
            error_message=f"{failed}/{total} 用例失败" if failed else None,
        )
        logger.info(
            "suite_run_finished", run_id=str(run.run_id), status=status.value, failed=failed
        )

    async def _delete_topics(self, sim_id: str | None) -> None:
        if not sim_id or self._topics is None:
            return
        try:
            await self._topics.delete_session(sim_id)
        except Exception:  # noqa: BLE001 - topic 删除失败仅告警，不阻断收尾（残留由巡检清理）
            logger.warning("suite_item_topic_delete_failed", sim_id=sim_id)


__all__ = ["SuiteRunnerService", "derive_seed"]