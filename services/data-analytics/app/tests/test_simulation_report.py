"""仿真评估报告生成单元测试（无 MinIO/Redis/Kafka）。"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest

from app.consumers.carla import CarlaSimulationConsumer
from app.repositories.reports import ReportRepository
from app.services.simulation import (
    SimulationReportService,
    is_terminal_status,
    render_html,
    summarize_metrics,
)


class FakeStorage:
    def __init__(self) -> None:
        self.docs: dict[str, dict[str, Any]] = {}

    async def put_json(self, key: str, payload: Mapping[str, Any]) -> None:
        self.docs[key] = dict(payload)

    async def get_json(self, key: str) -> dict[str, Any] | None:
        return self.docs.get(key)

    async def list_json(self, prefix: str, *, limit: int | None = None) -> list[tuple[str, dict[str, Any]]]:
        items = [(key, value) for key, value in self.docs.items() if key.startswith(prefix)]
        return items[:limit] if limit else items

    async def presign_get(self, key: str, expires_in: int) -> str:
        return f"https://minio/{key}?expires={expires_in}"

    async def healthcheck(self) -> bool:
        return True

    async def close(self) -> None:
        return None


def test_is_terminal_status() -> None:
    assert is_terminal_status("COMPLETED")
    assert is_terminal_status("canceled")
    assert not is_terminal_status("RUNNING")
    assert not is_terminal_status(None)


def test_summarize_metrics_extracts_safety_and_grade() -> None:
    summary = summarize_metrics(
        {
            "safety": {"collision_count": 0, "min_ttc": 4.2},
            "efficiency": {"avg_speed": 5.0},
            "comfort": {"max_acceleration": 1.2},
            "task": {"completion": 1.0},
            "success_criteria_result": {"passed": True},
            "grade": "A",
            "score": 90,
        }
    )
    assert summary["safety"]["collisions"] == 0.0
    assert summary["safety"]["min_ttc"] == 4.2
    assert summary["grade"] == "A"
    assert summary["score"] == 90.0
    assert summary["passed"] is True


def test_summarize_metrics_verdict_defaults_and_invalid_filter() -> None:
    """V1.30.0：三态缺省推导 + INVALID 原因过滤 + 数据质量透传。"""
    passed = summarize_metrics({"success_criteria_result": {"passed": True}})
    assert passed["verdict"] == "PASSED"
    assert passed["invalid_reasons"] == []
    assert passed["data_quality"] == {}

    failed = summarize_metrics({"success_criteria_result": {"passed": False}})
    assert failed["verdict"] == "FAILED"

    invalid = summarize_metrics(
        {
            "success_criteria_result": {"passed": True},
            "verdict": "invalid",
            "invalid_reasons": ["control_starved", "bogus", "control_starved"],
            "data_quality": {"streams": {"lidar": {"frames": 10}}},
        }
    )
    assert invalid["verdict"] == "INVALID"
    assert invalid["invalid_reasons"] == ["control_starved"]
    assert invalid["passed"] is False
    assert invalid["data_quality"] == {"streams": {"lidar": {"frames": 10}}}

    # M4：非法 verdict 不得静默降级为由 passed 反推 PASSED/FAILED → 告警并归 INVALID
    assert summarize_metrics({"verdict": "unknown"})["verdict"] == "INVALID"
    assert summarize_metrics({"verdict": "unknown", "success_criteria_result": {"passed": True}})[
        "verdict"
    ] == "INVALID"
    # 缺失/空白 verdict 保持 None（旧二态兼容路径）
    assert summarize_metrics({})["verdict"] is None
    assert summarize_metrics({"verdict": None, "grade": "A"})["verdict"] is None


def test_summarize_metrics_invalid_clears_grade_and_score() -> None:
    """H5：INVALID 时即使 metrics 带 grade/score 也必须归一化为 None（规范 §7.2）。"""
    summary = summarize_metrics(
        {
            "verdict": "INVALID",
            "invalid_reasons": ["control_starved"],
            "grade": "D",
            "score": 42.5,
            "success_criteria_result": {"passed": False},
        }
    )
    assert summary["verdict"] == "INVALID"
    assert summary["passed"] is False
    assert summary["grade"] is None
    assert summary["score"] is None
    assert summary["invalid_reasons"] == ["control_starved"]


def test_render_html_shows_verdict_and_invalid_reasons() -> None:
    html_text = render_html(
        {
            "report_id": "r-1",
            "sim_id": "sim-1",
            "scene_id": "scene-1",
            "sim_status": "FAILED",
            "summary": {
                "grade": None,
                "verdict": "INVALID",
                "invalid_reasons": ["control_starved"],
                "score": None,
            },
        }
    ).decode()
    assert "verdict: INVALID" in html_text
    assert "control_starved" in html_text


@pytest.mark.asyncio
async def test_generate_invalid_verdict_skips_grade_and_keeps_reasons() -> None:
    """V1.30.0/H5：grade="D" + verdict=INVALID 时报告/HTML/meta/pointer 均 grade=None。"""
    storage = FakeStorage()
    service = SimulationReportService(
        storage, ReportRepository(storage, prefix="reports"), pointer_key="eval/simulation/latest.json"
    )
    result = await service.generate(
        sim_id="sim-invalid",
        scene_id="scene-1",
        vehicle_id=None,
        status="FAILED",
        metrics={
            "success_criteria_result": {"passed": False},
            "verdict": "INVALID",
            "invalid_reasons": ["control_starved", "not_a_reason"],
            "data_quality": {"control_frames": 0},
            "grade": "D",
            "score": 88,
        },
        timestamp=1724035200.0,
    )
    assert result["verdict"] == "INVALID"
    assert result["invalid_reasons"] == ["control_starved"]
    assert result["grade"] is None
    assert result["score"] is None
    report = storage.docs[result["object_key"]]
    assert report["verdict"] == "INVALID"
    assert report["invalid_reasons"] == ["control_starved"]
    assert report["data_quality"] == {"control_frames": 0}
    assert report["summary"]["passed"] is False
    assert report["summary"]["grade"] is None
    assert report["summary"]["score"] is None
    html_text = render_html(report).decode()
    assert "verdict: INVALID" in html_text
    assert "grade: None" in html_text
    meta = storage.docs[f"reports/scene_test/{result['report_id']}.json"]
    assert meta["verdict"] == "INVALID"
    assert meta["summary"]["grade"] is None
    pointer = storage.docs["eval/simulation/latest.json"]
    assert pointer["verdict"] == "INVALID"
    assert pointer["invalid_reasons"] == ["control_starved"]
    assert pointer["grade"] is None
    assert pointer["score"] is None


@pytest.mark.asyncio
async def test_generate_writes_report_sidecar_and_pointer() -> None:
    storage = FakeStorage()
    repository = ReportRepository(storage, prefix="reports")
    service = SimulationReportService(
        storage, repository, pointer_key="eval/simulation/latest.json"
    )
    result = await service.generate(
        sim_id="sim-001",
        scene_id="scene-1",
        vehicle_id=None,
        status="COMPLETED",
        metrics={"safety": {"collision_count": 0}, "grade": "A", "score": 95},
        timestamp=1724035200.0,
    )
    assert result["report_id"] == SimulationReportService.report_id_for("sim-001")
    assert result["object_key"].startswith("scene_test/2024-08-19/")
    report = storage.docs[result["object_key"]]
    assert report["report_type"] == "scene_test"
    assert report["sim_id"] == "sim-001"
    assert report["summary"]["grade"] == "A"
    sidecar = storage.docs[f"reports/scene_test/{result['report_id']}.json"]
    assert sidecar["status"] == "ready"
    assert sidecar["sim_id"] == "sim-001"
    pointer = storage.docs["eval/simulation/latest.json"]
    assert pointer["report_id"] == result["report_id"]
    assert pointer["object_key"] == result["object_key"]
    assert "eval/simulation/sim-001.json" in storage.docs


@pytest.mark.asyncio
async def test_report_id_is_stable_for_replay() -> None:
    storage = FakeStorage()
    service = SimulationReportService(
        storage, ReportRepository(storage), pointer_key="eval/simulation/latest.json"
    )
    first = await service.generate(
        sim_id="sim-001", scene_id=None, vehicle_id=None, status="FAILED", metrics={}
    )
    second = await service.generate(
        sim_id="sim-001", scene_id=None, vehicle_id=None, status="FAILED", metrics={}
    )
    assert first["report_id"] == second["report_id"]
    assert first["object_key"] == second["object_key"]


class _FakeRedis:
    async def get(self, _key: str) -> None:
        return None

    async def lrange(self, _key: str, _start: int, _end: int) -> list[str]:
        return []


class _FakeReports:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def generate(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        return {}


@pytest.mark.asyncio
async def test_terminal_status_uses_own_group_cache_not_other_consumer_group() -> None:
    """data-analytics-carla 不能依赖 data-collector-carla 先写 Redis（两个组独立消费）。

    同一 key（sim_id）内消息有序：先到的事件/指标必须被本组缓存，终态状态到达即可生成
    完整报告，即使 Redis 中尚无 data-collector 写入的缓存。
    """
    consumer = object.__new__(CarlaSimulationConsumer)
    reports = _FakeReports()
    consumer._redis = _FakeRedis()  # type: ignore[attr-defined]
    consumer._reports = reports  # type: ignore[attr-defined]
    consumer._status_cache = {}  # type: ignore[attr-defined]
    consumer._metrics_cache = {}  # type: ignore[attr-defined]
    consumer._events_cache = {}  # type: ignore[attr-defined]

    await consumer.process(
        {
            "sim_id": "sim-1",
            "scene_id": "scene-1",
            "vehicle_id": None,
            "timestamp": 1724035200.0,
            "type": "sim_event",
            "payload": {"event": "collision"},
        },
        topic="carla.sim-1.sensor_data",
    )
    await consumer.process(
        {
            "sim_id": "sim-1",
            "scene_id": "scene-1",
            "vehicle_id": None,
            "timestamp": 1724035201.0,
            "type": "sim_metrics",
            "payload": {"safety": {"collision_count": 1}, "score": 60},
        },
        topic="carla.sim-1.sensor_data",
    )
    await consumer.process(
        {
            "sim_id": "sim-1",
            "scene_id": "scene-1",
            "vehicle_id": None,
            "timestamp": 1724035202.0,
            "type": "sim_status",
            "payload": {"status": "COMPLETED"},
        },
        topic="carla.sim-1.sensor_data",
    )

    assert len(reports.calls) == 1
    call = reports.calls[0]
    assert call["sim_id"] == "sim-1"
    assert call["status"] == "COMPLETED"
    assert call["metrics"]["score"] == 60
    assert call["events"] == [{"event": "collision"}]
