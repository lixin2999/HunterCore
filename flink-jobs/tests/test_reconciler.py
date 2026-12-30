"""Flink 作业对账侧车单测（V1.30.8）：逻辑打桩 + compose/install/提交脚本静态对账。

背景：compose 单机 Flink 无 HA，``flink-jm`` 容器重启/重建后 JobGraph 全丢，
三个作业消费组随之消失、``analytics:ingest_latency`` 键过期。侧车 ``flink-job-reconciler``
周期对账并自动重提；本用例不依赖 Docker/PyFlink，全部经注入的 fetcher/submitter 驱动。
"""
from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml
from hunter_flink import reconciler
from hunter_flink.reconciler import (
    JOB_SPECS,
    TERMINAL_STATES,
    JobReconciler,
    _env_float,
    build_reconciler_from_env,
    present_job_names,
    submit_job,
)

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "infra" / "deploy" / "docker-compose.yml"
INSTALL_SH = ROOT / "scripts" / "install.sh"
SUBMIT_SH = ROOT / "scripts" / "submit-flink-jobs.sh"


def _payload(*jobs: tuple[str, str]) -> dict[str, Any]:
    return {"jobs": [{"name": name, "state": state} for name, state in jobs]}


# =====================================================================
# 1) 存在性判定 / 缺失清单
# =====================================================================


@pytest.mark.parametrize(
    "state",
    ["RUNNING", "INITIALIZING", "CREATED", "RESTARTING", "RECONCILING", "FAILING", "CANCELLING", "SUSPENDED"],
)
def test_non_terminal_state_counts_as_present(state: str) -> None:
    """RUNNING 与各类过渡态均视为存在，避免过渡期重复提交造成同名双跑。"""
    assert present_job_names(_payload(("driving_anomaly_detection", state))) == {
        "driving_anomaly_detection"
    }


@pytest.mark.parametrize("state", sorted(TERMINAL_STATES))
def test_terminal_state_is_missing(state: str) -> None:
    assert present_job_names(_payload(("driving_anomaly_detection", state))) == set()


def test_same_name_with_one_running_is_present() -> None:
    payload = _payload(
        ("driving_anomaly_detection", "FAILED"),
        ("driving_anomaly_detection", "RUNNING"),
    )
    assert "driving_anomaly_detection" in present_job_names(payload)


def test_invalid_payload_raises() -> None:
    with pytest.raises(ValueError, match="jobs 列表"):
        present_job_names({"jobs": "not-a-list"})


def test_missing_specs_uses_fetcher_when_payload_omitted() -> None:
    called: list[str] = []
    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        jobs_fetcher=lambda url: called.append(url) or _payload(("driving_anomaly_detection", "RUNNING")),
    )
    missing = r.missing_specs()
    assert called == ["http://flink-jm:8081"]
    assert [name for _, name in missing] == [
        "algorithm_performance_monitor",
        "data_quality_monitor_ingest_latency",
    ]


# =====================================================================
# 2) tick：只补缺失、终态重提、REST 不可达容错、逐作业退避
# =====================================================================


def test_tick_submits_only_missing_jobs() -> None:
    submitted: list[str] = []
    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        jobs_fetcher=lambda _url: _payload(("driving_anomaly_detection", "RUNNING")),
        submitter=lambda module: submitted.append(module) or True,
        clock=lambda: 100.0,
    )
    attempted = r.tick()
    assert submitted == [
        "hunter_flink.algorithm_performance_job",
        "hunter_flink.ingest_latency_job",
    ]
    assert attempted == ["algorithm_performance_monitor", "data_quality_monitor_ingest_latency"]


def test_tick_submits_nothing_when_all_running() -> None:
    submitted: list[str] = []
    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        jobs_fetcher=lambda _url: _payload(*[(name, "RUNNING") for _, name in JOB_SPECS]),
        submitter=lambda module: submitted.append(module) or True,
        clock=lambda: 100.0,
    )
    assert r.tick() == []
    assert submitted == []


def test_terminal_job_is_resubmitted() -> None:
    submitted: list[str] = []
    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        specs=(("hunter_flink.detection_job", "driving_anomaly_detection"),),
        jobs_fetcher=lambda _url: _payload(("driving_anomaly_detection", "FAILED")),
        submitter=lambda module: submitted.append(module) or True,
        clock=lambda: 100.0,
    )
    assert r.tick() == ["driving_anomaly_detection"]
    assert submitted == ["hunter_flink.detection_job"]


def test_rest_error_is_swallowed_until_next_tick() -> None:
    submitted: list[str] = []

    def boom(_url: str) -> dict[str, Any]:
        raise ConnectionError("JM starting")

    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        jobs_fetcher=boom,
        submitter=lambda module: submitted.append(module) or True,
    )
    assert r.tick() == []
    assert submitted == []


def test_backoff_prevents_storm_and_resets_when_job_seen() -> None:
    now = [0.0]
    jobs: dict[str, Any] = {"jobs": []}
    outcomes = [False, True]
    calls: list[str] = []

    def submit(module: str) -> bool:
        calls.append(module)
        return outcomes.pop(0) if outcomes else True

    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        specs=(("mod", "job"),),
        jobs_fetcher=lambda _url: jobs,
        submitter=submit,
        clock=lambda: now[0],
        retry_seconds=60.0,
        retry_max_seconds=600.0,
    )
    # 第一次失败：计 1 次失败，60s 内不再重试
    assert r.tick() == ["job"]
    assert r.failures == {"job": 1}
    now[0] = 30.0
    assert r.tick() == []
    assert calls == ["mod"]
    # 60s 到点重试（成功）：连续第 2 次 ⇒ 下次间隔 120s（退避到 180s）
    now[0] = 60.0
    assert r.tick() == ["job"]
    assert calls == ["mod", "mod"]
    assert r.failures == {"job": 2}
    now[0] = 120.0
    assert r.tick() == []
    # 作业恢复 RUNNING：清零退避；再次丢失时可立即重提
    now[0] = 180.0
    jobs["jobs"] = [{"name": "job", "state": "RUNNING"}]
    assert r.tick() == []
    assert r.failures == {}
    assert r.next_attempt_at == {}
    jobs["jobs"] = []
    assert r.tick() == ["job"]
    assert calls == ["mod", "mod", "mod"]


def test_backoff_caps_at_maximum() -> None:
    now = [0.0]
    r = JobReconciler(
        jobs_url="http://flink-jm:8081",
        rpc="flink-jm:8081",
        specs=(("mod", "job"),),
        jobs_fetcher=lambda _url: {"jobs": []},
        submitter=lambda _module: False,
        clock=lambda: now[0],
        retry_seconds=60.0,
        retry_max_seconds=150.0,
    )
    r.tick()  # 第 1 次：间隔 min(150, 60) = 60 ⇒ next=60
    assert r.next_attempt_at["job"] == 60.0
    now[0] = 60.0
    r.tick()  # 第 2 次：间隔 min(150, 120) = 120 ⇒ next=180
    assert r.next_attempt_at["job"] == 180.0
    now[0] = r.next_attempt_at["job"]
    r.tick()  # 第 3 次：间隔 min(150, 240) = 150（封顶）⇒ next=330
    assert r.next_attempt_at["job"] == 330.0


# =====================================================================
# 3) 提交命令与环境变量解析
# =====================================================================


def test_submit_job_builds_expected_command() -> None:
    calls: list[list[str]] = []

    def fake_run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        return subprocess.CompletedProcess(command, 0, stdout="Job has been submitted", stderr="")

    assert submit_job("hunter_flink.detection_job", "flink-jm:8081", run=fake_run) is True
    assert calls == [
        ["flink", "run", "-d", "-m", "flink-jm:8081", "-pym", "hunter_flink.detection_job"]
    ]


def test_submit_job_returns_false_on_nonzero_or_exception() -> None:
    def failing(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="Caused by: boom")

    def raising(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        raise OSError("flink binary missing")

    assert submit_job("m", "flink-jm:8081", run=failing) is False
    assert submit_job("m", "flink-jm:8081", run=raising) is False


def test_env_float_default_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HC_TEST_INTERVAL", raising=False)
    assert _env_float("HC_TEST_INTERVAL", 30.0) == 30.0
    monkeypatch.setenv("HC_TEST_INTERVAL", "   ")
    assert _env_float("HC_TEST_INTERVAL", 30.0) == 30.0
    monkeypatch.setenv("HC_TEST_INTERVAL", "5")
    assert _env_float("HC_TEST_INTERVAL", 30.0) == 5.0
    monkeypatch.setenv("HC_TEST_INTERVAL", "abc")
    with pytest.raises(ValueError, match="不是数字"):
        _env_float("HC_TEST_INTERVAL", 30.0)
    monkeypatch.setenv("HC_TEST_INTERVAL", "0")
    with pytest.raises(ValueError, match="必须 ≥"):
        _env_float("HC_TEST_INTERVAL", 30.0)


def test_build_from_env_defaults_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "FLINK_JOBMANAGER_URL",
        "FLINK_JOBMANAGER_RPC",
        "FLINK_RECONCILE_INTERVAL_SECONDS",
        "FLINK_JOB_RECONCILE_RETRY_SECONDS",
        "FLINK_JOB_RECONCILE_RETRY_MAX_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)
    rec, interval = build_reconciler_from_env()
    assert interval == 30.0
    assert rec.jobs_url == "http://flink-jm:8081"
    assert rec.rpc == "flink-jm:8081"
    assert rec.retry_seconds == 60.0
    assert rec.retry_max_seconds == 600.0
    assert rec.specs == JOB_SPECS

    monkeypatch.setenv("FLINK_RECONCILE_INTERVAL_SECONDS", "10")
    monkeypatch.setenv("FLINK_JOBMANAGER_URL", "http://flink-jm:18081")
    rec2, interval2 = build_reconciler_from_env()
    assert interval2 == 10.0
    assert rec2.jobs_url == "http://flink-jm:18081"

    monkeypatch.setenv("FLINK_JOB_RECONCILE_RETRY_SECONDS", "700")
    monkeypatch.setenv("FLINK_JOB_RECONCILE_RETRY_MAX_SECONDS", "600")
    with pytest.raises(ValueError, match="必须 ≥"):
        build_reconciler_from_env()


# =====================================================================
# 4) 静态对账：作业清单 / compose / install 启动顺序 / verify_infra 计数
# =====================================================================


def test_job_specs_match_job_modules_and_submit_script() -> None:
    """对账器清单必须与各作业 env.execute(...) 及 submit-flink-jobs.sh 三处同源。"""
    script = SUBMIT_SH.read_text(encoding="utf-8")
    assert len(JOB_SPECS) == 3
    for module, name in JOB_SPECS:
        source = (ROOT / "flink-jobs" / f"{module.replace('.', '/')}.py").read_text(encoding="utf-8")
        assert f'env.execute("{name}")' in source, f"{module} 的 env.execute 作业名与对账器不一致"
        assert f'"{module}:{name}"' in script, f"submit-flink-jobs.sh 缺少 {module}:{name}"


def test_compose_defines_reconciler_sidecar_contract() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    compose = yaml.safe_load(compose_text)
    services = compose["services"]
    jm = services["flink-jm"]
    sidecar = services["flink-job-reconciler"]

    assert sidecar["image"] == jm["image"] == "hunter-flink/jobs:2.1.1"
    assert sidecar["command"] == ["python", "-m", "hunter_flink.reconciler"]
    assert sidecar["container_name"] == "hunter-flink-job-reconciler"
    assert sidecar["restart"] == "unless-stopped"
    assert sidecar["depends_on"]["flink-jm"]["condition"] == "service_healthy"
    assert "hunter-net" in sidecar["networks"]

    env = sidecar["environment"]
    for key in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_SECURITY_PROTOCOL",
        "KAFKA_SASL_MECHANISM",
        "KAFKA_SASL_USERNAME",
        "KAFKA_SASL_PASSWORD",
        "REDIS_HOST",
        "REDIS_PORT",
        "REDIS_PASSWORD",
        "REDIS_DB",
        "FLINK_CHECKPOINTING_INTERVAL_MS",
        "FLINK_JOBMANAGER_URL",
        "FLINK_JOBMANAGER_RPC",
        "FLINK_RECONCILE_INTERVAL_SECONDS",
        "FLINK_JOB_RECONCILE_RETRY_SECONDS",
        "FLINK_JOB_RECONCILE_RETRY_MAX_SECONDS",
    ):
        assert key in env, f"flink-job-reconciler 缺环境变量 {key}"
    # 检查点目录必须与 JM/TM 同值（否则提交出的作业图检查点无处落盘 → 永不提交位点）
    jm_checkpoint = next(
        line.strip()
        for line in jm["environment"]["FLINK_PROPERTIES"].splitlines()
        if "execution.checkpointing.dir" in line
    )
    assert jm_checkpoint in env["FLINK_PROPERTIES"]
    # 侧车只读挂载 hunter_flink 包目录（目录挂载对旧镜像也安全，未重建镜像即可生效），不挂数据卷
    assert "./flink-jobs/hunter_flink:/opt/hunter/jobs/hunter_flink:ro" in sidecar["volumes"]
    assert not any("/opt/flink/data" in mount for mount in sidecar["volumes"])
    assert compose_text.count("execution.checkpointing.dir: file:///opt/flink/data/checkpoints") == 3
    assert compose_text.count("${DATA_DIR:-/data}/flink:/opt/flink/data") == 2


def test_install_step_11_starts_reconciler_after_job_submit() -> None:
    text = INSTALL_SH.read_text(encoding="utf-8")
    step_11 = text.split("step_11_start_services()", 1)[1].split("step_12_health_check()", 1)[0]
    submit_pos = step_11.index('bash "$SUBMIT_FLINK_JOBS_SH"')
    sidecar_pos = step_11.index("compose up -d flink-job-reconciler")
    assert submit_pos < sidecar_pos, "对账侧车必须在首次提交成功后启动，避免并发提交"


def test_verify_infra_expects_three_checkpoint_configs() -> None:
    """verify_infra 的静态计数必须与 compose 现状一致（3 份检查点目录 / 2 份数据卷）。"""
    verify_text = (ROOT / "scripts" / "verify_infra.py").read_text(encoding="utf-8")
    assert "COMPOSE_CHECKPOINT_DIR, 3," in verify_text
    assert "COMPOSE_FLINK_VOLUME, 2," in verify_text
    assert reconciler.DEFAULT_INTERVAL_SECONDS == 30.0
