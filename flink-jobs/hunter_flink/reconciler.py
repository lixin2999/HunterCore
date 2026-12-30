"""compose 形态 Flink 流作业对账器（V1.30.8）：作业缺失/终态时自动重提。

背景（现场实录）：compose 单机 Flink 是 standalone 形态、**无 HA / 无持久化 job store**。
``flink-jm`` 容器因 OOM、宿主机重启（``restart: unless-stopped`` 重新拉起容器）或
``docker compose up -d --force-recreate flink-jm`` 重建后，已提交的 JobGraph 全部丢失；
此前只有 install.sh Step 11 会调用 ``scripts/submit-flink-jobs.sh`` 提交作业，一旦运行期
JM 重启就再无人重提 ⇒ 三个消费组消失、``analytics:ingest_latency`` 键过期 ⇒ 看板
「入库延迟 P95」恒为 ``-``、Kafka 积压面板 3 个作业消费组显示「未判定 · 组不存在」。

本模块即解决该缺口：以同一镜像 ``hunter-flink/jobs:2.1.1`` 作为 compose 侧车
``flink-job-reconciler`` 常驻运行，周期性读取 JobManager REST ``/jobs/overview``：

- 作业名对应状态为 RUNNING / 过渡态（INITIALIZING / CREATED / RESTARTING / RECONCILING /
  FAILING / CANCELLING / SUSPENDED）→ 视为存在，不重复提交（幂等）；
- 作业不存在，或同名作业全部处于终态（FAILED / CANCELED / FINISHED）→ 调
  ``flink run -d -m <jm>:8081 -pym <module>`` 重提；
- 每个作业独立退避（提交失败/连续终态时 60s 起、指数退避至 600s 上限，观察到存在即清零），
  避免配置错误导致提交风暴。

设计取舍（可在无 PyFlink / 无 Docker 的单测里覆盖）：
- 只用标准库（urllib / subprocess / json），不依赖 PyFlink，容器内直接用镜像自带
  ``python`` 启动（``python -m hunter_flink.reconciler``）；
- 探测（``fetch_jobs_overview``）与提交（``submit_job``）通过构造参数注入，单测全部打桩；
- 作业清单与 ``scripts/submit-flink-jobs.sh`` / 各 ``*_job.py`` 的 ``env.execute(...)``
  同源，新增作业必须同步（单测静态对账）。
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("hunter_flink.reconciler")

#: 已交付作业清单：(hunter_flink 模块, flink list/REST 作业名)
#: 与 scripts/submit-flink-jobs.sh 的 FLINK_JOB_SPECS 及各 *_job.py 的 env.execute(...) 一致
JOB_SPECS: tuple[tuple[str, str], ...] = (
    ("hunter_flink.detection_job", "driving_anomaly_detection"),
    ("hunter_flink.algorithm_performance_job", "algorithm_performance_monitor"),
    ("hunter_flink.ingest_latency_job", "data_quality_monitor_ingest_latency"),
)

#: 终态：同名作业若全部处于这些状态，视为「需要重提」
TERMINAL_STATES: frozenset[str] = frozenset({"FAILED", "CANCELED", "FINISHED"})

#: 环境变量默认值
DEFAULT_JOBMANAGER_URL = "http://flink-jm:8081"
DEFAULT_JOBMANAGER_RPC = "flink-jm:8081"
DEFAULT_INTERVAL_SECONDS = 30.0
DEFAULT_RETRY_SECONDS = 60.0
DEFAULT_RETRY_MAX_SECONDS = 600.0
DEFAULT_SUBMIT_TIMEOUT_SECONDS = 180.0


@dataclass
class JobReconciler:
    """单线程对账状态机：一次 :meth:`tick` 读一次 REST、按需重提缺失作业。"""

    jobs_url: str
    rpc: str
    specs: Sequence[tuple[str, str]] = JOB_SPECS
    jobs_fetcher: Callable[[str], Mapping[str, Any]] | None = None
    submitter: Callable[[str], bool] | None = None
    clock: Callable[[], float] = time.monotonic
    retry_seconds: float = DEFAULT_RETRY_SECONDS
    retry_max_seconds: float = DEFAULT_RETRY_MAX_SECONDS
    #: 每个作业名连续重提次数（观察到作业存在即清零）
    failures: dict[str, int] = field(default_factory=dict)
    #: 每个作业名允许下一次重提的时刻（clock 口径）
    next_attempt_at: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.jobs_fetcher is None:
            self.jobs_fetcher = fetch_jobs_overview
        if self.submitter is None:
            rpc = self.rpc
            self.submitter = lambda module: submit_job(module, rpc)

    def missing_specs(
        self, payload: Mapping[str, Any] | None = None
    ) -> list[tuple[str, str]]:
        """返回当前需要提交的 (module, job_name) 清单。"""
        if payload is None:
            assert self.jobs_fetcher is not None  # __post_init__ 已填充
            payload = self.jobs_fetcher(self.jobs_url)
        present = present_job_names(payload)
        return [(module, name) for module, name in self.specs if name not in present]

    def tick(self) -> list[str]:
        """执行一轮对账；返回本轮实际调用提交器的作业名（含提交失败的尝试）。"""
        try:
            assert self.jobs_fetcher is not None  # __post_init__ 已填充
            payload = self.jobs_fetcher(self.jobs_url)
        except Exception as exc:  # noqa: BLE001 - 对账器必须容错：JM 重启期间 REST 会短暂不可达
            logger.warning("JobManager REST 暂不可达（下一轮重试）：%s", exc)
            return []

        missing = self.missing_specs(payload)
        missing_names = {name for _, name in missing}
        for _, name in self.specs:
            if name not in missing_names:
                # 观察到作业在列（RUNNING/过渡态）：退避清零，恢复后再次丢作业可立即重提
                self.failures.pop(name, None)
                self.next_attempt_at.pop(name, None)

        now = self.clock()
        attempted: list[str] = []
        assert self.submitter is not None  # __post_init__ 已填充
        for module, name in missing:
            if now < self.next_attempt_at.get(name, 0.0):
                remaining = self.next_attempt_at[name] - now
                logger.info("作业 %s 缺失但处于重提退避窗口（%.0fs 后再试）", name, remaining)
                continue
            attempted.append(name)
            ok = self.submitter(module)
            count = self.failures.get(name, 0) + 1
            self.failures[name] = count
            delay = min(self.retry_max_seconds, self.retry_seconds * (2 ** (count - 1)))
            self.next_attempt_at[name] = now + delay
            if ok:
                logger.info("已提交作业 %s（模块 %s）；%.0fs 后复核", name, module, delay)
            else:
                logger.error(
                    "提交作业 %s（模块 %s）失败（连续第 %d 次）；%.0fs 后重试",
                    name,
                    module,
                    count,
                    delay,
                )
        return attempted


def present_job_names(payload: Mapping[str, Any]) -> set[str]:
    """从 REST /jobs/overview 响应中提取「存在且非终态」的作业名集合。

    同名作业只要还有任意一个非终态实例（RUNNING 或过渡态），就视为存在——
    避免在作业重启/取消过渡期重复提交造成同名双跑（同一消费组被两个作业分摊分区）。
    """
    jobs = payload.get("jobs", [])
    if not isinstance(jobs, list):
        raise ValueError(f"jobs/overview 响应缺 jobs 列表：{payload!r}")
    present: set[str] = set()
    for item in jobs:
        if not isinstance(item, Mapping):
            continue
        name = item.get("name")
        state = str(item.get("state", "")).upper()
        if isinstance(name, str) and name and state not in TERMINAL_STATES:
            present.add(name)
    return present


def fetch_jobs_overview(base_url: str, *, timeout_s: float = 5.0) -> Mapping[str, Any]:
    """读取 JobManager REST ``GET /jobs/overview``。"""
    url = f"{base_url.rstrip('/')}/jobs/overview"
    with urllib.request.urlopen(url, timeout=timeout_s) as response:  # noqa: S310 - 内网固定地址
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError(f"jobs/overview 响应不是 JSON 对象：{type(payload).__name__}")
    return payload


def submit_job(
    module: str,
    rpc: str,
    *,
    timeout_s: float = DEFAULT_SUBMIT_TIMEOUT_SECONDS,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> bool:
    """在容器内以 ``flink run -d -m <rpc> -pym <module>`` 提交单个作业。"""
    command = ["flink", "run", "-d", "-m", rpc, "-pym", module]
    logger.info("提交 Flink 作业：%s", " ".join(command))
    try:
        result = run(
            command,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.error("提交作业 %s 异常：%s", module, exc)
        return False
    if result.returncode == 0:
        output = (result.stdout or "").strip()
        if output:
            logger.info("提交成功（%s）：%s", module, output[-500:])
        return True
    detail = "\n".join(part for part in ((result.stderr or "").strip(), (result.stdout or "").strip()) if part)
    logger.error(
        "提交作业 %s 失败（exit=%s）：%s",
        module,
        result.returncode,
        detail[-2000:] or "无输出",
    )
    return False


def _env_float(name: str, default: float, *, minimum: float = 1.0) -> float:
    """读取正数秒级环境变量；空串/未设置取默认值，非法值或过小值立刻抛错（不静默退回）。"""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name}={raw!r} 不是数字（秒）") from exc
    if value < minimum:
        raise ValueError(f"{name}={raw!r} 必须 ≥ {minimum:g} 秒")
    return value


def build_reconciler_from_env() -> tuple[JobReconciler, float]:
    """按环境变量装配对账器，返回 (reconciler, 轮询间隔秒)。"""
    jobs_url = os.environ.get("FLINK_JOBMANAGER_URL", "").strip() or DEFAULT_JOBMANAGER_URL
    rpc = os.environ.get("FLINK_JOBMANAGER_RPC", "").strip() or DEFAULT_JOBMANAGER_RPC
    interval_s = _env_float("FLINK_RECONCILE_INTERVAL_SECONDS", DEFAULT_INTERVAL_SECONDS, minimum=1.0)
    retry_s = _env_float("FLINK_JOB_RECONCILE_RETRY_SECONDS", DEFAULT_RETRY_SECONDS, minimum=1.0)
    retry_max_s = _env_float(
        "FLINK_JOB_RECONCILE_RETRY_MAX_SECONDS", DEFAULT_RETRY_MAX_SECONDS, minimum=retry_s
    )
    reconciler = JobReconciler(
        jobs_url=jobs_url,
        rpc=rpc,
        jobs_fetcher=fetch_jobs_overview,
        retry_seconds=retry_s,
        retry_max_seconds=retry_max_s,
    )
    return reconciler, interval_s


def main() -> int:
    """常驻入口：启动后立即对账一轮，此后每 ``FLINK_RECONCILE_INTERVAL_SECONDS`` 秒一轮。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    try:
        reconciler, interval_s = build_reconciler_from_env()
    except ValueError as exc:
        logger.error("配置非法：%s", exc)
        return 2
    logger.info(
        "Flink 作业对账器启动：jobs_url=%s rpc=%s interval=%.0fs specs=%s",
        reconciler.jobs_url,
        reconciler.rpc,
        interval_s,
        [name for _, name in reconciler.specs],
    )
    try:
        while True:
            reconciler.tick()
            time.sleep(interval_s)
    except KeyboardInterrupt:  # pragma: no cover - 容器 SIGINT/交互停止路径
        logger.info("收到中断，对账器退出")
        return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
