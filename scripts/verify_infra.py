#!/usr/bin/env python3
"""HunterCore 基础设施清单校验（L1）。

校验项：
  1. K8s YAML 语法可解析，且文档非空
  2. apiVersion 白名单（apps/v1、v1、batch/v1、networking.k8s.io/v1、autoscaling/v2、policy/v1）
  3. 命名空间统一为 hunter-core（Namespace 资源本身除外）
  4. 工作负载（Deployment/StatefulSet）resources.requests/limits 与三种探针齐备
  5. 镜像标签禁止 latest / 缺省（必须显式版本或发布日期）
  6. ConfigMap 不得包含敏感字段（密码/密钥/私钥）
  7. 微服务端口与设计文档端口表一致（8080-8085 + vil-forwarder 8090）
  8. Kafka Topic 契约一致性（K8s init Job vs docker-compose 脚本：名称/分区/保留）
  9. MinIO Bucket 集合一致性（K8s init Job vs docker-compose 脚本）
 10. 自有微服务镜像必须使用 `{version}` 版本变量占位符（由 scripts/render_k8s.py 注入）
 11. HPA 契约：7 个微服务齐备，minReplicas=2 / maxReplicas=5 / CPU 目标 70% / 缩容稳定窗口
 12. PDB 契约：无状态服务齐备，minAvailable 必须小于 Deployment 基线副本数
 13. Dockerfile 多阶段 / 非 root / 端口 / 容器级健康检查（exec 形式，兼容 distroless）
 14. Kafka 运维命令必带 --bootstrap-server（脚本与文档同一口径；缺它被 usage 刷屏、与集群健康无关）
 15. Flink 检查点目录契约三处对齐（V1.19.16，见 check_flink_checkpoint_owner_contract）
 16. 被命令替换捕获的 shell 函数不得往 stdout 打日志（V1.19.17，见
     check_captured_function_stdout_purity；本清单为摘要，与输出行数不一一对应）
 17. install.sh 步数常量 / 描述表 / case 分派 / 长选项文档一一对账（V1.19.19，见
     check_install_step_dispatch_coverage）

用法：python scripts/verify_infra.py
退出码：0 全部通过；1 存在失败项
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
#: 校验范围：应用与中间件清单 / 监控组件清单 / 采集器清单
K8S_DIRS: tuple[Path, ...] = (
    ROOT / "infra" / "k8s",
    ROOT / "infra" / "monitoring" / "k8s",
    ROOT / "infra" / "monitoring" / "exporters",
)
K8S_DIR = K8S_DIRS[0]

ALLOWED_API_VERSIONS = {
    "v1",
    "apps/v1",
    "batch/v1",
    "networking.k8s.io/v1",
    "rbac.authorization.k8s.io/v1",
    "autoscaling/v2",   # HPA（infra/k8s/autoscaling/hpa.yaml）
    "policy/v1",        # PodDisruptionBudget（infra/k8s/disruption/）
}
WORKLOAD_KINDS = {"Deployment", "StatefulSet", "DaemonSet"}
#: 应用与中间件命名空间（restricted Pod 安全标准）
NAMESPACE = "hunter-core"
#: 允许的命名空间；monitoring 用于采集器（node-exporter 需要 host 网络/文件系统）
ALLOWED_NAMESPACES = {"hunter-core", "monitoring"}

#: 服务名 -> 端口（设计文档模块划分，不可更改）
SERVICE_PORTS: dict[str, int] = {
    "api-gateway": 8080,
    "scene-service": 8081,
    "data-collector": 8082,
    "data-analytics": 8083,
    "ota-service": 8084,
    "remote-control": 8085,
    "vil-forwarder": 8090,
}

#: 自有微服务镜像必须使用的版本变量占位符（禁止硬编码版本号；由 scripts/render_k8s.py 注入）
VERSION_PLACEHOLDER = "{version}"
#: 清单中的 image 字段行（字段级匹配，避免把注释里的镜像名误判为镜像声明）
IMAGE_LINE_PATTERN = re.compile(r"^\s*image:\s*[\"']?(?P<image>[^\"'\s#]+)")
#: 版本渲染脚本（版本变量的单一注入入口）
RENDER_SCRIPT = "scripts/render_k8s.py"
#: HPA 部署约束（不可放宽：min=2 / max=5 / CPU 目标 70%）
HPA_MIN_REPLICAS = 2
HPA_MAX_REPLICAS = 5
HPA_CPU_TARGET_PERCENT = 70

#: ConfigMap 中禁止出现的敏感字段模式
SENSITIVE_KEY_PATTERN = re.compile(
    r"(PASSWORD|SECRET|PRIVATE_KEY|CREDENTIAL|SASL_USERNAME)", re.IGNORECASE
)
PRIVATE_KEY_PATTERN = re.compile(r"BEGIN [A-Z ]*PRIVATE KEY")

failures: list[str] = []
checks: list[str] = []


def ok(msg: str) -> None:
    checks.append(f"[PASS] {msg}")


def fail(msg: str) -> None:
    failures.append(f"[FAIL] {msg}")
    checks.append(f"[FAIL] {msg}")


def load_documents() -> list[tuple[Path, dict[str, Any]]]:
    """加载 infra 下全部 K8s 清单文档（应用/中间件/监控/采集器）。"""
    documents: list[tuple[Path, dict[str, Any]]] = []
    for base in K8S_DIRS:
        for path in sorted(base.rglob("*.yaml")):
            try:
                for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")):
                    if doc:
                        documents.append((path, doc))
            except yaml.YAMLError as exc:  # YAML 语法错误必须暴露
                fail(f"YAML 解析失败: {path.relative_to(ROOT)} -> {exc}")
    return documents


def rel(path: Path) -> str:
    return str(path.relative_to(ROOT)).replace("\\", "/")


def check_api_versions(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 API 版本白名单与命名空间一致性。"""
    bad_api = [
        f"{rel(p)}:{d.get('kind')}={d.get('apiVersion')}"
        for p, d in documents
        if d.get("apiVersion") not in ALLOWED_API_VERSIONS
    ]
    if bad_api:
        fail(f"API 版本不在白名单（{sorted(ALLOWED_API_VERSIONS)}）: {bad_api}")
    else:
        ok(f"API 版本白名单校验通过（{len(documents)} 个文档）")

    bad_ns = []
    for path, doc in documents:
        # 集群级资源（无命名空间）：Namespace / ClusterRole / ClusterRoleBinding
        if doc.get("kind") in {"Namespace", "ClusterRole", "ClusterRoleBinding"}:
            continue
        ns = (doc.get("metadata") or {}).get("namespace")
        if ns not in ALLOWED_NAMESPACES:
            bad_ns.append(f"{rel(path)}:{doc.get('kind')}={ns}")
    if bad_ns:
        fail(f"命名空间必须为 {sorted(ALLOWED_NAMESPACES)} 之一: {bad_ns}")
    else:
        ok(f"命名空间校验通过（{sorted(ALLOWED_NAMESPACES)}）")


def check_workloads(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验工作负载的资源配额、探针、安全上下文与镜像标签。"""
    for path, doc in documents:
        if doc.get("kind") not in WORKLOAD_KINDS:
            continue
        name = (doc.get("metadata") or {}).get("name")
        spec = (((doc.get("spec") or {}).get("template") or {}).get("spec")) or {}
        containers = spec.get("containers") or []
        if not containers:
            fail(f"{rel(path)}:{name} 未定义容器")
            continue
        # monitoring 命名空间的采集器（node-exporter 需 host 网络/文件系统）豁免
        # restricted 校验；hunter-core（应用/中间件/监控组件）强制非 root + drop ALL
        strict_security = (doc.get("metadata") or {}).get("namespace") != "monitoring"
        for container in containers:
            cname = container.get("name")
            image = container.get("image", "")
            tag = image.rsplit(":", 1)[-1] if ":" in image else ""
            if not tag or tag == "latest":
                fail(f"{rel(path)}:{name}/{cname} 镜像必须使用显式版本（禁止 latest）: {image}")

            resources = container.get("resources") or {}
            for field in ("requests", "limits"):
                if not (resources.get(field) or {}).get("cpu") or not (resources.get(field) or {}).get(
                    "memory"
                ):
                    fail(f"{rel(path)}:{name}/{cname} resources.{field} 必须同时声明 cpu 与 memory")

            for probe in ("livenessProbe", "readinessProbe"):
                if probe not in container:
                    fail(f"{rel(path)}:{name}/{cname} 缺少 {probe}")

            if strict_security:
                ctx = container.get("securityContext") or {}
                if ctx.get("allowPrivilegeEscalation") is not False:
                    fail(
                        f"{rel(path)}:{name}/{cname} "
                        "securityContext.allowPrivilegeEscalation 必须为 false"
                    )
                if "ALL" not in ((ctx.get("capabilities") or {}).get("drop") or []):
                    fail(f"{rel(path)}:{name}/{cname} 必须 drop ALL capabilities")

        if strict_security:
            pod_ctx = spec.get("securityContext") or {}
            if pod_ctx.get("runAsNonRoot") is not True:
                fail(f"{rel(path)}:{name} Pod securityContext.runAsNonRoot 必须为 true")
            if not pod_ctx.get("runAsUser"):
                fail(f"{rel(path)}:{name} Pod securityContext.runAsUser 必须显式指定（禁止 root）")
    ok("工作负载资源配额 / 探针 / 安全上下文校验完成")


def check_configmaps(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 ConfigMap 不含敏感字段（敏感配置必须走 Secret）。"""
    for path, doc in documents:
        if doc.get("kind") != "ConfigMap":
            continue
        name = (doc.get("metadata") or {}).get("name")
        for key, value in (doc.get("data") or {}).items():
            if SENSITIVE_KEY_PATTERN.search(key):
                fail(f"{rel(path)}:ConfigMap/{name} 含敏感键 {key}，必须移入 Secret")
            if isinstance(value, str) and PRIVATE_KEY_PATTERN.search(value):
                fail(f"{rel(path)}:ConfigMap/{name} 含私钥内容，必须移入 Secret")
    ok("ConfigMap 敏感字段校验完成")


def check_service_ports(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验微服务端口与设计文档端口表一致（Deployment / Service / ConfigMap 三处）。"""
    for path, doc in documents:
        kind = doc.get("kind")
        name = (doc.get("metadata") or {}).get("name")
        if name not in SERVICE_PORTS:
            continue
        expected = SERVICE_PORTS[name]
        if kind == "Deployment":
            containers = (
                ((doc.get("spec") or {}).get("template") or {}).get("spec", {}).get("containers", [])
            )
            container_ports = [p.get("containerPort") for c in containers for p in (c.get("ports") or [])]
            if container_ports != [expected]:
                fail(f"{rel(path)}:{name} containerPort 应为 {expected}，实际 {container_ports}")
        elif kind == "Service":
            service_ports = [p.get("port") for p in (doc.get("spec") or {}).get("ports") or []]
            if service_ports != [expected]:
                fail(f"{rel(path)}:Service/{name} port 应为 {expected}，实际 {service_ports}")
        elif kind == "ConfigMap":
            api_port = str((doc.get("data") or {}).get("API_PORT", ""))
            if api_port != str(expected):
                fail(f"{rel(path)}:ConfigMap/{name} API_PORT 应为 {expected}，实际 {api_port!r}")
    ok("微服务端口一致性校验完成（8080-8085 + vil-forwarder 8090）")


def check_env_contract(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验共享 ConfigMap 的键均对应 hunter_common.config 中声明的配置字段（防拼写漂移）。"""
    config_py = ROOT / "common" / "python" / "hunter_common" / "config.py"
    source = config_py.read_text(encoding="utf-8")
    declared = {
        m.group(1).upper()
        for m in re.finditer(r"^\s{4}([a-z_][a-z0-9_]*)\s*:", source, re.MULTILINE)
    }
    declared |= {"CORS_ORIGINS", "SERVICE_NAME", "API_PORT"}

    unknown: list[str] = []
    for path, doc in documents:
        if doc.get("kind") != "ConfigMap":
            continue
        if (doc.get("metadata") or {}).get("name") != "hunter-common-config":
            continue
        for key in doc.get("data") or {}:
            if key not in declared:
                unknown.append(f"{key} ({rel(path)})")
    if unknown:
        fail(f"共享 ConfigMap 存在 hunter_common.config 未声明的键: {unknown}")
    else:
        ok("共享 ConfigMap 键与 hunter_common.config 契约一致")


def check_kafka_topics_contract(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 Kafka Topic 契约（K8s init Job 与 docker 脚本：名称/分区/保留时间一致）。"""
    pattern = re.compile(r'^\s*create_topic\s+"([a-z_]+)"\s+(\d+)\s+(\d+)', re.MULTILINE)
    docker_script = ROOT / "infra" / "docker" / "kafka" / "create-topics.sh"
    docker_topics = {
        m.group(1): (int(m.group(2)), int(m.group(3)))
        for m in pattern.finditer(docker_script.read_text(encoding="utf-8"))
    }

    k8s_topics: dict[str, tuple[int, int]] = {}
    for _path, doc in documents:
        meta = doc.get("metadata") or {}
        if doc.get("kind") == "ConfigMap" and meta.get("name") == "kafka-init-script":
            content = (doc.get("data") or {}).get("create-topics.sh", "")
            k8s_topics = {
                m.group(1): (int(m.group(2)), int(m.group(3))) for m in pattern.finditer(content)
            }

    if not docker_topics or not k8s_topics:
        fail(f"Kafka Topic 契约提取失败（docker={len(docker_topics)}, k8s={len(k8s_topics)}）")
    elif docker_topics != k8s_topics:
        fail(f"Kafka Topic 契约不一致: docker={docker_topics} k8s={k8s_topics}")
    else:
        ok(f"Kafka Topic 契约一致（{len(k8s_topics)} 个平台内部 Topic）")


def check_minio_buckets_contract(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 MinIO Bucket 集合契约（K8s init Job 与 docker 脚本一致）。"""
    pattern = re.compile(r'^\s*create_bucket\s+"([a-z0-9-]+)"', re.MULTILINE)
    docker_script = ROOT / "infra" / "docker" / "minio" / "init-buckets.sh"
    docker_buckets = set(pattern.findall(docker_script.read_text(encoding="utf-8")))

    k8s_buckets: set[str] = set()
    for _path, doc in documents:
        meta = doc.get("metadata") or {}
        if doc.get("kind") == "ConfigMap" and meta.get("name") == "minio-init-script":
            content = (doc.get("data") or {}).get("init-buckets.sh", "")
            k8s_buckets = set(pattern.findall(content))

    if not docker_buckets or not k8s_buckets:
        fail(f"MinIO Bucket 契约提取失败（docker={len(docker_buckets)}, k8s={len(k8s_buckets)}）")
    elif docker_buckets != k8s_buckets:
        fail(
            "MinIO Bucket 契约不一致: "
            f"仅 docker={sorted(docker_buckets - k8s_buckets)}, 仅 k8s={sorted(k8s_buckets - docker_buckets)}"
        )
    else:
        ok(f"MinIO Bucket 契约一致（{len(k8s_buckets)} 个 Bucket）")


def check_dockerfiles() -> None:
    """校验各服务 Dockerfile：多阶段构建 / 非 root 运行 / 版本显式 / EXPOSE 端口一致。"""
    for service, port in SERVICE_PORTS.items():
        dockerfile = ROOT / "services" / service / "Dockerfile"
        if not dockerfile.exists():
            fail(f"缺少 Dockerfile: {rel(dockerfile)}")
            continue
        content = dockerfile.read_text(encoding="utf-8")
        if "AS builder" not in content:
            fail(f"{rel(dockerfile)} 必须为多阶段构建（存在 builder 阶段）")
        if "nonroot" not in content and "USER " not in content:
            fail(f"{rel(dockerfile)} 运行阶段必须为非 root（distroless :nonroot 或显式 USER）")
        if ":latest" in content:
            fail(f"{rel(dockerfile)} 禁止使用 latest 标签")
        if f"EXPOSE {port}" not in content:
            fail(f"{rel(dockerfile)} EXPOSE 端口必须为 {port}")
        if "HEALTHCHECK" not in content:
            fail(f"{rel(dockerfile)} 缺少容器级 HEALTHCHECK（exec 形式，兼容 distroless 无 shell）")
    ok("Dockerfile 多阶段/非 root/端口/健康检查校验完成")


def check_monitoring_configs() -> None:
    """校验监控配置：YAML/JSON 语法、告警规则完整性、Grafana 数据源一致性。"""
    monitoring = ROOT / "infra" / "monitoring"
    yaml_files = [p for p in monitoring.rglob("*") if p.suffix in {".yml", ".yaml"}]
    for path in yaml_files:
        try:
            list(yaml.safe_load_all(path.read_text(encoding="utf-8")))
        except yaml.YAMLError as exc:
            fail(f"监控配置 YAML 解析失败: {rel(path)} -> {exc}")
    ok(f"监控配置 YAML 语法校验完成（{len(yaml_files)} 个文件）")

    # 告警规则：每条必须含 expr / labels.severity / annotations.summary
    rules_path = monitoring / "prometheus" / "alert-rules.yaml"
    rules_doc = yaml.safe_load(rules_path.read_text(encoding="utf-8")) or {}
    total = 0
    incomplete: list[str] = []
    for group in rules_doc.get("groups", []):
        for rule in group.get("rules", []):
            total += 1
            labels = rule.get("labels") or {}
            annotations = rule.get("annotations") or {}
            if not rule.get("expr") or labels.get("severity") not in {"warning", "critical"}:
                incomplete.append(f"{group.get('name')}/{rule.get('alert')}")
            elif not annotations.get("summary"):
                incomplete.append(f"{group.get('name')}/{rule.get('alert')}（缺 summary）")
    if not total:
        fail("告警规则文件未定义任何规则")
    elif incomplete:
        fail(f"告警规则不完整（需 expr + severity + summary）: {incomplete}")
    else:
        ok(f"告警规则完整性校验通过（{total} 条）")

    # Grafana 看板：JSON 合法 + 数据源 uid 与供给配置一致
    provisioning = (monitoring / "grafana" / "provisioning" / "datasources" / "prometheus.yml").read_text(
        encoding="utf-8"
    )
    expected_uid = "prometheus"
    if f"uid: {expected_uid}" not in provisioning:
        fail(f"Grafana 数据源供给缺少 uid: {expected_uid}")

    dashboards = sorted((monitoring / "grafana" / "dashboards").glob("*.json"))
    if not dashboards:
        fail("未找到 Grafana 看板文件")
    for path in dashboards:
        try:
            board = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            fail(f"Grafana 看板 JSON 解析失败: {rel(path)} -> {exc}")
            continue
        if not board.get("uid") or not board.get("title") or not board.get("panels"):
            fail(f"{rel(path)} 缺少 uid/title/panels")
        uids = {
            (target.get("datasource") or {}).get("uid")
            for panel in board.get("panels", [])
            for target in panel.get("targets", [])
        }
        if uids - {expected_uid}:
            fail(f"{rel(path)} 存在非 {expected_uid} 的数据源: {sorted(uids)}")
    ok(f"Grafana 看板校验完成（{len(dashboards)} 个看板）")


def check_version_placeholder() -> None:
    """校验自有微服务镜像统一使用 `{version}` 版本变量（禁止硬编码具体版本号）。

    版本是部署期变量（CI 用 $CI_COMMIT_TAG，手工部署用发布版本号），
    仓库清单只保留占位符，由 scripts/render_k8s.py 渲染后 apply。
    """
    expected = {f"hunter/{service}" for service in SERVICE_PORTS}
    declared: set[str] = set()
    problems: list[str] = []

    for path in sorted(K8S_DIR.rglob("*.yaml")):
        content = path.read_text(encoding="utf-8")
        for lineno, line in enumerate(content.splitlines(), start=1):
            match = IMAGE_LINE_PATTERN.match(line)
            if not match:
                continue
            image = match.group("image")
            if not image.startswith("hunter/"):
                continue  # 第三方镜像按自身版本号管理，不参与渲染
            name, _, tag = image.partition(":")
            if name not in expected:
                problems.append(f"{rel(path)}:{lineno} 未登记的微服务镜像 {image}（模块表不可新增）")
                continue
            declared.add(name)
            if tag != VERSION_PLACEHOLDER:
                problems.append(
                    f"{rel(path)}:{lineno} {name} 镜像标签必须为 {VERSION_PLACEHOLDER}，实际 {tag!r}"
                )

    missing = sorted(expected - declared)
    if missing:
        problems.append(f"以下微服务镜像未在清单中声明: {missing}")

    render_script = ROOT / RENDER_SCRIPT
    if not render_script.exists():
        problems.append(f"缺少版本渲染脚本 {RENDER_SCRIPT}（版本变量无法注入）")
    elif VERSION_PLACEHOLDER not in render_script.read_text(encoding="utf-8"):
        problems.append(f"{RENDER_SCRIPT} 未引用 {VERSION_PLACEHOLDER}（版本变量单一来源缺失）")

    if problems:
        for item in problems:
            fail(item)
    else:
        ok(f"镜像版本变量校验完成（{len(declared)} 个微服务镜像 = {VERSION_PLACEHOLDER}）")


def check_autoscaling(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 HPA：目标为无状态微服务 Deployment，min/max/CPU 目标/缩容窗口符合部署约束。"""
    targets: set[str] = set()
    problems: list[str] = []

    for path, doc in documents:
        if doc.get("kind") != "HorizontalPodAutoscaler":
            continue
        name = (doc.get("metadata") or {}).get("name")
        spec = doc.get("spec") or {}
        target_ref = spec.get("scaleTargetRef") or {}
        target = target_ref.get("name")
        if target_ref.get("kind") != "Deployment" or target not in SERVICE_PORTS:
            problems.append(
                f"{rel(path)}:HPA/{name} scaleTargetRef 必须为微服务 Deployment，实际 {target_ref}"
            )
            continue
        if target != name:
            problems.append(f"{rel(path)}:HPA/{name} 名称必须与目标 Deployment {target} 一致")
        targets.add(str(target))

        if spec.get("minReplicas") != HPA_MIN_REPLICAS:
            problems.append(
                f"{rel(path)}:HPA/{name} minReplicas 必须为 {HPA_MIN_REPLICAS}，"
                f"实际 {spec.get('minReplicas')}"
            )
        if spec.get("maxReplicas") != HPA_MAX_REPLICAS:
            problems.append(
                f"{rel(path)}:HPA/{name} maxReplicas 必须为 {HPA_MAX_REPLICAS}，"
                f"实际 {spec.get('maxReplicas')}"
            )

        cpu_targets = [
            ((metric.get("resource") or {}).get("target") or {})
            for metric in (spec.get("metrics") or [])
            if (metric.get("resource") or {}).get("name") == "cpu"
        ]
        if not any(
            target_spec.get("type") == "Utilization"
            and target_spec.get("averageUtilization") == HPA_CPU_TARGET_PERCENT
            for target_spec in cpu_targets
        ):
            problems.append(
                f"{rel(path)}:HPA/{name} 必须配置 CPU Utilization 目标 "
                f"{HPA_CPU_TARGET_PERCENT}%（实际 {cpu_targets}）"
            )

        scale_down = (spec.get("behavior") or {}).get("scaleDown") or {}
        if not scale_down.get("stabilizationWindowSeconds"):
            problems.append(
                f"{rel(path)}:HPA/{name} 必须配置 scaleDown.stabilizationWindowSeconds"
                "（避免指标抖动导致反复扩缩）"
            )

    missing = sorted(set(SERVICE_PORTS) - targets)
    if missing:
        problems.append(f"以下微服务缺少 HPA: {missing}")

    if problems:
        for item in problems:
            fail(item)
    else:
        ok(
            f"HPA 契约校验完成（{len(targets)} 个微服务：min={HPA_MIN_REPLICAS}"
            f"/max={HPA_MAX_REPLICAS}/CPU {HPA_CPU_TARGET_PERCENT}%）"
        )


def check_disruption_budgets(documents: list[tuple[Path, dict[str, Any]]]) -> None:
    """校验 PDB：覆盖全部无状态微服务，且 minAvailable < 基线副本数（否则节点排空永久阻塞）。"""
    replicas: dict[str, int] = {}
    for _path, doc in documents:
        if doc.get("kind") != "Deployment":
            continue
        name = (doc.get("metadata") or {}).get("name")
        if name in SERVICE_PORTS:
            replicas[str(name)] = int((doc.get("spec") or {}).get("replicas") or 0)

    covered: set[str] = set()
    problems: list[str] = []
    for path, doc in documents:
        if doc.get("kind") != "PodDisruptionBudget":
            continue
        name = (doc.get("metadata") or {}).get("name")
        spec = doc.get("spec") or {}
        labels = (spec.get("selector") or {}).get("matchLabels") or {}
        selected = labels.get("app.kubernetes.io/name")
        if selected not in SERVICE_PORTS:
            problems.append(
                f"{rel(path)}:PDB/{name} selector 必须指向微服务"
                f"（app.kubernetes.io/name ∈ {sorted(SERVICE_PORTS)}），实际 {selected!r}"
            )
            continue
        covered.add(str(selected))

        min_available = spec.get("minAvailable")
        if min_available is None:
            problems.append(
                f"{rel(path)}:PDB/{name} 必须声明 minAvailable（不能用 maxUnavailable 表达副本下限）"
            )
            continue
        baseline = replicas.get(str(selected), 0)
        if baseline and int(min_available) >= baseline:
            problems.append(
                f"{rel(path)}:PDB/{name} minAvailable={min_available} 必须小于基线副本数 "
                f"{baseline}（否则节点排空永久阻塞）"
            )

    missing = sorted(set(SERVICE_PORTS) - covered)
    if missing:
        problems.append(f"以下微服务缺少 PodDisruptionBudget: {missing}")

    if problems:
        for item in problems:
            fail(item)
    else:
        ok(f"PDB 校验完成（{len(covered)} 个微服务，minAvailable < 基线副本数）")


#: Kafka 官方 CLI 中 --bootstrap-server 属 **REQUIRED** 的工具
#   （℞ V1.19.12：漏它不会得到“消费组不存在”，而是 `Missing required argument` + 整份 usage + 退出码 2；
#    运维侧极易误读为集群故障，而脚本里的消费组 LAG 探则因 `2>/dev/null` 默默拿到空输出）
KAFKA_CLI_TOOLS = (
    r"kafka-topics\.sh|kafka-consumer-groups\.sh|kafka-get-offsets\.sh|"
    r"kafka-configs\.sh|kafka-console-consumer\.sh|kafka-console-producer\.sh"
)
#: 调用形式 A：经 common.sh 的低层入口 kafka_tool_cli <tool>（**只补 --command-config，不补 --bootstrap-server**）
KAFKA_CLI_VIA_WRAPPER = re.compile(rf"kafka_tool_cli\s+({KAFKA_CLI_TOOLS})")
#: 调用形式 B：直接写工具名（含绝对路径）并紧跟参数——文档里最常见的形态
KAFKA_CLI_DIRECT = re.compile(rf"(?:[\w./-]+/)?(?:{KAFKA_CLI_TOOLS})\s+--")
#: 本部署的 broker 内部监听（9092）**固定为 SASL_PLAINTEXT**（compose 硬编码）：
#   裸命令还必须带认证参数，否则不报权限错而是 `Timed out waiting for a node assignment`
#   （℞ V1.19.13：health-check 的「Kafka Topic 数 1 < 6」就是把这种认证失败数成了“只有 1 个 Topic”）
KAFKA_CLI_NEEDS_AUTH_NOTE = (
    "本部署内部监听固定 SASL_PLAINTEXT，裸命令还需认证参数 --command-config"
    "（或手册约定的 $KC / 改走 kafka_*_cli 封装）"
)
#: 认证参数的等价写法：字面量参数、手册 §1 约定的 `$KC` 简写、脚本里的封装函数名，都视为已带认证
KAFKA_CLI_AUTH_MARKERS = ("--command-config", "$KC", "${KC}", "kafka_auth_args")


def _shell_statements(text: str) -> list[tuple[int, str]]:
    """把脚本/文档正文切成语句：行尾反斜杠续行归并，返回（起始行号，语句）。

    跳过 shell 注释行（它们通常是“怎么敲会错”的说明，不是命令本身）。
    """
    statements: list[tuple[int, str]] = []
    start, buf = 0, ""
    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.rstrip()
        if not buf:
            if not line or line.lstrip().startswith("#"):
                continue
            start = lineno
        buf = f"{buf} {line.rstrip(chr(92)).strip()}".strip()
        if line.endswith("\\"):
            continue
        statements.append((start, buf))
        buf = ""
    if buf:
        statements.append((start, buf))
    return statements


def check_kafka_cli_required_args() -> None:
    """校验 Kafka 运维命令（脚本 + README + docs）的参数齐备性。

    两条硬规则（都是实测过的坑）：
    ① **所有** Kafka CLI 调用必须带 REQUIRED 的 `--bootstrap-server`；
    ② **裸写工具名**（不经封装）还必须带认证参数（`--command-config`，或手册约定的 `$KC`），
       因为本部署内部监听固定 SASL_PLAINTEXT。
       经 `kafka_tool_cli` / `kafka_*_cli` 封装的调用不要求 ②（认证参数由 `kafka_auth_args` 自动注入）。

    历史故障：V1.19.9~11 交付给服务器的消费组排查命令、`common.sh` 的 `kafka_consumer_lag`、
    `init-kafka.sh` 的 `create_scram_user` 都漏了 ①——命令从未真正执行成功，而巡检把它伪装成
    “该消费组尚无 offset 提交”（归因完全错）；V1.19.13 又发现漏 ② 会被数成“只有 1 个 Topic”。
    只靠人记忆不可靠，固化为门禁。

    **口径（V1.19.16 用户裁定：文档与程序脱钩）**：docs/README 是供开发者/运维/使用方熟悉系统的材料，
    校验器**不因文档存在与否给出任何结论或读数**（早期版本把“脚本+文档”混成一个总数，已被误读两次）。
    文档**存在时顺带扫一遍**，只为拦住“写给人敲的命令漏参数”这类错（V1.19.9~11 的真实成因），
    缺失时静默跳过；输出的计数只统计运维脚本。
    """
    targets: list[Path] = sorted((ROOT / "scripts").glob("*.sh"))
    targets.append(ROOT / "README.md")
    docs_dir = ROOT / "docs"
    if docs_dir.is_dir():
        targets.extend(sorted(docs_dir.glob("*.md")))
    problems: list[str] = []
    for path in targets:
        if not path.is_file():
            continue
        for lineno, statement in _shell_statements(path.read_text(encoding="utf-8")):
            via_wrapper = bool(KAFKA_CLI_VIA_WRAPPER.search(statement))
            if not (via_wrapper or KAFKA_CLI_DIRECT.search(statement)):
                continue
            if "--bootstrap-server" not in statement:
                problems.append(
                    f"{rel(path)}:{lineno}: Kafka CLI 缺 REQUIRED 参数 --bootstrap-server："
                    f"{statement[:110]}"
                )
                continue
            if not via_wrapper and not any(m in statement for m in KAFKA_CLI_AUTH_MARKERS):
                problems.append(f"{rel(path)}:{lineno}: {KAFKA_CLI_NEEDS_AUTH_NOTE}：{statement[:110]}")
    if problems:
        for item in problems:
            fail(item)
    else:
        # 只报脚本数：文档份数不参与判据、不出现于读数（V1.19.16）——否则“总数变了”会被当成
        #   脚本版本指纹（V1.19.15 误读一次）或被用来做同步检查（用户已明确不要）。
        n_scripts = sum(1 for p in targets if p.suffix == ".sh" and p.is_file())
        ok(
            "Kafka 运维命令参数齐备（--bootstrap-server 必需；裸命令另需认证参数 "
            f"{'/'.join(KAFKA_CLI_AUTH_MARKERS[:2])}；已校验运维脚本 {n_scripts} 个）"
        )


#: Flink 数据目录属主（V1.19.16）：必须与容器内运行用户同值，两处编排不得漂移
FLINK_DIR_OWNER_LINE = re.compile(r'ensure_dir\s+"\$\{DATA_DIR\}/flink"\s+[^"]*"([^"]+)"')
FLINK_OWNER_FN = re.compile(r"flink_container_owner\(\)\s*\{(.*?)\n\}", re.DOTALL)
FLINK_OWNER_DEFAULT = re.compile(r"printf '(\d+):(\d+)'")
#: compose 侧的两条约定：检查点目录必须落在 bind 卷内
#: - checkpoint dir：JM/TM 各一份 + 作业对账侧车 flink-job-reconciler 提交侧一份（V1.30.8：
#:   作业图在提交进程组装，缺该键则检查点无处落盘、KafkaSource 永不提交位点）
#: - bind 卷：仅 JM 与 TM 各一份（侧车只传配置、不写检查点，不需要挂数据卷）
COMPOSE_CHECKPOINT_DIR = "execution.checkpointing.dir: file:///opt/flink/data/checkpoints"
COMPOSE_FLINK_VOLUME = "${DATA_DIR:-/data}/flink:/opt/flink/data"


def check_flink_checkpoint_owner_contract() -> None:
    """校验「Flink 数据目录属主 == 容器运行用户」在 install.sh / compose / K8s 三处同值。

    历史故障（V1.19.16 现场）：install.sh 把 ${DATA_DIR}/flink 预建为 root:root 0755，而 JM/TM
    以非 root 的 flink 用户（UID 9999）运行——一开周期性检查点，Flink 就建不了
    `file:/opt/flink/data/checkpoints/<job>/shared`，三个作业全死在提交期。这条假设在「从未
    真正做过检查点」的时期不会被任何路径验证，只靠人记忆不可靠，固化为门禁。
    """
    install_sh = ROOT / "scripts" / "install.sh"
    if not install_sh.is_file():
        fail("scripts/install.sh 不存在（无法校验 Flink 数据目录属主）")
        return
    text = install_sh.read_text(encoding="utf-8")
    match = FLINK_DIR_OWNER_LINE.search(text)
    if not match:
        fail('scripts/install.sh 未找到 ensure_dir "${DATA_DIR}/flink" …（Flink 数据目录必须显式预建属主）')
        return
    owner_arg = match.group(1)
    if "flink_container_owner" not in owner_arg:
        fail(
            f"scripts/install.sh 的 flink 数据目录属主为字面量 {owner_arg}：容器以非 root 运行，"
            "root:root 会让检查点建目录失败（必须由 flink_container_owner 探测，兜底与 K8s runAsUser 同值）"
        )
        return
    fn_body = FLINK_OWNER_FN.search(text)
    default_match = FLINK_OWNER_DEFAULT.search(fn_body.group(1)) if fn_body else None
    if not fn_body or not default_match:
        fail("scripts/install.sh 的 flink_container_owner() 缺少 `printf 'uid:gid'` 兜底值")
        return
    uid, gid = default_match.group(1), default_match.group(2)

    problems: list[str] = []
    k8s_owners: set[tuple[str, str]] = set()
    for name in ("02-jobmanager.yaml", "03-taskmanager.yaml"):
        path = K8S_DIR / "flink" / name
        if not path.is_file():
            problems.append(f"{rel(path)} 不存在")
            continue
        for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")):
            # 同文件常附带 Service（02-jobmanager.yaml 里就有），它们没有 Pod 模板，不参与归属对账
            if not isinstance(doc, dict) or doc.get("kind") not in ("Deployment", "StatefulSet"):
                continue
            sc = ((((doc.get("spec") or {}).get("template") or {}).get("spec") or {}).get("securityContext")) or {}
            if not sc:
                problems.append(f"{rel(path)}: 缺 pod securityContext（挂载卷的属主只能靠 fsGroup）")
                continue
            if not sc.get("runAsNonRoot"):
                problems.append(f"{rel(path)}: Flink 容器未声明 runAsNonRoot: true")
            if sc.get("fsGroup") is None:
                problems.append(f"{rel(path)}: 缺 fsGroup（挂载卷对新 Pod 内进程不可写）")
            k8s_owners.add((str(sc.get("runAsUser")), str(sc.get("runAsGroup"))))
    if k8s_owners and k8s_owners != {(uid, gid)}:
        problems.append(
            "flink 运行用户 UID/GID 两处不一致："
            f"install.sh 兜底 {uid}:{gid} vs K8s {sorted(k8s_owners)}（compose 侧 bind 目录按前者归属）"
        )

    compose = ROOT / "infra" / "deploy" / "docker-compose.yml"
    if compose.is_file():
        compose_text = compose.read_text(encoding="utf-8")
        for needle, want, where in (
            (COMPOSE_CHECKPOINT_DIR, 3, "JM、TM 与对账侧车 flink-job-reconciler 各一份"),
            (COMPOSE_FLINK_VOLUME, 2, "JM 与 TM 各一份；侧车不写检查点、不挂数据卷"),
        ):
            got = compose_text.count(needle)
            if got != want:
                problems.append(f"compose 侧 {needle!r} 出现 {got} 次（期望 {want}：{where}）")
    else:
        problems.append("infra/deploy/docker-compose.yml 不存在")

    for item in problems:
        fail(item)
    if not problems:
        ok(
            "Flink 检查点目录契约三处对齐"
            f"（install.sh 兜底属主 {uid}:{gid} == K8s runAsUser/runAsGroup，"
            "JM/TM 的 checkpoint dir 均在 bind 卷内，提交侧车沿用同一目录配置）"
        )


#: 函数定义行（`name() {`）——用于圈出函数体范围
FUNC_DEF_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*\(\)\s*\{")
#: 走 stdout 的日志级别（common.sh 的 `_hc_emit` 只把 ERROR 送 stderr，其余均在 stdout）
STDOUT_LOG_RE = re.compile(r"\blog_(info|success|warn|debug)\b")
#: `$(func …)` 命令替换——返回值就是该函数写到 stdout 的全部内容
CAPTURE_RE = re.compile(r"\$\(\s*([A-Za-z_][A-Za-z0-9_]*)\b")
#: 显式豁免标记（同 `# shellcheck disable=` 的用法）：必须附理由
STDOUT_OK_MARK = "# stdout-ok"


def check_captured_function_stdout_purity() -> None:
    """被 `$(func)` 捕获的 shell 函数，stdout 只能写返回值（日志一律 >&2）。

    现场（V1.19.17 实录）：`install.sh` 的 `flink_container_owner()` 在 `printf` 之后调了
    `log_info`（INFO/SUCCESS/WARN 都走 stdout），于是 `$(flink_container_owner)` 拿到的是
    「9999:9999 + 整行日志」；这串东西直接当 chown 的属主参数 ⇒ `chown: 无效的组`，
    而当时的 `ensure_dir` 不看退出码照样报 SUCCESS ⇒ **Step 3 的属主自愈从未生效**。
    这类缺陷“值本身是对的”，静态对账（check_flink_checkpoint_owner_contract）看不出来，只能拿形状判据拦住。
    """
    scripts = sorted((ROOT / "scripts").glob("*.sh"))
    if not scripts:
        fail("未找到 scripts/*.sh（无法校验命令替换的 stdout 纯度）")
        return
    bodies: dict[str, tuple[str, list[int]]] = {}
    captured: set[str] = set()
    for path in scripts:
        current: str | None = None
        hits: list[int] = []
        for idx, line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            captured.update(name for name in CAPTURE_RE.findall(line) if "stdout-ok" not in line)
            if current is None:
                m = FUNC_DEF_RE.match(line)
                if m:
                    current, hits = m.group(1), []
                continue
            if STDOUT_LOG_RE.search(line) and ">&2" not in line and STDOUT_OK_MARK not in line:
                hits.append(idx)
            if line.startswith("}"):
                bodies.setdefault(current, (path.name, hits))
                current = None
    offenders = [(n, bodies[n]) for n in sorted(bodies) if bodies[n][1] and n in captured]
    if offenders:
        detail = "；".join(
            f"{fname}:{','.join(map(str, hits))} 被 $({name} …) 捕获" for name, (fname, hits) in offenders
        )
        fail(
            "命令替换捕获的函数向 stdout 打日志（返回值会被拼上整行日志，当参数用就是坏数据）："
            f"{detail} => 改 >&2；确属不可达分支则加 '{STDOUT_OK_MARK} 理由'"
        )
    else:
        ok(
            f"被命令替换捕获的 shell 函数 stdout 纯净（已解析 {len(bodies)} 个函数、"
            f"{len(captured & set(bodies))} 个被捕获调用，日志均走 >&2 或已显式豁免）"
        )


#: install.sh 步骤调度契约（V1.19.19）：步数常量 / 描述表 / case 臂三者必须一一对账
INSTALL_TOTAL_STEPS_RE = re.compile(r"^TOTAL_STEPS=(\d+)", re.MULTILINE)
INSTALL_DESC_BLOCK_RE = re.compile(r"^STEP_DESCRIPTIONS=\(\n(.*?)\n\)", re.MULTILINE | re.DOTALL)
INSTALL_DESC_ITEM_RE = re.compile(r'^\s*"([^"]+)"\s*$', re.MULTILINE)
INSTALL_CASE_ARM_RE = re.compile(
    r'^\s*(\d+)\)\s+run_step\s+(\d+)\s+"\$\{STEP_DESCRIPTIONS\[(\d+)\]\}"\s+(step_\w+)', re.MULTILINE
)


def _shell_function_body(text: str, name: str) -> str | None:
    """取 shell `name() { … }` 的函数体（结束于首个行首 `}`）；未定义返回 None。"""
    lines = text.splitlines()
    start: int | None = None
    for idx, line in enumerate(lines):
        m = FUNC_DEF_RE.match(line)
        if start is None:
            if m and m.group(1) == name:
                start = idx + 1
            continue
        if line.startswith("}"):
            return "\n".join(lines[start:idx])
    return None


def check_install_step_dispatch_coverage() -> None:
    """install.sh 的步数常量 / 描述表 / case 分派 / 参数文档必须互相对账。

    拦住两类“静默跑错”：
      ① 加了 Step 14（TOTAL_STEPS / STEP_DESCRIPTIONS）却漏了 `run_all_steps` 的 case 臂，
         或臂里的 `run_step N` / `STEP_DESCRIPTIONS[i]` 与步号错位 ⇒ 该步要么报“内部错误”
         要么被跳掉而日志文案说的是另一个步；
      ② run_all_steps 缺下界（--step）或上界（--only-step）判定 ⇒ “只跑一步”会跟成“跑完整链”
         （V1.19.17 实录：本意重跑 Step 3，实际重建了镜像并 recreate 了 flink-jm/flink-tm）；
      ③ parse_args 新增长选项却漏写 usage —— 运维照帮助敲不到，或照手册敲成“未知参数”。
    只靠人记忆不可靠，固化为门禁。
    """
    path = ROOT / "scripts" / "install.sh"
    if not path.is_file():
        fail("未找到 scripts/install.sh（无法校验步骤分派覆盖）")
        return
    text = path.read_text(encoding="utf-8", errors="replace")
    problems: list[str] = []
    total = 0
    descs: list[str] = []
    seen_steps: list[int] = []

    m_step = INSTALL_TOTAL_STEPS_RE.search(text)
    if m_step is None:
        problems.append("解析不到 `TOTAL_STEPS=<n>`")
    else:
        total = int(m_step.group(1))

    m_desc = INSTALL_DESC_BLOCK_RE.search(text)
    if m_desc is None:
        problems.append("解析不到 STEP_DESCRIPTIONS 数组")
    else:
        descs = INSTALL_DESC_ITEM_RE.findall(m_desc.group(1))
        if total and len(descs) != total:
            problems.append(f"STEP_DESCRIPTIONS 有条目 {len(descs)} 个，TOTAL_STEPS={total}")

    body = _shell_function_body(text, "run_all_steps")
    if body is None:
        problems.append("解析不到 run_all_steps() 函数体")
    else:
        seen_fns: dict[str, int] = {}
        for case_s, step_s, idx_s, fn_s in INSTALL_CASE_ARM_RE.findall(body):
            case_no, step_no, desc_idx = int(case_s), int(step_s), int(idx_s)
            if case_no != step_no:
                problems.append(f"case 臂 {case_no}) 调用的是 run_step {step_no}（分支与步号不一致）")
            if desc_idx + 1 != step_no:
                problems.append(f"Step {step_no} 取 STEP_DESCRIPTIONS[{desc_idx}]（描述与步号错位）")
            if fn_s in seen_fns:
                problems.append(f"步骤函数 {fn_s} 被 {seen_fns[fn_s]} 与 {step_no} 两个臂引用")
            seen_fns[fn_s] = step_no
            seen_steps.append(step_no)
        if total:
            missing = sorted(set(range(1, total + 1)) - set(seen_steps))
            extra = sorted(set(seen_steps) - set(range(1, total + 1)))
            if missing:
                problems.append(
                    f"run_all_steps 缺少步号分派：{missing}（这些步只会落到 `*)` 内部错误，或被静默跳过而脚本照报成功）"
                )
            if extra:
                problems.append(f"run_all_steps 分派了区间外的步号：{extra}（TOTAL_STEPS={total}）")
        defined = {fm.group(1) for line in text.splitlines() if (fm := FUNC_DEF_RE.match(line))}
        undefined = sorted(fn for fn in seen_fns if fn not in defined)
        if undefined:
            problems.append(f"case 臂引用的步骤函数未定义：{undefined}")
        for pattern, label in (
            (r'-lt "\$START_STEP"', "下界跳过（--step 续跑）"),
            (r'-gt "\$STOP_STEP"', "上界跳过（--only-step 单步）"),
        ):
            if not re.search(pattern, body):
                problems.append(f"run_all_steps 缺少{label}判定 `{pattern}`——单步/续跑会跑成整链")

    pa_body = _shell_function_body(text, "parse_args")
    usage_body = _shell_function_body(text, "usage")
    if pa_body is None or usage_body is None:
        problems.append("解析不到 parse_args()/usage() 函数体")
    else:
        opts: list[str] = []
        for line in pa_body.splitlines():
            stripped = line.strip()
            if not stripped.endswith(")") or stripped.startswith("#"):
                continue
            toks = [t.strip() for t in stripped[:-1].split("|")]
            if not toks or not all(t.startswith("-") or t == "*" for t in toks):
                continue
            opts.extend(t for t in toks if t.startswith("--"))
        undocumented = sorted({o for o in opts if o not in usage_body})
        if undocumented:
            problems.append(f"长选项未写进 usage()：{undocumented}")

    if problems:
        for item in problems:
            fail(item)
    else:
        ok(
            f"install.sh 步骤分派与参数文档对齐（{total} 步 / {len(descs)} 条描述 / "
            f"{len(seen_steps)} 个 case 臂，上下界跳过判定与 usage 齐备）"
        )


def _emit_line(line: str) -> None:
    """输出单行结论；控制台码页编不出某个符号时降级替换，**绝不让校验器因 print 崩掉**。

    （Windows 默认 GBK 码页装不下 `⇒` 这类箭头——实录：新门禁一上，整个校验器在
    `print(line)` 处抛 UnicodeEncodeError，前面 18 项的结论全部丢。结论比字形重要。）
    """
    try:
        print(line)
    except UnicodeEncodeError:
        enc = getattr(sys.stdout, "encoding", None) or "ascii"
        print(line.encode(enc, "replace").decode(enc, "replace"))


def main() -> int:
    documents = load_documents()
    if not documents:
        fail(f"未在 {rel(K8S_DIR)} 找到任何 K8s 文档")
    else:
        ok(f"加载 K8s 文档 {len(documents)} 个")
        check_api_versions(documents)
        check_workloads(documents)
        check_configmaps(documents)
        check_service_ports(documents)
        check_version_placeholder()
        check_autoscaling(documents)
        check_disruption_budgets(documents)
        check_env_contract(documents)
        check_kafka_topics_contract(documents)
        check_minio_buckets_contract(documents)
    check_dockerfiles()
    check_monitoring_configs()
    check_kafka_cli_required_args()
    check_flink_checkpoint_owner_contract()
    check_captured_function_stdout_purity()
    check_install_step_dispatch_coverage()

    for line in checks:
        _emit_line(line)
    print()
    if failures:
        _emit_line(f"结论：{len(failures)} 项校验失败")
        return 1
    _emit_line("结论：全部校验通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
