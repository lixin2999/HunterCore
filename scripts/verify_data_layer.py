#!/usr/bin/env python3
"""HunterCore 数据层契约校验（L2）。

校验项：
  1. 契约文件齐备（contracts/database/ddl/*.sql + enums.md + er.md；contracts/kafka 清单与 Schema）
  2. DDL ↔ ORM 逐表逐列一致（列名、规范化类型、可空性、主键；
     服务私有表与共享 schema 内的服务私有表豁免，由 SERVICE_PRIVATE_SCHEMAS /
     SERVICE_OWNED_TABLES 登记并由服务侧对账测试钉住）
  3. DDL CHECK 枚举 ↔ hunter_common.database.enums 受控词表一致
  4. TimescaleDB hypertable 契约（1 day 分块 / 90 天保留）在 DDL、迁移、代码常量三处一致
  5. Alembic 离线 SQL 可生成（无需数据库），包含全部 13 张表与 hypertable/保留策略语句
  6. Kafka Topic 契约四方同步（contracts/kafka/topics.yaml、docker create-topics.sh、
     K8s kafka-init Job、scripts/init-kafka.sh）+ 死信 Topic（{topic}.dlq）创建责任逐项比对
  7. JSON Schema（draft-07）：结构合法、required 非空、examples 通过自身校验
  8. consumer-groups.yaml 消费的 Topic 均已登记、消费者组 ID 唯一
  9. Redis 键契约（contracts/database/redis-keys.yaml）↔ 各服务 x-hunter-service.redis_keys
     （键模式 / 类型 / TTL / 读写方归属；受控键全集 24 个，其中系统约束第 8 条原始清单 9 个，
     其余为实现期按「先改契约再改实现」顺序登记）
 10. 对象存储契约（contracts/database/object-storage.yaml）↔ docker 与 K8s MinIO 初始化脚本
     ↔ 各服务 x-hunter-service.minio_buckets / minio_bucket_lifecycle / 预签名 TTL（三方一致）

  11. 模型 ↔ Repository 一一对应（hunter_common.database.repositories.REPOSITORY_BY_MODEL ↔ ALL_MODELS）
  12. relationship 异步安全 lazy 策略（契约 orm-mapping.md 第 1 节白名单，禁止隐式 lazy="select"）
  13. ORM 映射与 Repository 契约文档（contracts/database/orm-mapping.md）↔ 实现同步
  14. 服务 → 共享 Repository 白名单（orm-mapping.md 第 3.5 节；禁止跨服务直查其他服务 schema）
  15. 写路径纪律与序列读取窗口规则在契约中显式声明（SAVEPOINT 顺序 / 禁止 expunge / 时序必须有窗口）

用法：python scripts/verify_data_layer.py
退出码：0 全部通过；1 存在失败项
"""
from __future__ import annotations

import io
import json
import re
import sys
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
DDL_DIR = ROOT / "contracts" / "database" / "ddl"
DB_CONTRACT_DIR = ROOT / "contracts" / "database"
KAFKA_CONTRACT_DIR = ROOT / "contracts" / "kafka"
SCHEMA_DIR = KAFKA_CONTRACT_DIR / "schemas"
COMPOSE_TOPICS_SCRIPT = ROOT / "infra" / "docker" / "kafka" / "create-topics.sh"
K8S_TOPICS_JOB = ROOT / "infra" / "k8s" / "jobs" / "kafka-init-job.yaml"
INIT_KAFKA_SCRIPT = ROOT / "scripts" / "init-kafka.sh"
VEHICLE_KAFKA_ADMIN = ROOT / "services" / "vehicle-service" / "app" / "services" / "kafka_admin.py"
ALEMBIC_INI = ROOT / "common" / "python" / "alembic.ini"
SERVICE_CONTRACT_DIR = ROOT / "contracts" / "openapi"
ORM_MAPPING_CONTRACT = DB_CONTRACT_DIR / "orm-mapping.md"
#: 契约关系表/Repository 表所在区块标记（避免误匹配其他表格）
RELATION_TABLE_START = "<!-- relationship-table:start -->"
RELATION_TABLE_END = "<!-- relationship-table:end -->"
REPOSITORY_TABLE_START = "<!-- repository-table:start -->"
REPOSITORY_TABLE_END = "<!-- repository-table:end -->"
BASE_METHODS_TABLE_START = "<!-- base-methods-table:start -->"
BASE_METHODS_TABLE_END = "<!-- base-methods-table:end -->"
#: 服务 → Repository 白名单区块标记（orm-mapping.md 第 3.5 节，禁止跨服务直查其他服务 schema）
SERVICE_REPOSITORY_TABLE_START = "<!-- service-repository-table:start -->"
SERVICE_REPOSITORY_TABLE_END = "<!-- service-repository-table:end -->"
#: 写路径纪律区块标记（SAVEPOINT 顺序 + 禁止 expunge）
WRITE_PATH_DISCIPLINE_START = "<!-- write-path-discipline:start -->"
WRITE_PATH_DISCIPLINE_END = "<!-- write-path-discipline:end -->"
#: 时序读取窗口规则区块标记
SERIES_WINDOW_RULE_START = "<!-- series-window-rule:start -->"
SERIES_WINDOW_RULE_END = "<!-- series-window-rule:end -->"
#: 共享 Repository 导入语句（from hunter_common.database[.repositories...] import ...）
SHARED_REPOSITORY_IMPORT_RE = re.compile(
    r"from\s+hunter_common\.database[\w.]*\s+import\s+([^#\n]+)"
)
#: Repository 类名（大驼峰 + Repository 后缀）
REPOSITORY_CLASS_RE = re.compile(r"\b([A-Z]\w*Repository)\b")
#: 服务 → Repository 白名单行：| `scene-service` | `SceneRepository`、`UserRepository` | 说明 |
SERVICE_REPOSITORY_ROW_RE = re.compile(r"^\|\s*`([\w-]+)`\s*\|\s*([^|]+)\|", re.MULTILINE)
#: 写路径纪律/窗口规则必须出现的关键锚点（契约不得静默丢失这些约束）
WRITE_PATH_ANCHORS = ("begin_nested", "expunge", "SAVEPOINT")
SERIES_WINDOW_ANCHORS = ("start_time", "end_time", "2001")
SERVICES_DIR = ROOT / "services"
#: 关系行：`Class.attr` 位于首列
RELATION_ROW_RE = re.compile(r"^\|\s*`([A-Za-z_]\w*)\.([a-z_]\w*)`\s*\|", re.MULTILINE)
#: Repository 行：`XxxRepository` | `Model`
REPOSITORY_ROW_RE = re.compile(r"^\|\s*`(\w+Repository)`\s*\|\s*`(\w+)`\s*\|", re.MULTILINE)
#: Repository 行整行（含「专属方法」列）：| `XxxRepository` | `Model` | `module.py` | methods |
REPOSITORY_METHOD_ROW_RE = re.compile(
    r"^\|\s*`(\w+Repository)`\s*\|\s*`(\w+)`\s*\|\s*`[^`]+`\s*\|(.+?)\|\s*$", re.MULTILINE
)
#: 方法列中的标识符；DDL 索引名前缀需排除（见 INDEX_NAME_PREFIXES）
METHOD_TOKEN_RE = re.compile(r"`([a-z_][a-z0-9_]*)`")
INDEX_NAME_PREFIXES = ("uq_", "idx_", "pk_", "ck_", "fk_")
#: 异步安全 lazy 策略白名单（contracts/database/orm-mapping.md 第 1 节）
ASYNC_SAFE_LAZY = frozenset({"selectin", "raise_on_sql"})

REDIS_CONTRACT = DB_CONTRACT_DIR / "redis-keys.yaml"
OBJECT_STORAGE_CONTRACT = DB_CONTRACT_DIR / "object-storage.yaml"
MINIO_DOCKER_INIT = ROOT / "infra" / "docker" / "minio" / "init-buckets.sh"
MINIO_K8S_INIT = ROOT / "infra" / "k8s" / "jobs" / "minio-init-job.yaml"

sys.path.insert(0, str(ROOT / "common" / "python"))

#: 契约表（fq 名称）→ 定义文件（防止漏建表/漏文件）
EXPECTED_TABLES: dict[str, str] = {
    "vehicle_svc.vehicles": "01_core.sql",
    "user_svc.users": "01_core.sql",
    "user_svc.roles": "01_core.sql",
    "user_svc.permissions": "01_core.sql",
    "user_svc.user_roles": "01_core.sql",
    "user_svc.role_permissions": "01_core.sql",
    "scene_svc.scenes": "02_scene.sql",
    "ota_svc.ota_versions": "03_ota.sql",
    "ota_svc.ota_tasks": "03_ota.sql",
    "ota_svc.ota_records": "03_ota.sql",
    "data_collector.events": "04_events.sql",
    "data_collector.vehicle_telemetry": "05_timeseries.sql",
    "data_analytics.algorithm_metrics": "05_timeseries.sql",
}

#: 服务私有 schema（独立限界上下文：自带 DDL 文件 + 服务内 ORM 模型 + 自带 Repository，
#:   不进入共享 hunter_common 元数据）——其表由服务自身契约管理，豁免于共享 13 表 L2 契约的
#:   DDL↔ORM 逐列对账。新增服务私有 schema 必须在此登记并在 orm-mapping.md §3.5 声明边界。
SERVICE_PRIVATE_SCHEMAS: frozenset[str] = frozenset({"ingest_platform", "scene_engine"})

#: 服务私有表（DDL 在共享 schema 内、ORM 模型在服务内，不入共享 ALL_MODELS）
#:   → (定义文件, 服务侧 DDL↔ORM 对账测试)。与 SERVICE_PRIVATE_SCHEMAS 同构地豁免于共享
#:   13 表逐列对账，代价是共享侧不再覆盖该表，因此**必须同时声明对账测试文件**，
#:   由校验 1 强制（文件缺失或未提及表名即失败），避免退化为「共享侧不算、服务侧无人管」的假绿。
#:   边界声明：contracts/database/er.md §1；新增此类表需同步两处登记（本字典 + er.md）。
SERVICE_OWNED_TABLES: dict[str, tuple[str, str]] = {
    "scene_svc.sim_node_registry": (
        "08_sim_nodes.sql",
        "services/scene-service/app/tests/test_sim_node_registry_ddl.py",
    ),
}

#: 契约 schema（ddl/00_schemas.sql 中必须全部创建）
EXPECTED_SCHEMAS = (
    "vehicle_svc",
    "user_svc",
    "scene_svc",
    "data_collector",
    "data_analytics",
    "ota_svc",
    "remote_control",
    "gateway",
)

#: 平台内部 Topic 契约（名称 → 分区数、保留毫秒）——与设计文档/基座一致，改动需同步 4 处
EXPECTED_PLATFORM_TOPICS: dict[str, tuple[int, int]] = {
    "telemetry_raw": (12, 604_800_000),
    "telemetry_clean": (12, 604_800_000),
    "event_raw": (6, 2_592_000_000),
    "sensor_file": (3, 604_800_000),
    "analytics_result": (6, 2_592_000_000),
    "alert_event": (3, 2_592_000_000),
    "algorithm_metrics": (6, 604_800_000),
}

#: ingest-platform 数据消费/解析 Topic 契约（V1.20.4，topics.yaml#ingest_platform_topics）。
#: 与 platform_topics 分开维护：仅 `EXPECTED_INGEST_CONSUMED` 中的订阅 Topic 派生 {topic}.dlq
#: （基础设施类失败经 hunter_common 消费者转投）；数据/字段级失败走自建 DLT ingest.dlt。
#: 同步四处：topics.yaml#ingest_platform_topics ↔ create-topics.sh ↔ kafka-init-job ↔ init-kafka.sh#INGEST_TOPIC_SPECS
EXPECTED_INGEST_TOPICS: dict[str, tuple[int, int]] = {
    "vehicle.bag.manifest": (3, 604_800_000),
    "vehicle.bag.task.status": (3, 604_800_000),
    "vehicle.bag.parse.progress": (3, 604_800_000),
    "vehicle.bag.artifact.uploaded": (6, 604_800_000),
    "vehicle.agent.heartbeat": (6, 604_800_000),
    "vehicle.agent.alert": (3, 2_592_000_000),
    "vehicle.agent.cmd.ack": (3, 604_800_000),
    "vehicle.agent.cmd": (3, 604_800_000),
    "platform.derived.ready.v1": (3, 2_592_000_000),
    "platform.bag.qc_failed.v1": (3, 2_592_000_000),
    "platform.clip.created.v1": (3, 2_592_000_000),
    "platform.dataset.ready.v1": (3, 2_592_000_000),
    "ingest.dlt": (3, 2_592_000_000),
}

#: CARLA 仿真动态 Topic（topics.yaml#carla_topics；不静态创建，按 sim_id 由 scene-service 创建）
EXPECTED_CARLA_TOPICS: dict[str, tuple[int, int]] = {
    "carla.{sim_id}.vil_state": (3, 86_400_000),
    "carla.{sim_id}.sensor_data": (3, 604_800_000),
    # V1.29.0：SIL/VIL 统一闭环（VIL 下行安全约束 + 真 SIL 边缘链路）
    "carla.{sim_id}.vil_constraint": (3, 86_400_000),
    "carla.{sim_id}.edge_sensor": (3, 86_400_000),
    "carla.{sim_id}.edge_control": (3, 86_400_000),
}

#: V1.30.0 仿真链路质量受控词表（quality_flags / invalid_reasons 共用）
#: 三份 carla_*.schema.json 的 enum 必须与此逐项一致（单一事实来源）。
EXPECTED_QUALITY_FLAGS: tuple[str, ...] = (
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

#: 仿真端节点级独立回传 Topic（topics.yaml#simulation_node_topics；V1.24.2）
#: 不静态创建，按 node_id 由 scene-service 一键开通（provisionSimNode）创建 / deprovision 删除。
EXPECTED_SIMULATION_TOPICS: dict[str, tuple[int, int]] = {
    "simulation.{node_id}.result": (3, 604_800_000),
}

#: 被 ingest 消费的订阅 Topic（派生 {topic}.dlq；分区继承源 Topic、保留取 naming.dlq_retention_ms）
EXPECTED_INGEST_CONSUMED: tuple[str, ...] = (
    "vehicle.bag.manifest",
    "vehicle.bag.task.status",
    "vehicle.bag.parse.progress",
    "vehicle.bag.artifact.uploaded",
    "vehicle.agent.heartbeat",
    "vehicle.agent.alert",
    "vehicle.agent.cmd.ack",
)

#: 车端 Topic 契约（名称模式 → 分区数、acks、频率）
EXPECTED_VEHICLE_TOPICS: dict[str, tuple[int, str, str]] = {
    "hunter.{vehicle_id}.telemetry": (6, "1", "10-50Hz"),
    "hunter.{vehicle_id}.event": (3, "all", "事件触发"),
    "hunter.{vehicle_id}.health": (3, "0", "1Hz"),
    "hunter.{vehicle_id}.command": (3, "all", "按需"),
    "hunter.{vehicle_id}.command_result": (3, "all", "按需"),
    "hunter.{vehicle_id}.ota_notify": (3, "all", "按需"),
    "hunter.{vehicle_id}.ota_status": (3, "all", "状态变更"),
    "hunter.{vehicle_id}.remote_control": (3, "all", "20Hz"),
    "hunter.broadcast.command": (3, "all", "按需"),
}

#: Redis 受控键契约（键模式 → (类型, TTL 秒)；None = 不过期）——来源：系统关键约束第 8 条
#: 改动需同步 contracts/database/redis-keys.yaml 与各服务 x-hunter-service.redis_keys 声明
EXPECTED_REDIS_KEYS: dict[str, tuple[str, int | None]] = {
    "session:{user_id}": ("String", 3600),  # V1.27.1：G-04① 30min → 60min（原系统关键约束第 8 条 7200）
    "vehicle:status:{vehicle_id}": ("Hash", None),
    "vehicle:online:set": ("Set", None),
    "rate_limit:{ip}:{api}": ("String", 1),  # V1.21.9：窗口从 60s 改为 1s（契约附录 D 单位为 QPS）
    "ota:progress:{task_id}": ("Hash", 86400),
    "rc:session:{vehicle_id}": ("Hash", None),
    "cache:scene:{scene_id}": ("String(JSON)", 3600),
    "rc:lock:{vehicle_id}": ("String", 30),
    "analytics:ingest_latency": ("String(JSON)", 300),  # 入库延迟指标缓存（pending #10 结案，redis-keys.yaml pending #9）
    # CARLA 仿真链路（VIL 数据面 + 回传面）
    "vil:session:{vehicle_id}": ("String(JSON)", 7200),
    "vil:active": ("Set", None),
    "sim:instance:{sim_instance_id}": ("String(JSON)", 86400),
    "carla:sim:{sim_id}:status": ("String(JSON)", 86400),
    "carla:sim:{sim_id}:metrics": ("String(JSON)", 86400),
    "carla:sim:{sim_id}:events": ("List(JSON)", 86400),
    "carla:sim:{sim_id}:artifacts": ("Hash", 86400),
    # 服务令牌会话（V1.23.6）：与 session:{user_id} 隔离，默认 7 天，上限 30 天
    "session:service:{client_id}": ("String", 604800),
    # 仿真节点动态地址直推（V1.24.0）：TTL 均为默认值（可环境变量调）
    "sim:node:{node_id}": ("String(JSON)", 90),
    "sim:node:seen": ("ZSet", None),
    "sim:instance:active": ("ZSet", None),
    "sim:runtime:{sim_instance_id}": ("String(JSON)", 86400),
}

#: MinIO Bucket 契约（名称 → 过期天数；None = 永久）——来源：系统关键约束第 7 条（名称不可更改）
EXPECTED_BUCKETS: dict[str, int | None] = {
    "hunter-raw-data": 30,
    "hunter-rosbag": 30,  # Tag 级规则（G-12）：hunter-retention=regular 30 天，event 永久（见 EXPECTED_ROSBAG_TAG_DAYS）
    "hunter-video": 90,
    "hunter-ota-packages": None,
    "hunter-reports": None,
    "hunter-logs": 30,
    "hunter-scene-assets": None,
    # V1.20.4 ingest-platform 数据湖层（永久；契约名称不可更改）
    "hunter-derived": None,
    "hunter-datasets": None,
}

#: hunter-rosbag Tag 级生命周期（G-12：对象 Tag 选择器 → 过期天数；None = 无过期规则 = 永久）
EXPECTED_ROSBAG_TAG_DAYS: dict[str, int | None] = {
    "hunter-retention=regular": 30,
    "hunter-retention=event": None,
}

#: 预签名 URL 有效期（系统关键约束第 7 条：上传 1 小时 / 下载 15 分钟）
EXPECTED_PRESIGN_TTL: dict[str, int] = {
    "upload_expires_in_seconds": 3600,
    "download_expires_in_seconds": 900,
}

#: 各服务契约必须声明的预签名 TTL 集合（object-storage.yaml cross_check 第 3 条）
EXPECTED_SERVICE_PRESIGN_TTL: dict[str, set[int]] = {
    "data-collector": {3600, 900},
    "data-analytics": {3600, 900},
    "ota-service": {3600, 900},
    "scene-service": {900},
    "remote-control": {900},
}

#: 必须存在的消息 Schema（topic/pattern → schema 文件）
EXPECTED_SCHEMAS_FILES = (
    "telemetry.schema.json",
    "event.schema.json",
    "health.schema.json",
    "command.schema.json",
    "command_result.schema.json",
    "ota_notify.schema.json",
    "ota_status.schema.json",
    "remote_control.schema.json",
    "analytics_result.schema.json",
    "sensor_file.schema.json",
    "alert_event.schema.json",
    "algorithm_metrics.schema.json",
    "carla_vil_state.schema.json",
    "carla_sensor_data.schema.json",
    "carla_vil_constraint.schema.json",
    "carla_edge_sensor.schema.json",
    "carla_edge_control.schema.json",
)

CREATE_TABLE_RE = re.compile(
    r"CREATE TABLE\s+(?:IF NOT EXISTS\s+)?([A-Za-z_][\w.]*)\s*\((.*?)\n\);", re.DOTALL
)
CREATE_SCHEMA_RE = re.compile(r"CREATE SCHEMA IF NOT EXISTS\s+([a-z_][\w]*)")
CHECK_IN_RE = re.compile(r"([a-z_][\w]*)\s+IN\s*\(([^)]*)\)", re.IGNORECASE)
QUOTED_RE = re.compile(r"'([^']*)'")
COLUMN_STOP_WORDS = {
    "NOT",
    "NULL",
    "DEFAULT",
    "CHECK",
    "REFERENCES",
    "PRIMARY",
    "UNIQUE",
    "GENERATED",
    "COLLATE",
    "CONSTRAINT",
}

#: MinIO 初始化脚本解析（docker init-buckets.sh 与 K8s Job 内嵌脚本同格式）
MINIO_CREATE_BUCKET_RE = re.compile(r'create_bucket\s+"([\w.-]+)"')
MINIO_ADD_EXPIRY_RE = re.compile(r'add_expiry\s+"([\w.-]+)"\s+(\d+)(?:\s+"([^"]*)")?')
MINIO_ENCRYPT_BUCKET_RE = re.compile(r'encrypt_bucket\s+"([\w.-]+)"')
#: 契约中以配置键形式声明的预签名 TTL（如 remote-control：RC_PRESIGNED_DOWNLOAD_EXPIRE_SECONDS（默认 900））
PRESIGN_CONFIG_TTL_RE = re.compile(r"[A-Z_]*(?:PRESIGN)[A-Z_]*(?:EXPIRE)[A-Z_]*（默认\s*(\d+)）")
#: Redis 键命名规范 <domain>:<entity>[:<qualifier>]（全小写 + 冒号分隔 + 花括号占位符）
REDIS_KEY_NAMING_RE = re.compile(r"^[a-z0-9_:{}-]+$")

failures: list[str] = []
checks: list[str] = []


def ok(msg: str) -> None:
    checks.append(f"[PASS] {msg}")


def fail(msg: str) -> None:
    failures.append(f"[FAIL] {msg}")
    checks.append(f"[FAIL] {msg}")


def normalize_type(raw: str) -> str:
    """DDL/ORM 类型规范化（统一比较口径）。"""
    normalized = " ".join(raw.upper().split())
    normalized = normalized.replace("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")
    if normalized.startswith("BIGSERIAL"):
        normalized = normalized.replace("BIGSERIAL", "BIGINT")
    elif normalized.startswith("SERIAL"):
        normalized = normalized.replace("SERIAL", "INTEGER")
    return normalized


def split_top_level(body: str) -> list[str]:
    """按顶层逗号切分 CREATE TABLE 主体（忽略括号内的逗号，如 CHECK (...)）。"""
    items: list[str] = []
    depth = 0
    current: list[str] = []
    for char in body:
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        if char == "," and depth == 0:
            items.append("".join(current))
            current = []
        else:
            current.append(char)
    tail = "".join(current).strip()
    if tail:
        items.append(tail)
    return items


def parse_ddl() -> dict[str, dict[str, Any]]:
    """解析 DDL 契约 → ``{fq_table: {"columns": {name: {...}}, "pk": [...], "file": ...}}``。"""
    tables: dict[str, dict[str, Any]] = {}
    for path in sorted(DDL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        for match in CREATE_TABLE_RE.finditer(text):
            fq_name = match.group(1)
            # 先剔离行注释再切分：注释内的逗号（如 vehicles.provision_status 的 JSON 结构示例）
            # 会把 CREATE TABLE 主体从注释中间切开，残段（"ts":1700000000 等）被当作列名→假阳性
            body = re.sub(r"--[^\n]*", "", match.group(2))
            columns: dict[str, dict[str, Any]] = {}
            pk_columns: list[str] = []
            for item in split_top_level(body):
                line = " ".join(item.split())
                if not line:
                    continue
                upper = line.upper()
                if upper.startswith("PRIMARY KEY"):
                    pk_columns.extend(re.findall(r"[a-z_][\w]*", line.split("(", 1)[1]))
                    continue
                if upper.startswith(("CONSTRAINT", "CHECK", "FOREIGN", "UNIQUE", "EXCLUDE")):
                    continue
                tokens = line.split()
                name = tokens[0].lower()
                type_tokens: list[str] = []
                for token in tokens[1:]:
                    if token.upper().rstrip(",") in COLUMN_STOP_WORDS:
                        break
                    type_tokens.append(token)
                inline_pk = "PRIMARY KEY" in upper
                columns[name] = {
                    "type": normalize_type(" ".join(type_tokens)),
                    "nullable": "NOT NULL" not in upper,
                }
                if inline_pk:
                    pk_columns.append(name)
            # 主键列隐含 NOT NULL（DDL 内联 PRIMARY KEY 未显式声明）
            for pk_name in pk_columns:
                if pk_name in columns:
                    columns[pk_name]["nullable"] = False
            tables[fq_name] = {"columns": columns, "pk": pk_columns, "file": path.name}
    return tables


def orm_tables() -> dict[str, dict[str, Any]]:
    """读取 SQLAlchemy metadata → ``{fq_table: {"columns": {...}, "pk": [...]}}``。"""
    import hunter_common.database.models  # noqa: F401  (register models)
    from hunter_common.database.base import Base
    from sqlalchemy.dialects import postgresql

    dialect = postgresql.dialect()
    tables: dict[str, dict[str, Any]] = {}
    for key, table in Base.metadata.tables.items():
        columns: dict[str, dict[str, Any]] = {}
        for column in table.columns:
            columns[column.name] = {
                "type": normalize_type(column.type.compile(dialect=dialect)),
                "nullable": bool(column.nullable),
            }
        tables[key] = {
            "columns": columns,
            "pk": [column.name for column in table.primary_key.columns],
        }
    return tables


def check_contract_files() -> None:
    """校验 1：契约文件齐备。"""
    for name in sorted({*EXPECTED_TABLES.values(), "00_schemas.sql"}):
        path = DDL_DIR / name
        if path.is_file():
            ok(f"DDL 契约存在: contracts/database/ddl/{name}")
        else:
            fail(f"缺失 DDL 契约: contracts/database/ddl/{name}")
    for fq_name, (ddl_file, parity_test) in sorted(SERVICE_OWNED_TABLES.items()):
        if (DDL_DIR / ddl_file).is_file():
            ok(f"服务私有表 DDL 契约存在: contracts/database/ddl/{ddl_file}（{fq_name}）")
        else:
            fail(f"缺失服务私有表 DDL: contracts/database/ddl/{ddl_file}（{fq_name}）")
        test_path = ROOT / parity_test
        covered = test_path.is_file() and fq_name in test_path.read_text(encoding="utf-8")
        if covered:
            ok(f"服务私有表对账测试就位: {parity_test}")
        else:
            fail(f"服务私有表 {fq_name} 豁免共享对账但无服务侧对账测试: {parity_test}")
    for name in ("README.md", "er.md", "enums.md", "orm-mapping.md"):
        path = DB_CONTRACT_DIR / name
        if path.is_file():
            ok(f"数据库契约文档存在: contracts/database/{name}")
        else:
            fail(f"缺失数据库契约文档: contracts/database/{name}")

    schemas_sql = DDL_DIR / "00_schemas.sql"
    if schemas_sql.is_file():
        found = set(CREATE_SCHEMA_RE.findall(schemas_sql.read_text(encoding="utf-8")))
        missing = set(EXPECTED_SCHEMAS) - found
        if missing:
            fail(f"00_schemas.sql 缺少 schema 定义: {sorted(missing)}")
        else:
            ok(f"schema 定义齐备（{len(EXPECTED_SCHEMAS)} 个）")

    for name in ("topics.yaml", "consumer-groups.yaml", "README.md"):
        path = KAFKA_CONTRACT_DIR / name
        if path.is_file():
            ok(f"Kafka 契约存在: contracts/kafka/{name}")
        else:
            fail(f"缺失 Kafka 契约: contracts/kafka/{name}")

    found_schemas = {path.name for path in SCHEMA_DIR.glob("*.schema.json")}
    missing_schemas = sorted(set(EXPECTED_SCHEMAS_FILES) - found_schemas)
    if missing_schemas:
        fail(f"缺失消息 JSON Schema: {missing_schemas}")
    else:
        ok(f"消息 JSON Schema 齐备（{len(EXPECTED_SCHEMAS_FILES)} 个）")


def check_ddl_orm_parity() -> tuple[dict[str, Any], dict[str, Any]]:
    """校验 2：DDL ↔ ORM 表/列/类型/可空性/主键完全一致。"""
    ddl = parse_ddl()
    orm = orm_tables()
    before = len(failures)

    # 服务私有表豁免共享 13 表对账：整 schema 私有（SERVICE_PRIVATE_SCHEMAS）
    # 与共享 schema 内的服务私有表（SERVICE_OWNED_TABLES，ORM 在服务内）两类，均由服务侧测试钉住
    def _is_shared(fq_name: str) -> bool:
        return (
            fq_name.split(".", 1)[0] not in SERVICE_PRIVATE_SCHEMAS
            and fq_name not in SERVICE_OWNED_TABLES
        )

    shared_ddl = {t for t in ddl if _is_shared(t)}
    shared_orm = {t for t in orm if _is_shared(t)}

    missing_tables = sorted(set(EXPECTED_TABLES) - set(shared_ddl))
    extra_tables = sorted(set(shared_ddl) - set(EXPECTED_TABLES))
    if missing_tables:
        fail(f"DDL 缺失契约表: {missing_tables}")
    if extra_tables:
        fail(f"DDL 出现契约外新增表: {extra_tables}（需先更新契约并评审）")
    if not missing_tables and not extra_tables:
        ok(f"DDL 表清单与契约一致（{len(EXPECTED_TABLES)} 张）")

    orm_missing = sorted(set(EXPECTED_TABLES) - set(shared_orm))
    orm_extra = sorted(set(shared_orm) - set(EXPECTED_TABLES))
    if orm_missing:
        fail(f"ORM 缺失契约表映射: {orm_missing}")
    if orm_extra:
        fail(f"ORM 出现契约外表: {orm_extra}")
    if not orm_missing and not orm_extra:
        ok(f"ORM 表清单与契约一致（{len(orm)} 张）")

    for fq_name in sorted(set(EXPECTED_TABLES) & set(ddl) & set(orm)):
        ddl_columns = ddl[fq_name]["columns"]
        orm_columns = orm[fq_name]["columns"]
        file_name = EXPECTED_TABLES[fq_name]

        only_ddl = sorted(set(ddl_columns) - set(orm_columns))
        only_orm = sorted(set(orm_columns) - set(ddl_columns))
        if only_ddl:
            fail(f"{fq_name}: ORM 缺少列 {only_ddl}（见 {file_name}）")
        if only_orm:
            fail(f"{fq_name}: ORM 多出列 {only_orm}（契约外新增字段需评审）")

        for name in sorted(set(ddl_columns) & set(orm_columns)):
            ddl_spec, orm_spec = ddl_columns[name], orm_columns[name]
            if ddl_spec["type"] != orm_spec["type"]:
                fail(f"{fq_name}.{name}: 类型不一致 DDL={ddl_spec['type']} ORM={orm_spec['type']}")
            if ddl_spec["nullable"] != orm_spec["nullable"]:
                fail(
                    f"{fq_name}.{name}: 可空性不一致 "
                    f"DDL={'NULL' if ddl_spec['nullable'] else 'NOT NULL'} "
                    f"ORM={'NULL' if orm_spec['nullable'] else 'NOT NULL'}"
                )
        if sorted(ddl[fq_name]["pk"]) != sorted(orm[fq_name]["pk"]):
            fail(
                f"{fq_name}: 主键不一致 "
                f"DDL={sorted(ddl[fq_name]['pk'])} ORM={sorted(orm[fq_name]['pk'])}"
            )

    if len(failures) == before:
        ok("DDL ↔ ORM 逐列一致（列名/类型/可空性/主键）")
    return ddl, orm


def parse_ddl_checks() -> dict[str, dict[str, set[str]]]:
    """解析 DDL 中的 ``CHECK (col IN (...))`` → ``{fq_table: {col: {values}}}``。"""
    result: dict[str, dict[str, set[str]]] = {}
    for path in sorted(DDL_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        for match in CREATE_TABLE_RE.finditer(text):
            fq_name, body = match.group(1), match.group(2)
            per_column: dict[str, set[str]] = {}
            for column, values in CHECK_IN_RE.findall(body):
                per_column.setdefault(column.lower(), set()).update(QUOTED_RE.findall(values))
            result[fq_name] = per_column
    return result


def check_enum_contract(ddl: dict[str, Any]) -> None:
    """校验 3：DDL CHECK 枚举 ↔ hunter_common.database.enums 受控词表一致。"""
    from hunter_common.database import enums as db_enums

    expected: dict[tuple[str, str], type] = {
        ("vehicle_svc.vehicles", "status"): db_enums.VehicleStatus,
        ("user_svc.users", "status"): db_enums.UserStatus,
        ("user_svc.roles", "status"): db_enums.RoleStatus,
        ("scene_svc.scenes", "status"): db_enums.SceneStatus,
        ("ota_svc.ota_versions", "status"): db_enums.OtaVersionStatus,
        ("ota_svc.ota_tasks", "status"): db_enums.OtaTaskStatus,
        ("ota_svc.ota_records", "status"): db_enums.OtaStatus,
        ("ota_svc.ota_records", "phase"): db_enums.OtaStatus,
        ("data_collector.events", "event_type"): db_enums.EventType,
        ("data_collector.events", "event_level"): db_enums.EventLevel,
        ("data_analytics.algorithm_metrics", "module"): db_enums.MetricModule,
    }
    ddl_checks = parse_ddl_checks()
    before = len(failures)

    for (fq_name, column), enum_class in expected.items():
        declared = ddl_checks.get(fq_name, {}).get(column)
        enum_values = {member.value for member in enum_class}
        if declared is None:
            fail(f"{fq_name}.{column}: DDL 缺少受控词表 CHECK 约束（应含 {len(enum_values)} 个取值）")
            continue
        if declared != enum_values:
            fail(
                f"{fq_name}.{column}: DDL 取值与 {enum_class.__name__} 不一致 "
                f"仅DDL={sorted(declared - enum_values)} 仅代码={sorted(enum_values - declared)}"
            )
    if len(failures) == before:
        ok(f"受控词表一致（{len(expected)} 处 CHECK ↔ StrEnum，含 19 种事件类型/9 态 OTA 状态机）")

    # 事件类型 → 等级映射完整性（data-collector 落库前校验依据）
    mapping = db_enums.EVENT_LEVEL_BY_TYPE
    missing = sorted({t.value for t in db_enums.EventType} - set(mapping))
    if missing:
        fail(f"EVENT_LEVEL_BY_TYPE 缺少事件类型映射: {missing}")
    else:
        ok(f"事件类型等级映射完整（{len(mapping)} 条）")


def check_hypertable_contract() -> None:
    """校验 4：hypertable 契约（1 day 分块 / 90 天保留）在 DDL、迁移、代码常量三处一致。"""
    from hunter_common.database.schema_names import (
        CHUNK_TIME_INTERVAL,
        HYPERTABLES,
        RETENTION_INTERVAL,
    )

    expected_tables = {
        "data_collector.vehicle_telemetry",
        "data_analytics.algorithm_metrics",
    }
    if set(HYPERTABLES) != expected_tables:
        fail(f"schema_names.HYPERTABLES 与契约不一致: {sorted(HYPERTABLES)}")
    if CHUNK_TIME_INTERVAL != "1 day" or RETENTION_INTERVAL != "90 days":
        fail(
            f"分块/保留策略常量不符契约: chunk={CHUNK_TIME_INTERVAL!r} retention={RETENTION_INTERVAL!r}"
        )

    timeseries_sql = (DDL_DIR / "05_timeseries.sql").read_text(encoding="utf-8")
    for table in sorted(expected_tables):
        if f"create_hypertable('{table}', 'time'" not in timeseries_sql:
            fail(f"05_timeseries.sql 缺少 create_hypertable: {table}")
        if f"add_retention_policy('{table}', INTERVAL '90 days'" not in timeseries_sql:
            fail(f"05_timeseries.sql 缺少 90 天保留策略: {table}")

    migration = (
        ROOT
        / "common"
        / "python"
        / "hunter_common"
        / "database"
        / "migrations"
        / "versions"
        / "0001_initial_schema.py"
    )
    migration_sql = migration.read_text(encoding="utf-8") if migration.is_file() else ""
    for keyword in ("create_hypertable", "add_retention_policy", "common_set_update_time"):
        if keyword not in migration_sql:
            fail(f"迁移 0001 缺少语句: {keyword}")
    if not failures:
        ok("hypertable 契约一致（ddl/05_timeseries.sql ↔ 迁移 0001 ↔ schema_names 常量）")


def check_alembic_offline_sql() -> None:
    """校验 5：Alembic 离线 SQL 生成成功且覆盖全部契约表（无需数据库）。"""
    try:
        from alembic import command
        from alembic.config import Config
    except ImportError as exc:  # pragma: no cover - alembic 为运行期依赖
        fail(f"alembic 未安装，无法校验迁移: {exc}")
        return

    buffer = io.StringIO()
    config = Config(str(ALEMBIC_INI))
    config.output_buffer = buffer
    try:
        command.upgrade(config, "head", sql=True)
    except Exception as exc:  # noqa: BLE001 - alembic/sqlalchemy 任意异常都必须上报为校验失败
        fail(f"Alembic 离线 SQL 生成失败: {exc!r}")
        return

    sql = buffer.getvalue()
    missing = [name for name in sorted(EXPECTED_TABLES) if f"CREATE TABLE {name}" not in sql]
    if missing:
        fail(f"迁移未创建契约表: {missing}")
    else:
        ok(f"Alembic 离线 SQL 覆盖全部契约表（{len(EXPECTED_TABLES)} 张）")

    for keyword in (
        "CREATE EXTENSION IF NOT EXISTS timescaledb",
        "create_hypertable",
        "add_retention_policy",
        "trg_scenes_set_update_time",
    ):
        if keyword not in sql:
            fail(f"迁移 SQL 缺少: {keyword}")


def check_orm_repository_layer() -> None:
    """校验 11/12/13：模型 ↔ Repository 一一对应、relationship 异步安全、契约文档同步。"""
    import hunter_common.database.models  # noqa: F401  (register models)
    from hunter_common.database.base import Base
    from hunter_common.database.models import ALL_MODELS
    from hunter_common.database.repositories import REPOSITORY_BY_MODEL
    from hunter_common.database.repository import BaseRepository

    # ---- 校验 11：模型 ↔ Repository 一一对应 ----
    model_set = set(ALL_MODELS)
    registry = dict(REPOSITORY_BY_MODEL)
    if model_set != set(registry):
        missing = sorted(model.__name__ for model in model_set - set(registry))
        extra = sorted(model.__name__ for model in set(registry) - model_set)
        fail(f"模型 ↔ Repository 未一一对应（缺 {missing}，多 {extra}）")
    else:
        mismatched = [
            repository.__name__
            for model, repository in registry.items()
            if repository.model is not model or not issubclass(repository, BaseRepository)
        ]
        if mismatched:
            fail(f"Repository.model 未绑定到对应模型或未继承 BaseRepository: {mismatched}")
        else:
            ok(f"模型 ↔ Repository 一一对应（{len(model_set)} 个模型 / Repository）")

    # ---- 校验 12：relationship 异步安全 lazy 策略 ----
    relations = {
        f"{mapper.class_.__name__}.{prop.key}": prop
        for mapper in Base.registry.mappers
        for prop in mapper.relationships
    }
    unsafe = {
        name: prop.lazy for name, prop in relations.items() if prop.lazy not in ASYNC_SAFE_LAZY
    }
    if unsafe:
        fail(f"relationship 使用非异步安全 lazy 策略（应取 {sorted(ASYNC_SAFE_LAZY)}）: {unsafe}")
    else:
        ok(f"relationship 全部显式声明异步安全 lazy 策略（{len(relations)} 条）")

    # ---- 校验 13：契约文档 orm-mapping.md ↔ 实现同步 ----
    if not ORM_MAPPING_CONTRACT.is_file():
        fail("缺失契约: contracts/database/orm-mapping.md")
        return
    text = ORM_MAPPING_CONTRACT.read_text(encoding="utf-8")
    if not all(
        marker in text
        for marker in (
            RELATION_TABLE_START,
            RELATION_TABLE_END,
            REPOSITORY_TABLE_START,
            REPOSITORY_TABLE_END,
            BASE_METHODS_TABLE_START,
            BASE_METHODS_TABLE_END,
        )
    ):
        fail("orm-mapping.md 缺少关系表/Repository 表/通用方法表区块标记")
        return

    relation_block = text.split(RELATION_TABLE_START, 1)[1].split(RELATION_TABLE_END, 1)[0]
    declared_relations = {f"{cls}.{attr}" for cls, attr in RELATION_ROW_RE.findall(relation_block)}
    if declared_relations != set(relations):
        fail(
            "orm-mapping.md 关系表与实现不一致"
            f"（文档多 {sorted(declared_relations - set(relations))}，"
            f"实现多 {sorted(set(relations) - declared_relations)}）"
        )
    else:
        ok(f"orm-mapping.md 关系表与实现一致（{len(declared_relations)} 条 relationship）")

    repository_block = text.split(REPOSITORY_TABLE_START, 1)[1].split(REPOSITORY_TABLE_END, 1)[0]
    declared_repos = dict(REPOSITORY_ROW_RE.findall(repository_block))
    implemented = {
        repository.__name__: model.__name__ for model, repository in registry.items()
    }
    if declared_repos != implemented:
        fail(f"orm-mapping.md Repository 表与实现不一致：文档 {declared_repos} vs 实现 {implemented}")
    else:
        ok(f"orm-mapping.md Repository 表与实现一致（{len(declared_repos)} 个 Repository）")

    # ---- 校验 13b：Repository「专属方法」列 ↔ 实现双向一致 ----
    from inspect import iscoroutinefunction, isfunction

    method_rows = REPOSITORY_METHOD_ROW_RE.findall(repository_block)
    documented_by_model: dict[str, set[str]] = {}
    for _name, model_name, methods_cell in method_rows:
        tokens = {
            token
            for token in METHOD_TOKEN_RE.findall(methods_cell)
            if not token.startswith(INDEX_NAME_PREFIXES)
        }
        documented_by_model[model_name] = tokens

    if len(method_rows) != len(registry):
        fail(f"orm-mapping.md Repository 行数 {len(method_rows)} != 注册表 {len(registry)}")
    else:
        problems: list[str] = []
        for model, repository in registry.items():
            documented = documented_by_model.get(model.__name__)
            if documented is None:
                problems.append(f"{model.__name__} 未登记专属方法列")
                continue
            implemented_methods = {
                name
                for name, value in vars(repository).items()
                if not name.startswith("_") and (isfunction(value) or iscoroutinefunction(value))
            }
            if documented - implemented_methods:
                problems.append(
                    f"{repository.__name__} 契约声明但未实现 {sorted(documented - implemented_methods)}"
                )
            if implemented_methods - documented:
                problems.append(
                    f"{repository.__name__} 已实现但未登记契约 {sorted(implemented_methods - documented)}"
                )
        if problems:
            fail("Repository 专属方法 ↔ 契约不一致：" + "；".join(problems))
        else:
            ok(
                f"Repository 专属方法与契约双向一致（{len(method_rows)} 个 Repository / "
                f"{sum(len(v) for v in documented_by_model.values())} 个专属方法）"
            )


def load_yaml(path: Path) -> dict[str, Any]:
    """读取 YAML 契约文件。"""
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def marked_block(text: str, start: str, end: str) -> str | None:
    """截取 ``<!-- xxx:start -->`` 与 ``<!-- xxx:end -->`` 之间的区块（缺失返回 None）。"""
    if start not in text or end not in text:
        return None
    return text.split(start, 1)[1].split(end, 1)[0]


def parse_service_repository_allowlist() -> dict[str, set[str]]:
    """解析 orm-mapping.md 第 3.5 节的服务 → 共享 Repository 白名单。"""
    text = ORM_MAPPING_CONTRACT.read_text(encoding="utf-8")
    block = marked_block(text, SERVICE_REPOSITORY_TABLE_START, SERVICE_REPOSITORY_TABLE_END)
    if block is None:
        return {}
    allowlist: dict[str, set[str]] = {}
    for service, names in SERVICE_REPOSITORY_ROW_RE.findall(block):
        if service in {"服务", "service"}:
            continue
        allowlist[service] = set(REPOSITORY_CLASS_RE.findall(names))
    return allowlist


def collect_service_repository_usage() -> dict[str, set[str]]:
    """扫描各服务源码，收集从 ``hunter_common.database`` 导入的 Repository 类名。"""
    usage: dict[str, set[str]] = {}
    for service_dir in sorted(path for path in SERVICES_DIR.iterdir() if path.is_dir()):
        used: set[str] = set()
        for source_path in service_dir.rglob("*.py"):
            source = source_path.read_text(encoding="utf-8")
            for match in SHARED_REPOSITORY_IMPORT_RE.finditer(source):
                chunk = match.group(1)
                if chunk.strip().startswith("("):
                    end = source.find(")", match.end())
                    chunk = source[match.end() : end] if end != -1 else chunk
                used.update(REPOSITORY_CLASS_RE.findall(chunk))
        usage[service_dir.name] = used
    return usage


def check_service_repository_boundaries() -> None:
    """校验 14：服务 → 共享 Repository 白名单（防跨服务直查其他服务 schema）。"""
    allowlist = parse_service_repository_allowlist()
    if not allowlist:
        fail("orm-mapping.md 缺少「服务 → Repository 白名单」表（第 3.5 节区块标记缺失）")
        return

    problems: list[str] = []
    usage = collect_service_repository_usage()
    for service, used in sorted(usage.items()):
        allowed = allowlist.get(service)
        if allowed is None:
            problems.append(f"{service} 未登记白名单")
            continue
        unauthorized = used - allowed
        if unauthorized:
            problems.append(f"{service} 使用了未授权 Repository {sorted(unauthorized)}")

    if problems:
        fail("服务 → Repository 边界越界：" + "；".join(problems))
    else:
        ok(
            f"服务 → Repository 白名单一致（{len(usage)} 个服务，越界 0 处；"
            f"当前共享层实际被引用 {sum(len(v) for v in usage.values())} 处）"
        )


def check_write_path_and_window_contract() -> None:
    """校验 15：写路径纪律与序列读取窗口规则必须在契约中显式声明（防文档静默丢失约束）。"""
    text = ORM_MAPPING_CONTRACT.read_text(encoding="utf-8")
    problems: list[str] = []
    for name, start, end, anchors in (
        ("写路径纪律", WRITE_PATH_DISCIPLINE_START, WRITE_PATH_DISCIPLINE_END, WRITE_PATH_ANCHORS),
        ("序列读取窗口", SERIES_WINDOW_RULE_START, SERIES_WINDOW_RULE_END, SERIES_WINDOW_ANCHORS),
    ):
        block = marked_block(text, start, end)
        if block is None:
            problems.append(f"{name} 区块标记缺失")
            continue
        missing = [anchor for anchor in anchors if anchor not in block]
        if missing:
            problems.append(f"{name} 区块缺少关键锚点 {missing}")

    if problems:
        fail("契约声明不完整：" + "；".join(problems))
    else:
        ok("写路径纪律（SAVEPOINT 顺序 / 禁止 expunge）与序列读取窗口规则均已在契约显式声明")


def parse_create_topic_calls(text: str) -> dict[str, tuple[int, int]]:
    """解析 ``create_topic "<name>" <partitions> <retention_ms>`` 调用（docker 脚本与 K8s Job 同格式）。

    保留期允许写成 shell 变量（死信 Topic 统一用 "$DLQ_RETENTION_MS"）：先按同文件内的
    ``NAME=数字`` 赋值展开，再匹配 —— 否则变量形式的调用会被静默漏过，校验形同不存在。
    """
    assigns = dict(re.findall(r"^[ \t]*([A-Z][A-Z0-9_]*)=(\d+)\b", text, re.MULTILINE))

    def _expand(match: re.Match[str]) -> str:
        name = match.group(1) or match.group(2)
        return assigns.get(name, match.group(0))

    expanded = re.sub(r"\$\{([A-Z][A-Z0-9_]*)\}|\$([A-Z][A-Z0-9_]*)", _expand, text)
    pattern = re.compile(r'create_topic\s+"([\w.]+)"\s+(\d+)\s+"?(\d+)"?')
    return {
        name: (int(partitions), int(retention))
        for name, partitions, retention in pattern.findall(expanded)
    }


def parse_init_kafka_specs(text: str, dlq_pattern: str) -> dict[str, tuple[int, int]]:
    """解析 scripts/init-kafka.sh 的 Topic 集合：TOPIC_SPECS 字面项 + 循环派生的死信项。

    该脚本不逐条写死 `.dlq`，而是从 TOPIC_SPECS 派生（分区继承、保留取 DLQ_RETENTION_MS），
    因此校验必须重演同样的派生逻辑，否则无法发现“派生集与契约不一致”。
    """
    block = re.search(r"TOPIC_SPECS=\((.*?)\n\)", text, re.DOTALL)
    if block is None:
        fail("scripts/init-kafka.sh 未找到 TOPIC_SPECS 定义块")
        return {}
    specs: dict[str, tuple[int, int]] = {}
    for name, partitions, retention in re.findall(r'"([\w.]+):(\d+):(\d+)"', block.group(1)):
        specs[name] = (int(partitions), int(retention))
    dlq_retention = re.search(r"^DLQ_RETENTION_MS=(\d+)\b", text, re.MULTILINE)
    if dlq_retention is None:
        fail("scripts/init-kafka.sh 未定义 DLQ_RETENTION_MS（死信保留期不得靠默认值）")
        return specs
    if ".dlq:" not in text or "${DLQ_RETENTION_MS}" not in text:
        fail("scripts/init-kafka.sh 未见死信 Topic 派生逻辑（${spec%%:*}.dlq + ${DLQ_RETENTION_MS}）")
        return specs
    for name, (partitions, _retention) in list(specs.items()):
        specs[dlq_pattern.format(original_topic=name)] = (partitions, int(dlq_retention.group(1)))

    # ingest Topic：在平台 dlq 派生之后追加，避免被 blanket 派生 {topic}.dlq
    ingest_block = re.search(r"INGEST_TOPIC_SPECS=\((.*?)\n\)", text, re.DOTALL)
    if ingest_block is not None:
        for name, partitions, retention in re.findall(r'"([\w.]+):(\d+):(\d+)"', ingest_block.group(1)):
            specs[name] = (int(partitions), int(retention))
    # 仅对显式列出的订阅 Topic 派生 {topic}.dlq（分区继承源 Topic）
    consumed_block = re.search(r"INGEST_CONSUMED_TOPICS=\((.*?)\n\)", text, re.DOTALL)
    if consumed_block is not None:
        dlq_ms = int(dlq_retention.group(1))
        for name in re.findall(r'"([\w.]+)"', consumed_block.group(1)):
            base = specs.get(name)
            specs[dlq_pattern.format(original_topic=name)] = ((base[0] if base else 0), dlq_ms)
    return specs


def expected_dlq_set(
    naming: dict[str, Any], sources: dict[str, tuple[int, int]]
) -> dict[str, tuple[int, int]]:
    """按契约 naming 段从源 Topic 派生期望的死信集合（名称 / 分区继承 / 保留期）。"""
    pattern = str(naming.get("dlq_pattern") or "")
    retention = naming.get("dlq_retention_ms")
    if "{original_topic}" not in pattern:
        fail(f"DLQ 命名必须为 {{original_topic}}.dlq，当前={pattern!r}")
        return {}
    if not isinstance(retention, int) or retention <= 0:
        fail(f"naming.dlq_retention_ms 必须为正整数毫秒，当前={retention!r}")
        return {}
    if naming.get("dlq_partitions_inherit_source") is not True:
        fail("naming.dlq_partitions_inherit_source 必须为 true（分区继承源 Topic）")
    return {
        pattern.format(original_topic=name): (partitions, retention)
        for name, (partitions, _retention) in sources.items()
    }


def check_kafka_topics() -> dict[str, Any]:
    """校验 6：Kafka Topic 契约四方同步（契约 / docker 脚本 / K8s Job / init-kafka.sh）+ 死信 Topic 创建责任。"""
    topics = load_yaml(KAFKA_CONTRACT_DIR / "topics.yaml")
    before = len(failures)

    platform_topics = {entry["name"]: entry for entry in topics.get("platform_topics", [])}
    if set(platform_topics) != set(EXPECTED_PLATFORM_TOPICS):
        fail(
            f"平台内部 Topic 清单不一致: 契约={sorted(platform_topics)} "
            f"期望={sorted(EXPECTED_PLATFORM_TOPICS)}"
        )
    for name, (partitions, retention) in EXPECTED_PLATFORM_TOPICS.items():
        entry = platform_topics.get(name)
        if entry is None:
            continue
        if entry.get("partitions") != partitions:
            fail(f"Topic {name}: 分区数 {entry.get('partitions')} != {partitions}")
        if entry.get("retention_ms") != retention:
            fail(f"Topic {name}: 保留时间 {entry.get('retention_ms')} != {retention}")

    vehicle_topics = {entry["name"]: entry for entry in topics.get("vehicle_topics", [])}
    if set(vehicle_topics) != set(EXPECTED_VEHICLE_TOPICS):
        fail(
            f"车端 Topic 清单不一致: 契约={sorted(vehicle_topics)} "
            f"期望={sorted(EXPECTED_VEHICLE_TOPICS)}"
        )
    for name, (partitions, acks, frequency) in EXPECTED_VEHICLE_TOPICS.items():
        entry = vehicle_topics.get(name)
        if entry is None:
            continue
        if entry.get("partitions") != partitions:
            fail(f"Topic {name}: 分区数 {entry.get('partitions')} != {partitions}")
        if str(entry.get("acks")) != acks:
            fail(f"Topic {name}: acks={entry.get('acks')} != {acks}")
        if entry.get("frequency") != frequency:
            fail(f"Topic {name}: 频率 {entry.get('frequency')} != {frequency}")
        if name != "hunter.broadcast.command" and entry.get("key") != "vehicle_id":
            fail(f"Topic {name}: 消息 key 必须为 vehicle_id（保证单车辆有序）")

    # CARLA 动态 Topic（topics.yaml#carla_topics；不进入静态脚本四方同步）
    carla_topics = {entry["name"]: entry for entry in topics.get("carla_topics", [])}
    if set(carla_topics) != set(EXPECTED_CARLA_TOPICS):
        fail(
            f"CARLA Topic 清单不一致: 契约={sorted(carla_topics)} "
            f"期望={sorted(EXPECTED_CARLA_TOPICS)}"
        )
    for name, (partitions, retention) in EXPECTED_CARLA_TOPICS.items():
        entry = carla_topics.get(name)
        if entry is None:
            continue
        if entry.get("partitions") != partitions:
            fail(f"CARLA Topic {name}: 分区数 {entry.get('partitions')} != {partitions}")
        if entry.get("retention_ms") != retention:
            fail(f"CARLA Topic {name}: 保留时间 {entry.get('retention_ms')} != {retention}")
        if entry.get("key") != "sim_id":
            fail(f"CARLA Topic {name}: 消息 key 必须为 sim_id")
        if entry.get("dynamic") is not True:
            fail(f"CARLA Topic {name}: 必须标记 dynamic=true（禁止静态创建）")

    # 仿真端节点级回传 Topic（topics.yaml#simulation_node_topics；V1.24.2，不入静态脚本四方同步）
    sim_topics = {entry["name"]: entry for entry in topics.get("simulation_node_topics", [])}
    if set(sim_topics) != set(EXPECTED_SIMULATION_TOPICS):
        fail(
            f"仿真端节点级 Topic 清单不一致: 契约={sorted(sim_topics)} "
            f"期望={sorted(EXPECTED_SIMULATION_TOPICS)}"
        )
    for name, (partitions, retention) in EXPECTED_SIMULATION_TOPICS.items():
        entry = sim_topics.get(name)
        if entry is None:
            continue
        if entry.get("partitions") != partitions:
            fail(f"仿真端 Topic {name}: 分区数 {entry.get('partitions')} != {partitions}")
        if entry.get("retention_ms") != retention:
            fail(f"仿真端 Topic {name}: 保留时间 {entry.get('retention_ms')} != {retention}")
        if entry.get("key") != "sim_id":
            fail(f"仿真端 Topic {name}: 消息 key 必须为 sim_id")
        if entry.get("dynamic") is not True:
            fail(f"仿真端 Topic {name}: 必须标记 dynamic=true（由一键开通创建）")
        if entry.get("dlq") is not True:
            fail(f"仿真端 Topic {name}: 必须标记 dlq=true（provisioner 一并创建死信）")

    # ingest-platform Topic（topics.yaml#ingest_platform_topics ↔ EXPECTED_INGEST_TOPICS）
    ingest_topics = {entry["name"]: entry for entry in topics.get("ingest_platform_topics", [])}
    if set(ingest_topics) != set(EXPECTED_INGEST_TOPICS):
        fail(
            f"ingest Topic 清单不一致: 契约={sorted(ingest_topics)} "
            f"期望={sorted(EXPECTED_INGEST_TOPICS)}"
        )
    for name, (partitions, retention) in EXPECTED_INGEST_TOPICS.items():
        entry = ingest_topics.get(name)
        if entry is None:
            continue
        if entry.get("partitions") != partitions:
            fail(f"ingest Topic {name}: 分区数 {entry.get('partitions')} != {partitions}")
        if entry.get("retention_ms") != retention:
            fail(f"ingest Topic {name}: 保留时间 {entry.get('retention_ms')} != {retention}")
    # consumed 标记必须与 EXPECTED_INGEST_CONSUMED 一致（驱动 {topic}.dlq 派生）
    flagged_consumed = {n for n, e in ingest_topics.items() if e.get("consumed") is True}
    if flagged_consumed != set(EXPECTED_INGEST_CONSUMED):
        fail(
            f"ingest consumed 标记与死信派生集不一致: 契约={sorted(flagged_consumed)} "
            f"期望={sorted(EXPECTED_INGEST_CONSUMED)}"
        )

    naming = topics.get("naming", {})
    if naming.get("dlq_pattern") != "{original_topic}.dlq":
        fail(f"DLQ 命名必须为 {{original_topic}}.dlq，当前={naming.get('dlq_pattern')}")
    defaults = topics.get("defaults", {})
    if defaults.get("security_protocol") != "SASL_SSL":
        fail("车端 Topic 默认安全协议必须为 SASL_SSL")
    if defaults.get("sasl_mechanism") != "SCRAM-SHA-512":
        fail("Kafka SASL 机制必须为 SCRAM-SHA-512")
    producer_defaults = topics.get("producer_defaults", {})
    expected_producer = {"linger_ms": 5, "batch_size": 16384, "retries": 3}
    for key, value in expected_producer.items():
        if producer_defaults.get(key) != value:
            fail(f"生产者基准参数 {key}={producer_defaults.get(key)} != {value}")
    if topics.get("consumer_defaults", {}).get("enable_auto_commit") is not False:
        fail("消费者必须手动提交 offset（enable_auto_commit=false）")

    # Schema 引用：全部平台内部/车端 Topic 必须已定义 Schema（tbd 集合为空）
    # （analytics_result 见 scene-service 契约补全；sensor_file 由 data-collector 契约 5.5 节补全；
    #   alert_event 由 data-analytics 契约 6.2 节补全）
    tbd_allowed: set[str] = set()
    tbd_actual: set[str] = set()
    for group in ("vehicle_topics", "platform_topics", "carla_topics", "simulation_node_topics"):
        for entry in topics.get(group, []):
            ref = entry.get("schema")
            if ref is None:
                tbd_actual.add(entry["name"])
                continue
            if not (KAFKA_CONTRACT_DIR / str(ref)).is_file():
                fail(f"Topic {entry['name']} 引用的 Schema 不存在: {ref}")
    if tbd_actual != tbd_allowed:
        fail(f"Schema 待定 Topic 集合异常: {sorted(tbd_actual)}（期望 {sorted(tbd_allowed)}）")

    compose_calls = parse_create_topic_calls(COMPOSE_TOPICS_SCRIPT.read_text(encoding="utf-8"))

    k8s_script = ""
    for doc in yaml.safe_load_all(K8S_TOPICS_JOB.read_text(encoding="utf-8")):
        if doc and doc.get("kind") == "ConfigMap":
            k8s_script = (doc.get("data") or {}).get("create-topics.sh", "")
    k8s_calls = parse_create_topic_calls(k8s_script)

    # ---- 死信 Topic 创建责任（broker 不自动建 Topic：缺 .dlq 时非法消息被静默丢弃） ----
    expected_platform_dlq = expected_dlq_set(naming, EXPECTED_PLATFORM_TOPICS)
    # ingest：基础 13 + 仅被消费的 7 个派生 {topic}.dlq（分区继承源 Topic、保留取 naming.dlq_retention_ms）
    ingest_dlq_sources = {name: EXPECTED_INGEST_TOPICS[name] for name in EXPECTED_INGEST_CONSUMED}
    expected_ingest_dlq = expected_dlq_set(naming, ingest_dlq_sources)
    expected_all = {**EXPECTED_PLATFORM_TOPICS, **expected_platform_dlq,
                    **EXPECTED_INGEST_TOPICS, **expected_ingest_dlq}
    missing_dlq = sorted(set(expected_platform_dlq) - set(compose_calls))
    if missing_dlq:
        fail(f"create-topics.sh 未创建平台死信 Topic: {missing_dlq}")
    missing_ingest_dlq = sorted(set(expected_ingest_dlq) - set(compose_calls))
    if missing_ingest_dlq:
        fail(f"create-topics.sh 未创建 ingest 订阅死信 Topic: {missing_ingest_dlq}")
    if compose_calls != expected_all:
        fail(f"infra/docker/kafka/create-topics.sh 与契约不一致: {sorted(set(compose_calls) ^ set(expected_all))}")
    if k8s_calls != expected_all:
        fail(f"infra/k8s/jobs/kafka-init-job.yaml 与契约不一致: {sorted(set(k8s_calls) ^ set(expected_all))}")

    init_kafka_specs = parse_init_kafka_specs(
        INIT_KAFKA_SCRIPT.read_text(encoding="utf-8"), str(naming.get("dlq_pattern") or "")
    )
    if init_kafka_specs != expected_all:
        fail(f"scripts/init-kafka.sh 与契约不一致: {sorted(set(init_kafka_specs) ^ set(expected_all))}")

    # 车端死信 Topic 由 provisioning 派生：kafka_admin 必须读契约 naming 段（不得写死后缀/保留期）
    admin_src = VEHICLE_KAFKA_ADMIN.read_text(encoding="utf-8")
    for token in ("dlq_pattern", "dlq_retention_ms", "dlq_partitions_inherit_source"):
        if token not in admin_src:
            fail(f"vehicle-service kafka_admin 未按契约派生每车死信 Topic（未读取 naming.{token}）")

    if len(failures) == before:
        ok(
            f"Kafka Topic 契约一致（车端 {len(vehicle_topics)} + 平台 {len(platform_topics)} + ingest {len(EXPECTED_INGEST_TOPICS)}，"
            f"含死信 {len(expected_platform_dlq) + len(expected_ingest_dlq)} 项：topics.yaml ↔ create-topics.sh ↔ kafka-init Job "
            "↔ init-kafka.sh ↔ provisioning 派生）"
        )
    return topics


def has_enum(node: Any) -> bool:
    """递归判断 Schema 是否包含 enum 约束。"""
    if isinstance(node, dict):
        if "enum" in node:
            return True
        return any(has_enum(value) for value in node.values())
    if isinstance(node, list):
        return any(has_enum(item) for item in node)
    return False


def _enum_values(node: Any) -> list[str]:
    """取 schema 节点的 enum 值列表（非列表返回空）。"""
    if not isinstance(node, dict):
        return []
    enum = node.get("enum")
    return [str(value) for value in enum] if isinstance(enum, list) else []


def _check_carla_quality_contract(name: str, schema: dict[str, Any]) -> None:
    """V1.30.0：三份 CARLA Schema 的质量词表与三态字段一致性校验。"""
    expected = list(EXPECTED_QUALITY_FLAGS)
    defs = schema.get("definitions") if isinstance(schema.get("definitions"), dict) else {}
    props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
    if name == "carla_sensor_data.schema.json":
        reasons_node = (defs.get("invalidReasons") or {}).get("items")
        if _enum_values(reasons_node) != expected:
            fail(f"{name}: definitions.invalidReasons 词表与受控词表不一致")
        verdict_enum = _enum_values(defs.get("verdict"))
        if verdict_enum != ["PASSED", "FAILED", "INVALID"]:
            fail(f"{name}: definitions.verdict 取值域必须为 PASSED/FAILED/INVALID -> {verdict_enum}")
        flags_node = ((defs.get("qualitySummary") or {}).get("properties") or {}).get("quality_flags", {})
        if _enum_values((flags_node or {}).get("items")) != expected:
            fail(f"{name}: qualitySummary.quality_flags 词表与受控词表不一致")
        # M4：schema_version enum / 顶层 quality 引用 / qualitySummary 封闭对象 / edge_side（H2）
        version_enum = _enum_values(props.get("schema_version"))
        if set(version_enum) != {"1.1.0", "1.0.0"}:
            fail(f"{name}: schema_version enum 必须为 [\"1.1.0\", \"1.0.0\"] -> {version_enum}")
        quality_prop = props.get("quality")
        if (
            not isinstance(quality_prop, dict)
            or quality_prop.get("$ref") != "#/definitions/qualitySummary"
        ):
            fail(f"{name}: 顶层 quality 必须引用 #/definitions/qualitySummary")
        summary_def = defs.get("qualitySummary")
        if not isinstance(summary_def, dict):
            fail(f"{name}: 缺少 definitions.qualitySummary")
            summary_def = {}
        if summary_def.get("additionalProperties") is not False:
            fail(f"{name}: qualitySummary 必须 additionalProperties=false（M4）")
        summary_props = summary_def.get("properties") or {}
        stream_item = (summary_props.get("streams") or {}).get("additionalProperties")
        if not isinstance(stream_item, dict) or stream_item.get("additionalProperties") is not False:
            fail(f"{name}: qualitySummary.streams[*] 必须 additionalProperties=false（M4）")
        edge_side = summary_props.get("edge_side")
        if not isinstance(edge_side, dict):
            fail(f"{name}: qualitySummary 缺少 edge_side（H2 车端质量回传）")
        else:
            if edge_side.get("additionalProperties") is not False:
                fail(f"{name}: qualitySummary.edge_side 必须 additionalProperties=false")
            edge_props = edge_side.get("properties") or {}
            missing_edge = [
                key
                for key in ("recv", "last_sim_ts", "clock_stalled_ms", "quality_flags")
                if key not in edge_props
            ]
            if missing_edge:
                fail(f"{name}: qualitySummary.edge_side 缺少 {missing_edge}")
            if _enum_values((edge_props.get("quality_flags") or {}).get("items")) != expected:
                fail(f"{name}: qualitySummary.edge_side.quality_flags 词表与受控词表不一致")
            recv_item = (edge_props.get("recv") or {}).get("additionalProperties")
            if (
                not isinstance(recv_item, dict)
                or recv_item.get("additionalProperties") is not False
            ):
                fail(f"{name}: qualitySummary.edge_side.recv[*] 必须 additionalProperties=false")
            else:
                recv_props = recv_item.get("properties") or {}
                missing_recv = [
                    key for key in ("recv", "drop", "seq_gaps") if key not in recv_props
                ]
                if missing_recv:
                    fail(f"{name}: qualitySummary.edge_side.recv[*] 缺少 {missing_recv}")
        # H5：examples 中 verdict=INVALID 不得携带 grade（规范 §7.2：INVALID 时 grade=null）
        for index, example in enumerate(schema.get("examples") or []):
            if not isinstance(example, dict) or example.get("type") != "sim_metrics":
                continue
            payload = example.get("payload") if isinstance(example.get("payload"), dict) else {}
            if payload.get("verdict") == "INVALID" and payload.get("grade") is not None:
                fail(f"{name}: examples[{index}] verdict=INVALID 不得携带 grade（规范 §7.2）")
        for branch in schema.get("allOf", []):
            if not isinstance(branch, dict):
                continue
            cond = ((branch.get("if") or {}).get("properties") or {}).get("type", {}).get("const")
            payload_props = (
                ((branch.get("then") or {}).get("properties") or {})
                .get("payload", {})
                .get("properties", {})
            )
            if cond == "sim_status" and (
                "verdict" not in payload_props or "invalid_reasons" not in payload_props
            ):
                fail(f"{name}: sim_status payload 缺少 verdict/invalid_reasons")
            if cond == "sim_metrics":
                missing = [
                    key
                    for key in ("verdict", "invalid_reasons", "data_quality")
                    if key not in payload_props
                ]
                if missing:
                    fail(f"{name}: sim_metrics payload 缺少 {missing}")
        return
    flags = _enum_values((props.get("quality_flags") or {}).get("items"))
    if flags != expected:
        fail(f"{name}: quality_flags 词表与受控词表不一致")
    if name == "carla_edge_control.schema.json":
        quality = props.get("quality")
        if not isinstance(quality, dict):
            fail(f"{name}: 缺少 quality 对象（V1.30.0 车端链路质量快照）")
        else:
            if quality.get("additionalProperties") is not False:
                fail(f"{name}: quality 必须 additionalProperties=false（M4）")
            quality_props = quality.get("properties") or {}
            if not isinstance(quality_props.get("recv"), dict):
                fail(f"{name}: quality 缺少 recv 字段")
            missing_quality = [
                key for key in ("last_sim_ts", "clock_stalled_ms") if key not in quality_props
            ]
            if missing_quality:
                fail(f"{name}: quality 缺少 {missing_quality}")
            recv_item = (quality_props.get("recv") or {}).get("additionalProperties")
            if (
                not isinstance(recv_item, dict)
                or recv_item.get("additionalProperties") is not False
            ):
                fail(f"{name}: quality.recv[*] 必须 additionalProperties=false")
            elif [
                key
                for key in ("recv", "drop", "seq_gaps")
                if key not in (recv_item.get("properties") or {})
            ]:
                fail(f"{name}: quality.recv[*] 缺少 recv/drop/seq_gaps 字段")


def _literal_string_set(path: Path, name: str) -> set[str] | None:
    """解析 Python 模块顶层常量（set/frozenset/tuple/list 字面量）为字符串集合。"""
    import ast

    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return None
    for node in tree.body:
        value: ast.expr | None
        if isinstance(node, ast.AnnAssign):
            if not (isinstance(node.target, ast.Name) and node.target.id == name):
                continue
            value = node.value
        elif isinstance(node, ast.Assign):
            if not any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
                continue
            value = node.value
        else:
            continue
        if value is None:
            return None
        if (
            isinstance(value, ast.Call)
            and isinstance(value.func, ast.Name)
            and value.func.id in {"frozenset", "set", "tuple", "list"}
            and value.args
        ):
            value = value.args[0]
        try:
            literal = ast.literal_eval(value)
        except (ValueError, SyntaxError):
            return None
        if isinstance(literal, (set, frozenset, tuple, list)):
            return {str(item) for item in literal}
        return None
    return None


def check_quality_verdict_contracts() -> None:
    """校验 7b（V1.30.0 修订 M4）：三态 verdict / invalid_reasons 词表跨契约一致。

    锁定：`contracts/openapi/scene-engine.yaml` 的 SuiteRunItem.verdict /
    invalid_reasons / grade(nullable) ⇔ `EXPECTED_QUALITY_FLAGS`；
    data-analytics `simulation.py` 与 scene-service `suite_runner.py` 的
    INVALID_REASONS 词表与契约一致（防止静默漂移）。
    """
    expected = list(EXPECTED_QUALITY_FLAGS)
    before = len(failures)

    contract_path = SERVICE_CONTRACT_DIR / "scene-engine.yaml"
    try:
        contract = load_yaml(contract_path)
    except (OSError, ValueError) as exc:
        fail(f"scene-engine.yaml 读取失败 -> {exc}")
        contract = {}
    schemas = ((contract.get("components") or {}).get("schemas")) or {}
    item = schemas.get("SuiteRunItem")
    if not isinstance(item, dict):
        fail("scene-engine.yaml 缺少 components.schemas.SuiteRunItem")
    else:
        item_props = item.get("properties") or {}
        verdict = item_props.get("verdict")
        if not isinstance(verdict, dict):
            fail("scene-engine.yaml SuiteRunItem 缺少 verdict（M5）")
        else:
            if verdict.get("nullable") is not True:
                fail("scene-engine.yaml SuiteRunItem.verdict 必须 nullable=true（未产出 = null）")
            verdict_enum = _enum_values(verdict)
            if sorted(verdict_enum) != ["FAILED", "INVALID", "PASSED"]:
                fail(
                    "scene-engine.yaml SuiteRunItem.verdict 取值域必须为 PASSED/FAILED/INVALID"
                    f" -> {verdict_enum}"
                )
        reasons = item_props.get("invalid_reasons")
        if not isinstance(reasons, dict):
            fail("scene-engine.yaml SuiteRunItem 缺少 invalid_reasons（M5）")
        elif _enum_values(reasons.get("items") or {}) != expected:
            fail("scene-engine.yaml SuiteRunItem.invalid_reasons 词表与受控词表不一致")
        grade = item_props.get("grade")
        if not isinstance(grade, dict) or grade.get("nullable") is not True:
            fail("scene-engine.yaml SuiteRunItem.grade 必须 nullable=true（INVALID 时 null）")

    # 服务侧受控词表常量 ↔ 契约
    service_constants = (
        ("services/data-analytics/app/services/simulation.py", "VERDICTS"),
        (
            "services/data-analytics/app/services/simulation.py",
            "INVALID_REASONS",
        ),
        ("services/scene-service/app/services/suite_runner.py", "INVALID_REASONS"),
    )
    for rel_path, const_name in service_constants:
        path = ROOT / rel_path
        values = _literal_string_set(path, const_name)
        if values is None:
            fail(f"{rel_path}: 无法解析顶层常量 {const_name}")
            continue
        if const_name == "VERDICTS" and values != {"PASSED", "FAILED", "INVALID"}:
            fail(f"{rel_path}: VERDICTS 与三态取值域不一致 -> {sorted(values)}")
        if const_name == "INVALID_REASONS" and sorted(values) != sorted(expected):
            fail(
                f"{rel_path}: INVALID_REASONS 与受控词表不一致 "
                f"仅代码={sorted(values - set(expected))} 仅契约={sorted(set(expected) - values)}"
            )
    if len(failures) == before:
        ok(
            "三态/质量词表契约一致（scene-engine.yaml SuiteRunItem.verdict/invalid_reasons/grade ↔ "
            "EXPECTED_QUALITY_FLAGS ↔ data-analytics/scene-service 常量）"
        )


def check_json_schemas() -> None:
    """校验 7：JSON Schema（draft-07）合法、required/enum 齐备、examples 自校验通过。"""
    try:
        from jsonschema import Draft7Validator
        from jsonschema.exceptions import SchemaError
    except ImportError as exc:  # pragma: no cover - jsonschema 为 dev 依赖
        fail(f"jsonschema 未安装（dev 依赖），无法校验消息 Schema: {exc}")
        return

    #: 必须以枚举约束取值域的消息（受控词表）
    enum_required = {
        "event.schema.json",
        "ota_status.schema.json",
        "health.schema.json",
        "command.schema.json",
        "analytics_result.schema.json",
        "sensor_file.schema.json",
        "alert_event.schema.json",
        "algorithm_metrics.schema.json",
    }
    before = len(failures)
    for name in EXPECTED_SCHEMAS_FILES:
        path = SCHEMA_DIR / name
        try:
            schema = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            fail(f"{name}: 读取/解析失败 -> {exc}")
            continue
        if schema.get("$schema") != "http://json-schema.org/draft-07/schema#":
            fail(f"{name}: 必须声明 JSON Schema draft-07")
        try:
            Draft7Validator.check_schema(schema)
        except SchemaError as exc:
            fail(f"{name}: Schema 非法 -> {exc.message}")
            continue
        if not schema.get("required"):
            fail(f"{name}: 缺少顶层 required 字段声明")
        if name in enum_required and not has_enum(schema):
            fail(f"{name}: 缺少受控词表 enum 约束")
        if name in (
            "carla_edge_sensor.schema.json",
            "carla_edge_control.schema.json",
            "carla_sensor_data.schema.json",
        ):
            _check_carla_quality_contract(name, schema)
        examples = schema.get("examples") or []
        if not examples:
            fail(f"{name}: 缺少 examples（无法自校验）")
        validator = Draft7Validator(schema)
        for index, example in enumerate(examples):
            errors = sorted(validator.iter_errors(example), key=lambda error: list(error.path))
            if errors:
                fail(f"{name} examples[{index}] 校验失败 -> {errors[0].message}")
    if len(failures) == before:
        ok(
            f"消息 JSON Schema 全部合法（draft-07，{len(EXPECTED_SCHEMAS_FILES)} 个文件，"
            "examples 自校验通过）"
        )


def check_consumer_groups() -> None:
    """校验 8：消费者组契约（Topic 已登记、组 ID 唯一且合规、幂等键齐备）。"""
    groups = load_yaml(KAFKA_CONTRACT_DIR / "consumer-groups.yaml").get("groups", [])
    before = len(failures)

    known_topics = set(EXPECTED_PLATFORM_TOPICS) | set(EXPECTED_VEHICLE_TOPICS) | set(EXPECTED_INGEST_TOPICS)
    # 车端 Topic 支持 regex 订阅（新车动态接入无需改配置）：hunter.{vehicle_id}.telemetry → hunter.*.telemetry
    known_topics |= {name.replace("{vehicle_id}", "*") for name in EXPECTED_VEHICLE_TOPICS}
    # CARLA 动态 Topic：模板、具体实例与 regex 订阅写法均视为已登记
    known_topics |= set(EXPECTED_CARLA_TOPICS)
    known_topics |= {name.replace("{sim_id}", "*") for name in EXPECTED_CARLA_TOPICS}
    # 仿真端节点级回传（V1.24.2）：模板与 regex 订阅写法均视为已登记
    known_topics |= set(EXPECTED_SIMULATION_TOPICS)
    known_topics |= {name.replace("{node_id}", "*") for name in EXPECTED_SIMULATION_TOPICS}
    known_topics |= {f"{name}.dlq" for name in known_topics}
    known_topics |= {f"{name}.dlq" for name in EXPECTED_INGEST_CONSUMED}

    ids = [group.get("group_id") for group in groups]
    duplicates = sorted({gid for gid in ids if ids.count(gid) > 1})
    if duplicates:
        fail(f"消费者组 ID 重复: {duplicates}")

    for group in groups:
        gid = str(group.get("group_id"))
        if not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", gid) and not re.fullmatch(
            r"g\.ingest\.[a-z0-9]+(-[a-z0-9]+)*", gid
        ):
            fail(f"消费者组 ID 不符命名规范 <service>-<domain>[-<purpose>]（或 ingest 点分 g.ingest.<purpose>）: {gid}")
        if not group.get("service"):
            fail(f"{gid}: 缺少 service（归属服务）")
        subscribes = group.get("subscribes") or []
        if not subscribes:
            fail(f"{gid}: 缺少 subscribes")
        for topic in subscribes:
            if topic not in known_topics:
                fail(f"{gid}: 订阅了未登记 Topic {topic}（需先在 topics.yaml 登记）")
        if not group.get("idempotency_key"):
            fail(f"{gid}: 缺少幂等键说明（消费必须幂等）")

    if len(failures) == before:
        ok(f"消费者组契约合法（{len(groups)} 个组，订阅 Topic 均已登记、幂等键齐备）")


def normalize_redis_declarations(node: Any) -> tuple[list[dict[str, Any]], list[str]]:
    """归一化 ``x-hunter-service.redis_keys`` 声明（返回（字段可比对声明, 宽松字符串声明））。

    兼容两种既有形态（结构统一列为 redis-keys.yaml 待确认 #8）：
    1) 对象列表：``[{pattern, type, ttl_seconds, usage}, ...]``
    2) 只读映射：``{note: ..., read: ["vehicle:status:{vehicle_id}", ...]}``
    """
    if isinstance(node, list):
        return [item for item in node if isinstance(item, dict) and item.get("pattern")], []
    if isinstance(node, dict):
        entries: list[dict[str, Any]] = []
        loose: list[str] = []
        for section in ("read", "write"):
            for item in node.get(section) or []:
                if isinstance(item, str):
                    loose.append(item)
                elif isinstance(item, dict) and item.get("pattern"):
                    entries.append(item)
        return entries, loose
    return [], []


def check_redis_keys() -> None:
    """校验 9：Redis 键契约 ↔ 各服务 OpenAPI 声明（键模式 / 类型 / TTL / 读写方归属）。"""
    contract = load_yaml(REDIS_CONTRACT)
    before = len(failures)

    keys: dict[str, dict[str, Any]] = {
        str(entry.get("pattern")): entry for entry in contract.get("keys") or []
    }
    if set(keys) != set(EXPECTED_REDIS_KEYS):
        fail(
            f"Redis 键契约清单不一致: 契约={sorted(keys)} 期望={sorted(EXPECTED_REDIS_KEYS)}"
            "（新增/删除键模式必须先改系统约束第 8 条）"
        )
    for pattern, (expected_type, expected_ttl) in EXPECTED_REDIS_KEYS.items():
        entry = keys.get(pattern)
        if entry is None:
            continue
        if entry.get("type") != expected_type:
            fail(f"Redis 键 {pattern}: type={entry.get('type')} != {expected_type}")
        if entry.get("ttl_seconds") != expected_ttl:
            fail(f"Redis 键 {pattern}: ttl_seconds={entry.get('ttl_seconds')} != {expected_ttl}")
        if not str(entry.get("lifecycle") or "").strip():
            fail(f"Redis 键 {pattern}: 必须显式声明失效路径（lifecycle）")
        if expected_ttl is None:
            ops = " ".join(str(op) for op in entry.get("ops") or [])
            if not any(op in ops for op in ("DEL", "SREM", "ZREM", "HDEL")):
                fail(
                    f"Redis 键 {pattern}: 无 TTL 时必须声明主动清理（ops 需含 DEL / SREM / ZREM / HDEL）"
                )
        if not (entry.get("writers") and entry.get("readers")):
            fail(f"Redis 键 {pattern}: writers / readers 不能为空（键归属必须明确）")
        if not REDIS_KEY_NAMING_RE.match(pattern):
            fail(f"Redis 键命名不符 <domain>:<entity>[:<qualifier>] 规范（全小写冒号分隔）: {pattern}")
        owner = entry.get("owner_service")
        allowed = set(entry.get("writers") or []) | set(entry.get("readers") or [])
        if owner is not None and owner not in allowed:
            fail(f"Redis 键 {pattern}: owner_service={owner} 既非 writers 也非 readers")

    # 各服务契约声明 ↔ 本契约（cross_check.contracts 为声明文件清单的单一事实来源）
    declared_files = [
        str(rel) for rel in (contract.get("cross_check") or {}).get("contracts") or []
    ]
    for rel in declared_files:
        path = ROOT / rel
        if not path.is_file():
            fail(f"Redis 契约 cross_check 引用的契约文件不存在: {rel}")
            continue
        service = path.stem
        node = (load_yaml(path).get("x-hunter-service") or {}).get("redis_keys")
        entries, loose = normalize_redis_declarations(node)
        for pattern in loose + [str(entry.get("pattern")) for entry in entries]:
            target = keys.get(pattern)
            if target is None:
                fail(f"{service}: 声明了契约未登记的 Redis 键 {pattern}")
                continue
            allowed = set(target.get("writers") or []) | set(target.get("readers") or [])
            if service not in allowed:
                fail(f"{service}: 声明使用 {pattern} 但不在契约 writers ∪ readers 中")
        for entry in entries:
            target = keys.get(str(entry.get("pattern")))
            if target is None:
                continue
            if entry.get("type") is not None and entry.get("type") != target.get("type"):
                fail(
                    f"{service}: {entry['pattern']} 类型 {entry.get('type')} "
                    f"!= 契约 {target.get('type')}"
                )
            if "ttl_seconds" in entry and entry.get("ttl_seconds") != target.get("ttl_seconds"):
                fail(
                    f"{service}: {entry['pattern']} ttl_seconds={entry.get('ttl_seconds')} "
                    f"!= 契约 {target.get('ttl_seconds')}"
                )

    if len(failures) == before:
        ok(
            f"Redis 键契约一致（{len(keys)} 个受控键 ↔ {len(declared_files)} 份服务契约声明，"
            "键模式 / 类型 / TTL / 读写方全部匹配）"
        )


def expected_expiry_rules() -> dict[str, list[tuple[int, str | None]]]:
    """由契约基准值推导 MinIO 生命周期期望（bucket → [(过期天数, 选择器), ...]）。"""
    rules: dict[str, list[tuple[int, str | None]]] = {
        name: ([] if days is None else [(days, None)]) for name, days in EXPECTED_BUCKETS.items()
    }
    # hunter-rosbag 为 Tag 级规则（G-12：hunter-retention=event 无过期规则 → 永久）
    rules["hunter-rosbag"] = [
        (days, tag) for tag, days in EXPECTED_ROSBAG_TAG_DAYS.items() if days is not None
    ]
    return rules


def collect_presign_ttls(node: Any, in_presign: bool = False) -> list[int]:
    """递归收集契约中的预签名有效期声明（预签名上下文 + 键名含 expire 的整数值）。"""
    found: list[int] = []
    if isinstance(node, dict):
        for key, value in node.items():
            name = str(key).lower()
            context = in_presign or "presign" in name
            if isinstance(value, bool):
                continue
            if isinstance(value, int) and context and "expire" in name:
                found.append(value)
            elif isinstance(value, (dict, list)):
                found.extend(collect_presign_ttls(value, context))
    elif isinstance(node, list):
        for item in node:
            found.extend(collect_presign_ttls(item, in_presign))
    return found


def check_object_storage() -> None:
    """校验 10：对象存储契约 ↔ MinIO 初始化脚本 ↔ 各服务契约（Bucket/生命周期/预签名/SSE）。"""
    contract = load_yaml(OBJECT_STORAGE_CONTRACT)
    before = len(failures)

    buckets: dict[str, dict[str, Any]] = {
        str(entry.get("name")): entry for entry in contract.get("buckets") or []
    }
    if set(buckets) != set(EXPECTED_BUCKETS):
        fail(
            f"MinIO Bucket 契约清单不一致: 契约={sorted(buckets)} 期望={sorted(EXPECTED_BUCKETS)}"
            "（Bucket 名称不可更改，也不可新增）"
        )
    for name, expected_days in EXPECTED_BUCKETS.items():
        entry = buckets.get(name)
        if entry is None:
            continue
        lifecycle = entry.get("lifecycle") or {}
        mode = lifecycle.get("mode")
        if mode == "expire":
            if lifecycle.get("expire_days") != expected_days:
                fail(
                    f"Bucket {name}: expire_days={lifecycle.get('expire_days')} != {expected_days}"
                )
        elif mode == "permanent":
            if expected_days is not None or lifecycle.get("expire_days") is not None:
                fail(f"Bucket {name}: 永久保留但声明 expire_days={lifecycle.get('expire_days')}")
        elif mode == "mixed":
            rules = {
                str(rule.get("tags")): rule.get("expire_days")
                for rule in lifecycle.get("rules") or []
            }
            if rules != EXPECTED_ROSBAG_TAG_DAYS:
                fail(f"Bucket {name}: Tag 生命周期 {rules} != {EXPECTED_ROSBAG_TAG_DAYS}")
        else:
            fail(f"Bucket {name}: 非法生命周期 mode={mode}")
        if not (entry.get("writers") and entry.get("readers")):
            fail(f"Bucket {name}: writers / readers 不能为空")
        if entry.get("sse") != "sse-s3":
            fail(f"Bucket {name}: 必须启用 SSE-S3 服务端加密（数据安全约束）")

    presign = contract.get("presign_policy") or {}
    for field, expected in EXPECTED_PRESIGN_TTL.items():
        if presign.get(field) != expected:
            fail(f"预签名策略 {field}={presign.get(field)} != {expected}")
    if presign.get("range_download") is not True:
        fail("预签名策略必须支持 Range 分片下载（大文件断点续传）")
    if presign.get("url_logging") != "forbidden":
        fail("预签名 URL 禁止落日志（presign_policy.url_logging 必须为 forbidden）")

    # MinIO 初始化脚本（docker 与 K8s Job 两处必须与契约一致）
    expected_rules = expected_expiry_rules()
    for script in (MINIO_DOCKER_INIT, MINIO_K8S_INIT):
        rel = script.relative_to(ROOT).as_posix()
        if not script.is_file():
            fail(f"缺少 MinIO 初始化脚本: {rel}")
            continue
        text = script.read_text(encoding="utf-8")
        created = MINIO_CREATE_BUCKET_RE.findall(text)
        if set(created) != set(EXPECTED_BUCKETS) or len(created) != len(EXPECTED_BUCKETS):
            fail(
                f"{rel}: create_bucket 集合 {sorted(set(created))} != 契约 {sorted(EXPECTED_BUCKETS)}"
            )
        actual: dict[str, list[tuple[int, str | None]]] = {}
        for bucket, days, selector in MINIO_ADD_EXPIRY_RE.findall(text):
            actual.setdefault(bucket, []).append((int(days), selector or None))
        for bucket, rules in expected_rules.items():
            if sorted(actual.get(bucket, [])) != sorted(rules):
                fail(
                    f"{rel}: {bucket} 生命周期 {sorted(actual.get(bucket, []))} "
                    f"!= 契约 {sorted(rules)}"
                )
        for bucket in actual:
            if bucket not in EXPECTED_BUCKETS:
                fail(f"{rel}: 为未登记 Bucket {bucket} 配置了生命周期规则")

    k8s_text = MINIO_K8S_INIT.read_text(encoding="utf-8") if MINIO_K8S_INIT.is_file() else ""
    encrypted = set(MINIO_ENCRYPT_BUCKET_RE.findall(k8s_text))
    if encrypted != set(EXPECTED_BUCKETS):
        fail(f"minio-init-job.yaml: SSE-S3 未覆盖全部 Bucket: {sorted(encrypted)}")

    # 各服务契约声明 ↔ 本契约（cross_check.service_contracts 为声明文件清单）
    service_contracts = [
        str(rel) for rel in (contract.get("cross_check") or {}).get("service_contracts") or []
    ]
    for rel in service_contracts:
        path = ROOT / rel
        if not path.is_file():
            fail(f"对象存储契约 cross_check 引用的契约文件不存在: {rel}")
            continue
        service = path.stem
        doc = load_yaml(path)
        node = doc.get("x-hunter-service") or {}
        for bucket in node.get("minio_buckets") or []:
            entry = buckets.get(str(bucket))
            if entry is None:
                fail(f"{service}: 声明了契约未登记的 Bucket {bucket}（Bucket 名称不可更改）")
                continue
            allowed = set(entry.get("writers") or []) | set(entry.get("readers") or [])
            if service not in allowed:
                fail(f"{service}: 声明使用 {bucket} 但不在契约 writers ∪ readers 中")
        for bucket, text in (node.get("minio_bucket_lifecycle") or {}).items():
            if str(bucket) not in EXPECTED_BUCKETS:
                continue
            declared_days = [int(value) for value in re.findall(r"(\d+)\s*天", str(text))]
            expected_days = EXPECTED_BUCKETS[str(bucket)]
            if expected_days is None:
                if declared_days:
                    fail(f"{service}: {bucket} 声明 {declared_days} 天，与契约「永久保留」不一致")
            elif expected_days not in declared_days:
                fail(
                    f"{service}: {bucket} 生命周期未声明 {expected_days} 天"
                    f"（文本：{str(text)[:40]}...）"
                )
        # 预签名 TTL（契约 cross_check 第 3 条：上传 3600s / 下载 900s）
        raw_text = path.read_text(encoding="utf-8")
        ttls = set(collect_presign_ttls(doc)) | {
            int(value) for value in PRESIGN_CONFIG_TTL_RE.findall(raw_text)
        }
        required = EXPECTED_SERVICE_PRESIGN_TTL.get(service)
        if required is not None:
            missing = sorted(required - ttls)
            if missing:
                fail(f"{service}: 未声明预签名 TTL {missing}（契约：上传 3600s / 下载 900s）")
        unexpected = sorted(ttls - set(EXPECTED_PRESIGN_TTL.values()))
        if unexpected:
            fail(
                f"{service}: 预签名 TTL {unexpected} 不属于契约允许值 "
                f"{sorted(set(EXPECTED_PRESIGN_TTL.values()))}"
            )

    if len(failures) == before:
        ok(
            f"对象存储契约一致（{len(buckets)} 个 Bucket ↔ 2 份初始化脚本 ↔ "
            f"{len(service_contracts)} 份服务契约：生命周期 / 预签名 TTL / 读写方全部匹配）"
        )


def main() -> int:
    # Windows 控制台默认 GBK：显式以 UTF-8 输出，避免契约符号（↔ / ⚠）编码失败
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")

    print("HunterCore 数据层契约校验（L2）")
    print("=" * 78)
    check_contract_files()
    ddl, _orm = check_ddl_orm_parity()
    check_enum_contract(ddl)
    check_hypertable_contract()
    check_alembic_offline_sql()
    check_orm_repository_layer()
    check_service_repository_boundaries()
    check_write_path_and_window_contract()
    check_kafka_topics()
    check_json_schemas()
    check_quality_verdict_contracts()
    check_consumer_groups()
    check_redis_keys()
    check_object_storage()
    print("-" * 78)
    for line in checks:
        print(line)
    print("-" * 78)
    passed = len(checks) - len(failures)
    print(f"结果：通过 {passed} 项，失败 {len(failures)} 项")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
