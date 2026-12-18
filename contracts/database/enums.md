# contracts/database/enums.md — 受控词表（不可新增/更改）

以下词表为全系统受控枚举，必须与 `common/python/hunter_common/database/enums.py` 的 `StrEnum` 成员
逐字一致（单元测试 `test_database_models.py::test_enum_contract_matches_orm` 强制校验）。
业务代码禁止硬编码字符串字面量，必须引用枚举成员。

## 1. 车辆状态 `VehicleStatus`（vehicles.status / Redis vehicle:status:{vehicle_id}）

| 值 | 含义 | ORM 成员 |
|----|------|---------|
| `offline` | 离线 | `VehicleStatus.OFFLINE` |
| `online_idle` | 在线空闲 | `VehicleStatus.ONLINE_IDLE` |
| `auto_driving` | 自动驾驶中 | `VehicleStatus.AUTO_DRIVING` |
| `remote_controlled` | 远程操控中 | `VehicleStatus.REMOTE_CONTROLLED` |
| `upgrading` | OTA 升级中 | `VehicleStatus.UPGRADING` |
| `charging` | 充电中 | `VehicleStatus.CHARGING` |
| `fault` | 故障 | `VehicleStatus.FAULT` |
| `emergency` | 紧急状态 | `VehicleStatus.EMERGENCY` |

## 2. 事件等级 `EventLevel`（events.event_level）

| 值 | 含义 | ORM 成员 |
|----|------|---------|
| `info` | 提示 | `EventLevel.INFO` |
| `warning` | 告警 | `EventLevel.WARNING` |
| `critical` | 严重 | `EventLevel.CRITICAL` |

## 3. 事件类型 `EventType`（events.event_type，19 种；触发阈值不可更改）

| 值 | 等级 | 触发条件（设计文档） |
|----|------|---------------------|
| `harsh_acceleration` | warning | 加速度 a > 3 m/s² |
| `harsh_braking` | warning | 减速度 > 3 m/s² |
| `harsh_turning` | warning | 横摆角速度 > 0.8 rad/s |
| `over_speed` | critical | 超速 > 10% |
| `collision_pre_warning` | warning | TTC < 3.0 s（G-22② 新增：低一级的碰撞预警） |
| `collision_warning` | critical | TTC < 1.5 s |
| `manual_takeover` | info | 人工接管 |
| `emergency_stop` | critical | 紧急停车 |
| `battery_low` | warning | SOC < 20% |
| `battery_critical` | critical | SOC < 10% |
| `communication_loss` | critical | 遥测中断 > 10 s |
| `sensor_fault` | critical | 传感器故障 |
| `perception_fault` | critical | 感知模块故障 |
| `planning_fault` | critical | 规划模块故障 |
| `control_fault` | critical | 控制模块故障 |
| `ota_start` | info | OTA 升级开始 |
| `ota_success` | info | OTA 升级成功 |
| `ota_failed` | critical | OTA 升级失败 |
| `ota_rollback` | warning | OTA 回滚 |

> 等级映射由 `EventLevelForType`（`enums.py`）提供，落库前校验事件类型与等级组合；
> 表中等级为契约值，任何代码放宽阈值或改等级视为契约违规。
>
> G-22② 决策：`collision_pre_warning`（warning，TTC<3.0s）与 `collision_warning`（critical，TTC<1.5s）
> 分级，消解设计文档 6.2.3 节 3.0s 预警与旧受控词表的等级冲突（见 data-analytics 契约 pending #3 结案）。

## 4. OTA 状态机 `OtaStatus` / `OtaPhase`（ota_records.status / ota_records.phase / Kafka ota_status）

流转（不可更改）：`IDLE → PENDING → DOWNLOAD → INSTALL → TEST → SUCCESS`；
`TEST` 自检失败 → `ROLLBACK` → `ROLLED_BACK`（或 `FAILED`）。

| 值 | 含义 | 是否终态 |
|----|------|---------|
| `IDLE` | 空闲（无进行中任务） | 否 |
| `PENDING` | 待执行（门禁校验中） | 否 |
| `DOWNLOAD` | 下载升级包 | 否 |
| `INSTALL` | 写入非活动分区 | 否 |
| `TEST` | 自检（新分区启动验证） | 否 |
| `SUCCESS` | 升级成功 | 是 |
| `ROLLBACK` | 回滚中（A/B 分区切回） | 否 |
| `ROLLED_BACK` | 已回滚 | 是 |
| `FAILED` | 升级失败 | 是 |

车端升级状态（OtaStatus）之外，版本仓库另有独立状态机 `OtaVersionStatus`（ota_versions.status，
G-18 决策②定稿，设计文档 §7.2.2 审核流）：

流转（不可更改）：`draft → testing → reviewing → published → deprecated / disabled`；
`reviewing` 审核驳回回退 `draft`；发布（publish）前置状态仅 `reviewing`。

| 值 | 含义 | 是否终态 |
|----|------|---------|
| `draft` | 草稿（已创建待直传升级包） | 否 |
| `testing` | 测试中（包已直传，待提交审核） | 否 |
| `reviewing` | 审核中（待发布批准/驳回） | 否 |
| `published` | 已发布（可被升级任务引用） | 否 |
| `deprecated` | 已废弃（历史可查，不可再下发） | 是 |
| `disabled` | 已停用（紧急止血，不可再下发） | 是 |

## 5. 算法模块 `MetricModule`（algorithm_metrics.module）

| 值 | ORM 成员 |
|----|---------|
| `perception` | `MetricModule.PERCEPTION` |
| `planning` | `MetricModule.PLANNING` |
| `control` | `MetricModule.CONTROL` |

## 6. 场景状态 `SceneStatus`（scenes.status）

| 值 | 含义 | 可编辑 | ORM 成员 |
|----|------|--------|---------|
| `draft` | 草稿 | 是 | `SceneStatus.DRAFT` |
| `published` | 已发布 | 否 | `SceneStatus.PUBLISHED` |
| `archived` | 已归档 | 否 | `SceneStatus.ARCHIVED` |

## 7. OTA 任务状态 `OtaTaskStatus`（ota_tasks.status，⚠ 取值域需与设计文档核对）

| 值 | 含义 |
|----|------|
| `created` | 已创建（待提交审批） |
| `pending_approval` | 待审批 |
| `running` | 执行中（灰度批次推进） |
| `paused` | 已暂停（批次成功率 < 95% 或人工暂停） |
| `succeeded` | 全部批次成功 |
| `failed` | 失败 |
| `canceled` | 已取消 |

## 8. 用户状态 / 角色状态（user_svc）

| 表 | 字段 | 取值 |
|----|------|------|
| `users` | `status` | `enabled` / `disabled` / `locked`（⚠ 需核对） |
| `roles` | `status` | `enabled` / `disabled` |
| `permissions` | `resource` | `scene` / `data` / `analytics` / `ota` / `remote` / `vehicle` / `user`（与网关路由表资源域一致） |
| `permissions` | `action` | `create` / `read` / `update` / `delete` / `execute` |

## 9. 场景类型 `scenes.scene_type`（受控字典词表，非定长枚举）

`scenes.scene_type` 为 TEXT、**无 DB CHECK 约束**：取值域由应用层**可扩展受控字典**把关，
单一事实来源为 [`contracts/scene-taxonomy.yaml`](../scene-taxonomy.yaml)（48 个叶子类型，对齐
GB/T 47025—2026 覆盖面；六大分类 basic / interactive / environment / corner_case / custom / real_vehicle 不变）。

- **无需 DDL / 迁移**：新增类型仅需编辑 `scene-taxonomy.yaml`，无需改本表结构或后端逻辑即可入库。
- **入库校验**：`scene-service`（`hunter_common.scene_taxonomy`）在 create/update 时按字典校验
  `scene_type` / `behavior_type` / `action_type` / `trigger.condition_type` 与受控枚举参数值，越界拦截；
  **存量数据读取不受影响**（校验仅在写入时触发，故新字典必须是现有值的超集）。
- 运行时由环境变量 `SCENE_TAXONOMY_FILE` 或镜像内置 / bind-mount 的 `contracts/` 提供字典文件。

## 10. 尚未定稿的取值域（⚠ 需设计文档核对，禁止前端/后端硬编码分支）

| 字段 | 现状 | 待确认 |
|------|------|--------|
| `ota_versions.release_type` | TEXT，无 CHECK | 发布类型枚举值 |
| `ota_versions.status` | 已定稿（G-18②）：CHECK 六值 draft/testing/reviewing/published/deprecated/disabled，见 §4 | — |
| `data_collector.vehicle_telemetry.control_mode` | TEXT（遥测示例值 `CAN`） | 完整取值域 |
| `data_collector.vehicle_telemetry.vehicle_state` | TEXT（遥测示例值 `NORMAL`，与车辆 8 态状态定义不同域） | 完整取值域 |

## 11. 场景引擎词表 `scene_engine`（V1.23.0，服务私有 schema）

单一事实来源：`contracts/database/ddl/07_scene_engine.sql` 的 CHECK 约束，与
`services/scene-service/app/models/scene_engine.py` 的 `StrEnum` **逐字一致**（禁用 PG 原生枚举，一律 TEXT + CHECK）。

| 枚举 | 取值 | 所在列 |
|------|------|--------|
| `LogicalScenarioStatus` | `draft` / `validating` / `pending_review` / `published` / `quarantined` / `deprecated` / `archived` / `rejected` | `logical_scenarios.status` |
| `ConcreteScenarioStatus` | `generated` / `validated` / `published` / `quarantined` / `archived` | `concrete_scenarios.status` |
| `RarityZone` | `Z1` / `Z2` / `Z3` / `Z4`（马氏距离 d_M² ~ χ²ₙ 分位，Z1 常见 → Z4 极稀有） | `concrete_scenarios.rarity_zone` |
| `CriticalityLevel` | `C0` / `C1` / `C2` / `C3`（CI = a_req / a_max） | `concrete_scenarios.criticality_level` |
| `RiskLevel` | `L1` / `L2` / `L3` / `L4`（稀有度 × 临界度 双轴矩阵） | `concrete_scenarios.risk_level` |
| `Avoidability` | `avoidable` / `marginal` / `unavoidable` / `trivial_safe`（标注而非剔除） | `concrete_scenarios.avoidability` |
| `GenerationStrategy` | `coverage_driven` / `distribution` / `replay_mutation` / `search_based` / `ai_generated` | `generation_tasks.strategy` |
| `GenerationProfile` | `regression`（70:25:5:0）/ `robustness`（40:40:20:0）/ `exploration`（10:30:50:10） | `generation_tasks.profile` |
| `GenerationTaskStatus` | `pending` / `running` / `succeeded` / `failed` / `canceled` | `generation_tasks.status` |
| `TestCaseStatus` | `draft` / `published` / `deprecated` / `archived` | `test_cases.status` |
| `SuiteStatus` | `draft` / `locked` / `archived` | `scenario_suites.status` |
| `SuiteItemType` | `test_case` / `concrete_scenario` | `suite_items.item_type` |

> 同表内引用约束：`scenario_suites.status=locked` 时 `lock_hash` / `locked_at` / `locked_by` 必须非空；
> `suite_items.ref_id` 为多态引用（用例 `case_key` 或具体场景 UUID），无物理外键，由服务层校验。

## 12. 测试集批量执行词表 `scene_engine`（V1.29.0，服务私有 schema）

单一事实来源：`contracts/database/ddl/09_suite_runs.sql` 的 CHECK 约束，与
`services/scene-service/app/models/scene_engine.py` 的 `StrEnum` **逐字一致**（TEXT + CHECK）。

| 枚举 | 取值 | 所在列 |
|------|------|--------|
| `SuiteRunPhase` | `IDLE` / `PREPARING` / `RUNNING` / `PAUSED` / `DEGRADED` / `CLEANUP` / `ERROR` / `COMPLETED` / `FAILED` | `suite_runs.status` / `suite_run_items.phase` |
| `SuiteRunMode` | `sil` / `vil` | `suite_runs.mode` |
| `SuiteRunVerdict` | `PASSED` / `FAILED` / `INVALID`（V1.30.0 增列，NULL = 未产出） | `suite_run_items.verdict` |

> 状态机语义（替代粗粒度 is busy 阻塞）：`IDLE → PREPARING`（选点/排队，busy 指数退避重排队）
> `→ RUNNING`（租约心跳续租）`→ COMPLETED/FAILED`；`PAUSED/DEGRADED` 为运行中降级态；
> 租约 deadline 超时或失败/超时收尾走 `CLEANUP`（幂等清理）；不可恢复错误走 `ERROR`。
> `suite_run_items.seed` = hash(suite_id + case_key) 确定性派生（同用例同种子，可复现）；
> `grade` 取值 `S/A/B/C/D`（与仿真端评估等级一致，NULL = 未产出）；
> V1.30.0 起 `verdict=INVALID` 时 `grade` 强制为 NULL（INVALID 不入等级/通过率统计，规范 §7.2）。
> `suite_run_items.invalid_reasons`（`JSONB NOT NULL DEFAULT '[]'`，V1.30.0 增列）取值复用
> 仿真链路质量受控词表 `EXPECTED_QUALITY_FLAGS`（§7.1 九词，与 `scripts/verify_data_layer.py` 一致）。

