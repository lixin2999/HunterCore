-- =====================================================================
-- HunterCore 测试集批量执行账本（scene-service 服务私有 schema，V1.29.0；V1.30.0 增 verdict/invalid_reasons）
-- ---------------------------------------------------------------------
-- 设计来源：SIL/VIL 统一闭环改进方案（测试集回归吞吐与确定性）：
--   * POST /api/v1/scene/suites/{suite_id}/runs 创建批量执行：按 map_id 分组用例、
--     每用例 seed = hash(suite_id + case_key) 确定性派生、经 sim_nodes 注册表按
--     容量 + 地图亲和选点下发；busy 重排队（PREPARING + 指数退避）而非失败；
--   * 显式任务状态机（IDLE/PREPARING/RUNNING/PAUSED/DEGRADED/CLEANUP/ERROR/
--     COMPLETED/FAILED）+ 租约 deadline 超时强制回收 + 幂等清理；
--   * 逐用例结果引用仿真端 eval.json / 自包含回放包（result JSONB）。
--
-- 边界（契约 orm-mapping.md §3.5）：
--   * scene_engine 为 scene-service 服务私有 schema，ORM 模型归属服务侧
--     （services/scene-service/app/models/scene_engine.py），不入共享 hunter_common 元数据；
--   * 与 scenario_suites/suite_items 不做逻辑外键（同 07 惯例，避免跨表耦合）；
--   * DDL ↔ ORM 逐列/枚举取值由 services/scene-service/app/tests/test_scene_engine_ddl.py 钉住。
--
-- 枚举列约定：一律 TEXT + 命名 CHECK（禁止 PG 原生 CREATE TYPE ... AS ENUM）。
-- 幂等：全部 CREATE ... IF NOT EXISTS / CREATE OR REPLACE TRIGGER，可重复重放。
-- =====================================================================

-- ========== 1. 批量执行主表（run 级状态机） ==========
CREATE TABLE IF NOT EXISTS scene_engine.suite_runs (
    run_id          UUID        NOT NULL DEFAULT gen_random_uuid(),
    suite_id        UUID        NOT NULL,
    name            TEXT        NULL,
    status          TEXT        NOT NULL DEFAULT 'IDLE',
    mode            TEXT        NOT NULL DEFAULT 'sil',
    total_items     INTEGER     NOT NULL DEFAULT 0,
    completed_items INTEGER     NOT NULL DEFAULT 0,
    failed_items    INTEGER     NOT NULL DEFAULT 0,
    config          JSONB       NOT NULL DEFAULT '{}'::jsonb,  -- 配置快照：地图分组/并发度/选点策略/标定版本
    error_message   TEXT        NULL,
    created_by      TEXT        NOT NULL,
    create_time     TIMESTAMPTZ NOT NULL DEFAULT now(),
    update_time     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id),
    CONSTRAINT ck_suite_runs_status CHECK (
        status IN ('IDLE', 'PREPARING', 'RUNNING', 'PAUSED', 'DEGRADED',
                   'CLEANUP', 'ERROR', 'COMPLETED', 'FAILED')
    ),
    CONSTRAINT ck_suite_runs_mode CHECK (mode IN ('sil', 'vil')),
    CONSTRAINT ck_suite_runs_counters CHECK (
        total_items >= 0 AND completed_items >= 0 AND failed_items >= 0
        AND completed_items + failed_items <= total_items
    )
);

CREATE INDEX IF NOT EXISTS idx_suite_runs_suite
    ON scene_engine.suite_runs (suite_id, create_time DESC);
CREATE INDEX IF NOT EXISTS idx_suite_runs_status
    ON scene_engine.suite_runs (status, create_time DESC);

-- ========== 2. 逐用例执行明细（item 级状态机 + 确定性种子 + 租约） ==========
CREATE TABLE IF NOT EXISTS scene_engine.suite_run_items (
    run_id          UUID        NOT NULL,
    item_id         TEXT        NOT NULL,
    case_key        TEXT        NOT NULL,
    ref_id          TEXT        NOT NULL,
    item_type       TEXT        NOT NULL,
    map_id          TEXT        NOT NULL DEFAULT '',
    seed            BIGINT      NOT NULL,
    phase           TEXT        NOT NULL DEFAULT 'IDLE',
    node_id         TEXT        NULL,
    instance_id     TEXT        NULL,
    lease_deadline  TIMESTAMPTZ NULL,
    retry_count     INTEGER     NOT NULL DEFAULT 0,
    grade           TEXT        NULL,
    verdict         TEXT        NULL,   -- 三态判定（V1.30.0）：PASSED/FAILED/INVALID（NULL=未产出；INVALID 时 grade 恒为 NULL）
    invalid_reasons JSONB       NOT NULL DEFAULT '[]'::jsonb,  -- INVALID 原因（受控词表见接口规范 §7.1）
    result          JSONB       NOT NULL DEFAULT '{}'::jsonb,  -- eval 摘要 + 回放包/产物引用
    error_message   TEXT        NULL,
    create_time     TIMESTAMPTZ NOT NULL DEFAULT now(),
    update_time     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, item_id),
    CONSTRAINT ck_suite_run_items_phase CHECK (
        phase IN ('IDLE', 'PREPARING', 'RUNNING', 'PAUSED', 'DEGRADED',
                  'CLEANUP', 'ERROR', 'COMPLETED', 'FAILED')
    ),
    CONSTRAINT ck_suite_run_items_type CHECK (item_type IN ('test_case', 'concrete_scenario')),
    CONSTRAINT ck_suite_run_items_retry CHECK (retry_count >= 0 AND retry_count <= 10),
    CONSTRAINT ck_suite_run_items_grade CHECK (grade IS NULL OR grade IN ('S', 'A', 'B', 'C', 'D')),
    CONSTRAINT ck_suite_run_items_verdict CHECK (verdict IN ('PASSED', 'FAILED', 'INVALID'))
);

CREATE INDEX IF NOT EXISTS idx_suite_run_items_phase
    ON scene_engine.suite_run_items (run_id, phase);
CREATE INDEX IF NOT EXISTS idx_suite_run_items_node
    ON scene_engine.suite_run_items (node_id)
    WHERE node_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_suite_run_items_instance
    ON scene_engine.suite_run_items (instance_id)
    WHERE instance_id IS NOT NULL;

-- ========== 3. update_time 触发器（复用 00_schemas.sql 公共函数） ==========
CREATE OR REPLACE TRIGGER trg_suite_runs_update_time
    BEFORE UPDATE ON scene_engine.suite_runs
    FOR EACH ROW EXECUTE FUNCTION public.common_set_update_time();

CREATE OR REPLACE TRIGGER trg_suite_run_items_update_time
    BEFORE UPDATE ON scene_engine.suite_run_items
    FOR EACH ROW EXECUTE FUNCTION public.common_set_update_time();

-- ========== 4. V1.30.0 增列迁移（幂等，供既有 V1.29.0 库重放；新库经上方 CREATE TABLE 已含） ==========
--   * verdict：仿真端三态判定（PASSED/FAILED/INVALID，NULL=未产出）；
--   * invalid_reasons：INVALID 原因数组（受控词表，默认空数组）。
ALTER TABLE scene_engine.suite_run_items
    ADD COLUMN IF NOT EXISTS verdict         TEXT  NULL,
    ADD COLUMN IF NOT EXISTS invalid_reasons JSONB NOT NULL DEFAULT '[]'::jsonb;

-- PG 无 ADD CONSTRAINT IF NOT EXISTS：用 DO 块按 pg_constraint 幂等补约束
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'ck_suite_run_items_verdict'
          AND conrelid = 'scene_engine.suite_run_items'::regclass
    ) THEN
        ALTER TABLE scene_engine.suite_run_items
            ADD CONSTRAINT ck_suite_run_items_verdict
            CHECK (verdict IN ('PASSED', 'FAILED', 'INVALID'));
    END IF;
END $$;