<script setup lang="ts">
/**
 * 数据分析（data-analytics 模块）
 *
 * 契约（data-analytics.yaml）：
 * - GET /api/v1/analytics/dashboard（看板见 DashboardView）
 * - GET /api/v1/analytics/perception/eval
 * - GET /api/v1/analytics/control/eval
 * - GET /api/v1/analytics/scene/coverage
 * - GET /api/v1/analytics/corner-cases
 * - GET /api/v1/analytics/reports、POST /api/v1/analytics/reports/generate
 * 说明（V1.30.8 勘误）：评估响应**不带** available/reason 字段（仅 dashboard 分块有）；
 * 离线评估文档尚未生成时服务端返回 503 + code=5001「……文档尚未生成」，各面板按降级空态
 * 就地提示（不弹红错 toast、不渲染假指标）。五个页签均 lazy：只挂载当前激活页签，避免
 * 打开页面即并发触发全部评估请求。
 */
import { ref } from 'vue'

import ControlPanel from './ControlPanel.vue'
import CornerCasePanel from './CornerCasePanel.vue'
import CoveragePanel from './CoveragePanel.vue'
import PerceptionPanel from './PerceptionPanel.vue'
import ReportPanel from './ReportPanel.vue'

const activeTab = ref<'perception' | 'control' | 'coverage' | 'corner-case' | 'report'>('perception')
</script>

<template>
  <el-tabs v-model="activeTab" type="border-card" class="analytics">
    <el-tab-pane label="感知评估" name="perception" lazy>
      <PerceptionPanel />
    </el-tab-pane>
    <el-tab-pane label="控制评估" name="control" lazy>
      <ControlPanel />
    </el-tab-pane>
    <el-tab-pane label="场景覆盖率" name="coverage" lazy>
      <CoveragePanel />
    </el-tab-pane>
    <el-tab-pane label="Corner Case 挖掘" name="corner-case" lazy>
      <CornerCasePanel />
    </el-tab-pane>
    <el-tab-pane label="分析报告" name="report" lazy>
      <ReportPanel />
    </el-tab-pane>
  </el-tabs>
</template>

<style scoped>
.analytics {
  background: #fff;
}
</style>
