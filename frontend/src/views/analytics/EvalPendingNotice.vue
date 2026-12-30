<script setup lang="ts">
/**
 * 评估文档「待生成」空态（V1.30.8）
 *
 * 契约（data-analytics.yaml）：四个评估查询在 MinIO 评估文档尚未生成时返回
 * 503 + code=5001（message 形如「……文档尚未生成」）。这是离线作业尚未产出的
 * 正常降级态，不是页面故障：不弹红错提示、不渲染 0 / 「未通过」等假指标，
 * 改为就地展示说明与「重新查询」入口。
 */
withDefaults(
  defineProps<{
    /** 服务端原始 message（如「感知精度评估文档尚未生成」） */
    message: string
    /** 重新查询按钮加载态 */
    loading?: boolean
  }>(),
  { loading: false },
)

defineEmits<{ retry: [] }>()
</script>

<template>
  <el-alert class="pending" type="info" :closable="false" show-icon :title="message">
    <div class="pending__body">
      <span class="pending__desc">
        该文档由离线评估作业生成并写入 MinIO（hunter-reports/eval_documents/latest.json）。
        作业完成前本模块暂无指标可展示，不属于系统故障；稍后点击「重新查询」即可。
      </span>
      <el-button type="primary" link :loading="loading" @click="$emit('retry')">重新查询</el-button>
    </div>
  </el-alert>
</template>

<style scoped>
.pending {
  margin-bottom: 12px;
}

.pending__body {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.pending__desc {
  line-height: 1.6;
}
</style>
