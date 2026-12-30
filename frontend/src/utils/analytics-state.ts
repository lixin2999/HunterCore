/**
 * 数据分析 / 看板的降级判别纯函数（V1.30.8）
 *
 * 契约口径：
 * - 评估查询（perception/control/coverage/corner-cases）文档未生成时返回 HTTP 503 + code=5001，
 *   message 带「文档尚未生成」；这不是请求失败，页面应展示待生成空态而不是红错 toast；
 * - 看板入库延迟 P95 为 null 时，后端会通过 `ingest_latency_reason` 说明「键不存在=作业未产出」
 *   或「键在但样本全丢弃」；趋势面板不得再把无样本误报成「采样累积中（需 ≥ 2 次轮询）」。
 */
import { HunterApiError } from '@/utils/error-code'

/** 是否属于「评估文档尚未生成」的正常降级态（503 + 5001 + 文档尚未生成） */
export function isEvalDocumentPendingError(error: unknown): error is HunterApiError {
  return (
    error instanceof HunterApiError &&
    error.code === 5001 &&
    error.httpStatus === 503 &&
    error.message.includes('文档尚未生成')
  )
}

/** 入库延迟趋势占位提示（无图可画时区分「仅 1 次采样」「管道降级」「作业未产出」） */
export interface IngestTrendPlaceholder {
  title: string
  detail: string
}

export function ingestTrendPlaceholder(input: {
  loaded: boolean
  loading: boolean
  sampleCount: number
  pipelineAvailable: boolean
  pipelineReason?: string | null
  latencyReason?: string | null
}): IngestTrendPlaceholder {
  if (!input.loaded) {
    return { title: input.loading ? '加载中…' : '暂无入库延迟数据', detail: '' }
  }
  if (!input.pipelineAvailable) {
    return {
      title: '管道数据降级，无法绘制入库延迟趋势',
      detail: `降级原因：${input.pipelineReason || '未知'}`,
    }
  }
  if (input.sampleCount === 1) {
    return {
      title: '已累计 1 次有效采样',
      detail: '趋势图需 ≥ 2 次轮询快照，下一次刷新后自动绘制',
    }
  }
  return {
    title: '入库延迟 P95 暂无有效样本',
    detail:
      input.latencyReason ||
      'analytics:ingest_latency 尚未产出（等待 Flink 作业写出指标或下一次轮询）',
  }
}
