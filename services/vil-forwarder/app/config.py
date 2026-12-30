"""vil-forwarder 配置（VIL 数据面：telemetry_clean → carla.{sim_id}.vil_state）。"""
from __future__ import annotations

from hunter_common.config import HunterBaseConfig


class Settings(HunterBaseConfig):
    """VIL 转发器配置（服务私有项，基类通用项见 hunter_common.config）。"""

    service_name: str = "vil-forwarder"
    api_port: int = 8090

    # 消费组/订阅/生产声明与 contracts/kafka/consumer-groups.yaml 一一对应
    kafka_consumer_group: str = "vil-forwarder"
    kafka_subscribe_topic: str = "telemetry_clean"
    kafka_produce_topics: str = "carla.{sim_id}.vil_state"

    # 新消费组无历史位点时从最新开始：VIL 只关心当前实车状态，回放历史遥测会
    # 把过期位姿推进 CARLA（设计文档 7.2：auto.offset.reset=latest）。
    vil_auto_offset_reset: str = "latest"

    # 10Hz 目标频率（契约 topics.yaml#carla_topics.vil_state.frequency；会话可覆盖）
    vil_forward_target_hz: int = 10
    # 源时间戳迟到上限（设计 7.2.2：超过 500ms 丢弃，CARLA 侧进入暂停/外推）
    vil_max_source_lag_ms: int = 500
    # 本地车辆状态表上限（空闲 TTL + 最大条数，防止长期运行内存泄漏）
    vil_max_tracked_vehicles: int = 10000
    vil_state_idle_ttl_seconds: int = 300
    # Redis 会话本地缓存 TTL（避免每条遥测都打 Redis；会话变更最多延迟该时长）
    vil_session_cache_ttl_ms: int = 1000
    # 消费开关（排障可关闭，不影响 API 健康探针）
    vil_consumer_enabled: bool = True
    # 消费批大小与拉取超时（与 data-collector / data-analytics / ingest-platform 同名同义；
    # consumer.py 构造 KafkaConsumerManager 时读取。缺这两个字段会让消费者在构造期抛
    # AttributeError 并陷入 30s 退避重启环——API /healthz 仍 200，但 VIL 数据面不工作）
    consumer_batch_size: int = 100
    consumer_poll_timeout_seconds: float = 1.0

    # VIL 是低时延旁路：允许 latest-wins 丢帧，禁止本地磁盘缓冲（避免只读根文件系统写入失败，
    # 也避免把过期位姿在链路恢复后重放过期状态）。显式覆盖共享库的生产默认值。
    kafka_local_buffer_enabled: bool = False


settings = Settings()
