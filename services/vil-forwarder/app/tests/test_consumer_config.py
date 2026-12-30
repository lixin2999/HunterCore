"""vil-forwarder 配置回归：consumer.py 读取的消费参数必须在 Settings 上有定义。

现场实录（V1.30.8 部署重建镜像后暴露）：``AttributeError: 'Settings' object has no
attribute 'consumer_batch_size'`` 使 ConsumerSupervisor 每 30s 重试一次、VIL 数据面
（telemetry_clean → carla.{sim_id}.vil_state）不工作，而 /healthz 仍返回 200
（健康探针不覆盖消费者）。
"""
from __future__ import annotations

from typing import Any

from app import consumer as consumer_module
from app.config import Settings


def test_consumer_wires_batch_size_and_poll_timeout_from_settings(monkeypatch: Any) -> None:
    captured: dict[str, Any] = {}

    class FakeConsumerManager:
        def __init__(self, settings: Settings, **kwargs: Any) -> None:
            captured["settings"] = settings
            captured.update(kwargs)

        async def run(self, _handler: Any) -> None:  # pragma: no cover - 仅验证构造期
            return None

        def stop(self) -> None:  # pragma: no cover
            return None

    monkeypatch.setattr(consumer_module, "KafkaConsumerManager", FakeConsumerManager)
    settings = Settings(environment="test")
    consumer_module.VilForwarderConsumer(settings, forwarder=object())

    assert captured["settings"] is settings
    assert captured["batch_size"] == settings.consumer_batch_size == 100
    assert captured["poll_timeout"] == settings.consumer_poll_timeout_seconds == 1.0
    assert captured["auto_offset_reset"] == "latest"
