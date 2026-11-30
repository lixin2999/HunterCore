"""api-gateway 服务配置（pydantic-settings，全部参数来自环境变量/.env）。

非敏感配置经 K8s ConfigMap 注入（infra/k8s/services/api-gateway.yaml），
敏感配置（jwt_secret_key 等，继承自 HunterBaseConfig）经 Secret 注入环境变量。
"""
from __future__ import annotations

from hunter_common.config import HunterBaseConfig


class Settings(HunterBaseConfig):
    """api-gateway 配置；阈值/URL 全部可经环境变量覆盖（禁止硬编码业务参数）。"""

    # 服务标识与默认端口（仍可被环境变量 SERVICE_NAME / API_PORT 覆盖）
    service_name: str = "api-gateway"
    api_port: int = 8080

    # ---------- 转发目标（契约 x-hunter-gateway-routes；strip_prefix=false） ----------
    # 环境变量形如 SCENE_SERVICE_URL；K8s 集群内建议配置为 Service DNS
    scene_service_url: str = "http://localhost:8081"
    data_collector_service_url: str = "http://localhost:8082"
    data_analytics_service_url: str = "http://localhost:8083"
    ota_service_url: str = "http://localhost:8084"
    remote_control_service_url: str = "http://localhost:8085"
    # vehicle-service 已交付（contracts/openapi/vehicle-service.yaml，端口 8086）
    vehicle_service_url: str = "http://localhost:8086"
    # ingest-platform 已交付（V1.20.4，统一前缀 /api/v1/ingest，端口 8089）
    ingest_platform_service_url: str = "http://localhost:8089"
    # user-service 归属待确认（契约 status=pending_confirmation，端口未登记）：
    # 未配置 URL 时对应前缀返回 503 + code=5001（服务不可用），禁止伪造转发
    user_service_url: str | None = None

    # 转发超时（轻量 API 面向 P95 ≤ 200ms；大文件上传等按需经环境变量调整上限）
    proxy_connect_timeout_seconds: float = 5.0
    proxy_timeout_seconds: float = 30.0
    proxy_max_connections: int = 100

    # 熔断默认策略（契约 circuit_breaker：连续 5 次失败或超时率 > 50% 熔断 30s；阈值待人工确认）
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_timeout_rate: float = 0.5
    circuit_breaker_open_seconds: float = 30.0

    # ---------- 附录 D 限流阈值（不可更改） ----------
    # 全局 10000 QPS 为集群级容量（由 Ingress/Nginx 入口承担；进程内不重复计数）
    rate_limit_global_qps: int = 10000
    rate_limit_per_user_qps: int = 100
    rate_limit_per_ip_qps: int = 200

    # 登录防护（设计文档 14.5 节：登录失败次数限制 + IP 锁定；阈值为实现默认，需人工确认）
    login_rate_limit_per_ip: int = 30      # 登录接口单 IP 每分钟上限
    login_max_failures: int = 5            # 失败锁定阈值（窗口内连续失败）
    login_lock_window_seconds: int = 900   # IP 锁定窗口（15 分钟）

    # JWT 签发方（设计文档 3.2.2 节：iss="hunter-platform"）
    jwt_issuer: str = "hunter-platform"
    password_bcrypt_rounds: int = 12       # bcrypt 轮次（user_svc.users.password_hash）
    # 反向代理后是否信任 X-Forwarded-For（K8s Ingress 覆盖该头时可开启；直连部署建议关闭防伪造）
    trust_forwarded_for: bool = True

    # ---------- 车端 REST mTLS 设备通道（契约 x-hunter-device-ingress；pending #6 决议） ----------
    # 重验证书链用的 CA Bundle 路径（与 Kafka 接入包同一 CA；单机挂载 /srv/device-ca/ca-cert.pem:ro）。
    # 未配置 → 设备通道整体禁用（fail-closed：带 X-Client-Cert 的设备路径请求直接 1001，仅控制台 JWT 路线可用）
    device_ca_certfile: str | None = None
    device_role: str = "device"            # 设备主体角色（后端仅上传端点认可，不入 data:read 白名单）

    # ---------- 服务令牌（契约 x-hunter-service-token；V1.23.6） ----------
    # 非交互组件（脚本/仿真等 bag 上传）使用独立 Bearer Token，会话键 session:service:{client_id}，
    # 与用户单会话 session:{user_id} 完全隔离：用户登录/刷新/登出不会使服务令牌失效
    service_token_ttl_seconds: int = 604800       # 默认 7 天（与 Refresh Token 同档）
    service_token_max_ttl_seconds: int = 31536000  # 签发请求 ttl_seconds 上限（1 年，供无人值守仿真节点）
    service_token_role: str = "data-uploader"     # 服务角色（仅上传端点认可，不入 data:read/data:execute 白名单）
    service_token_issue_roles: str = "admin"      # 允许签发/撤销服务令牌的控制台角色

    @property
    def service_token_issue_role_set(self) -> frozenset[str]:
        """允许签发/撤销服务令牌的角色集合（空集合时禁止一切签发）。"""
        return frozenset(
            role.strip() for role in self.service_token_issue_roles.split(",") if role.strip()
        )


settings = Settings()
