"""认证鉴权与依赖注入（FastAPI ``Depends``）。

身份来源：api-gateway 转发头 ``X-User-Id`` / ``X-Roles``（契约 securitySchemes.bearerAuth：
网关注入，服务侧据此执行 RBAC）。直连流量缺失头 → 401 + code=1001（禁止放行）。
授权动作：scene:read（列表/详情/模板/导出）、scene:create|update|delete（创建/更新/删除/复制）、
scene:execute（发布/下发 Carla 仿真）；角色不足 → 403 + code=1002。
业务服务经 ``app.state`` 装配（lifespan），测试可整体替换为替身。
"""
from __future__ import annotations

from typing import Annotated
from uuid import uuid4

from fastapi import Depends, Header, Request
from hunter_common.exceptions import AuthenticationError, PermissionDeniedError
from hunter_common.internal_auth import verify_identity_headers
from hunter_common.logging import get_trace_id

from app.config import settings
from app.services.engine import SceneEngineService
from app.services.export import SceneExportService
from app.services.scenes import SceneService
from app.services.sim_nodes import SimNodeService
from app.services.simulation import SceneSimulationService
from app.services.suite_runner import SuiteRunnerService
from app.services.templates import SceneTemplateService


def _require_forwarded_auth(
    request: Request,
    x_user_id: Annotated[
        str | None, Header(alias="X-User-Id", description="网关注入的已认证用户 ID（JWT sub）")
    ] = None,
    x_roles: Annotated[
        str | None, Header(alias="X-Roles", description="网关注入的角色列表（逗号分隔）")
    ] = None,
) -> tuple[str, frozenset[str]]:
    """校验网关转发认证头（缺失 → 1001，而非 FastAPI 层 422）。"""
    if not x_user_id or not x_roles:
        raise AuthenticationError(message="未认证：缺少网关注入的 X-User-Id / X-Roles 请求头")
    # G-02：配置 GATEWAY_HMAC_SECRET 后验身份头签名（防集群内伪造）；未配置（dev/test）跳过保持兼容
    if settings.gateway_hmac_secret and not verify_identity_headers(
        settings.gateway_hmac_secret,
        request.headers,
        max_age_seconds=settings.gateway_identity_max_age_s,
    ):
        raise AuthenticationError(message="未认证：身份头签名缺失或无效（X-Internal-MAC 校验失败）")
    roles = frozenset(role.strip() for role in x_roles.split(",") if role.strip())
    return x_user_id, roles


def require_read_principals(
    principals: Annotated[tuple[str, frozenset[str]], Depends(_require_forwarded_auth)],
) -> tuple[str, frozenset[str]]:
    """scene:read 授权（返回 (user_id, roles)，列表接口需 roles 做数据权限判定）。"""
    user_id, roles = principals
    if not roles & settings.scene_read_role_set:
        raise PermissionDeniedError(
            message=f"无权限：scene:read 需要角色 {sorted(settings.scene_read_role_set)}"
        )
    return user_id, roles


def require_read_permission(
    principals: Annotated[tuple[str, frozenset[str]], Depends(require_read_principals)],
) -> str:
    """scene:read 授权（仅需用户 ID 的端点使用）。"""
    return principals[0]


def require_write_permission(
    principals: Annotated[tuple[str, frozenset[str]], Depends(_require_forwarded_auth)],
) -> str:
    """scene:create|update|delete 授权（创建/更新/删除/复制）。"""
    user_id, roles = principals
    if not roles & settings.scene_write_role_set:
        raise PermissionDeniedError(
            message=f"无权限：scene:create|update|delete 需要角色 {sorted(settings.scene_write_role_set)}"
        )
    return user_id


def require_execute_permission(
    principals: Annotated[tuple[str, frozenset[str]], Depends(_require_forwarded_auth)],
) -> str:
    """scene:execute 授权（发布/下发 Carla 仿真）。"""
    user_id, roles = principals
    if not roles & settings.scene_execute_role_set:
        raise PermissionDeniedError(
            message=f"无权限：scene:execute 需要角色 {sorted(settings.scene_execute_role_set)}"
        )
    return user_id


def require_review_permission(
    principals: Annotated[tuple[str, frozenset[str]], Depends(_require_forwarded_auth)],
) -> str:
    """评审授权（设计 §9.2：发布逻辑场景 / 锁定基线需 reviewer|admin）。

    与 ``scene:execute`` 分离：能生成场景不等于能发布/锁基线，避免写入未经评审的快照。
    """
    user_id, roles = principals
    if not roles & settings.scene_review_role_set:
        raise PermissionDeniedError(
            message=f"无权限：发布/基线锁定需要角色 {sorted(settings.scene_review_role_set)}"
        )
    return user_id


def require_node_permission(
    principals: Annotated[tuple[str, frozenset[str]], Depends(_require_forwarded_auth)],
) -> str:
    """仿真节点控制面授权（注册/心跳，V1.24.0）。

    与 ``scene:*`` 分开：节点是**机器身份**（服务令牌 ``service:{client_id}``，默认角色
    ``data-uploader``），不应为了注册节点而拿到场景库的写权限。返回的调用方身份同时
    作为节点 ``owner`` 的首次绑定值（owner 不一致的后续写调用 → 1002，在服务层判定）。
    """
    user_id, roles = principals
    if not roles & settings.sim_node_role_set:
        raise PermissionDeniedError(
            message=f"无权限：仿真节点控制面需要角色 {sorted(settings.sim_node_role_set)}"
        )
    return user_id


def trace_request_id() -> str:
    """响应体 request_id（复用链路 trace_id，兜底 UUID4）。"""
    return get_trace_id() or str(uuid4())


# ---------- 业务服务（lifespan 装配于 app.state，测试可替换） ----------

def get_scene_service(request: Request) -> SceneService:
    """场景库服务。"""
    return request.app.state.scene_service  # type: ignore[no-any-return]


def get_template_service(request: Request) -> SceneTemplateService:
    """场景模板服务。"""
    return request.app.state.template_service  # type: ignore[no-any-return]


def get_export_service(request: Request) -> SceneExportService:
    """场景导出服务。"""
    return request.app.state.export_service  # type: ignore[no-any-return]


def get_simulation_service(request: Request) -> SceneSimulationService:
    """场景下发服务。"""
    return request.app.state.simulation_service  # type: ignore[no-any-return]


def get_engine_service(request: Request) -> SceneEngineService:
    """场景引擎服务（逻辑/具体场景、生成任务、用例、测试集、覆盖）。"""
    return request.app.state.engine_service  # type: ignore[no-any-return]


def get_sim_node_service(request: Request) -> SimNodeService:
    """仿真节点控制面服务（V1.24.0：两种模式下都可用于运维查清单）。"""
    return request.app.state.sim_node_service  # type: ignore[no-any-return]


def get_suite_runner_service(request: Request) -> SuiteRunnerService:
    """测试集批量执行服务（V1.29.0：suite runs 并发调度 + 租约回收）。"""
    return request.app.state.suite_runner_service  # type: ignore[no-any-return]


__all__ = [
    "get_engine_service",
    "get_export_service",
    "get_scene_service",
    "get_sim_node_service",
    "get_simulation_service",
    "get_suite_runner_service",
    "get_template_service",
    "require_execute_permission",
    "require_node_permission",
    "require_read_permission",
    "require_read_principals",
    "require_review_permission",
    "require_write_permission",
    "trace_request_id",
]