"""测试集批量执行路由（V1.29.0，契约 scene-engine.yaml 五a）。

⚠ 注册顺序：本路由必须先于 ``engine.router`` 注册 —— ``/suites/runs/{run_id}``
否则会被 ``/suites/{suite_id}`` 抢先匹配（"runs" 当成 suite_id 解析 UUID 失败 422）。
与 engine.router 先于 scenes.router 同惯例（main.py 注释）。

RBAC：创建走 ``scene:execute``（与下发仿真同权），查询走 ``scene:read``。
"""
from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, Query, status
from hunter_common.database.repository import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE

from app.core.dependencies import (
    get_suite_runner_service,
    require_execute_permission,
    require_read_permission,
    trace_request_id,
)
from app.models.scene_engine import SuiteRun, SuiteRunItem
from app.routers.errors import COMMON_ERRORS
from app.schemas.engine import (
    SuiteRunData,
    SuiteRunDetailData,
    SuiteRunItemData,
    SuiteRunListData,
    SuiteRunListResponse,
    SuiteRunRequest,
    SuiteRunResponse,
)
from app.services.suite_runner import SuiteRunnerService

router = APIRouter(prefix="/api/v1/scene", tags=["scene-engine"])


def _enum_value(value: object) -> str:
    return str(getattr(value, "value", value))


def _run_data(row: SuiteRun) -> SuiteRunData:
    return SuiteRunData(
        run_id=row.run_id,
        suite_id=row.suite_id,
        name=row.name,
        status=_enum_value(row.status),
        mode=_enum_value(row.mode),
        total_items=int(row.total_items),
        completed_items=int(row.completed_items),
        failed_items=int(row.failed_items),
        config=dict(row.config or {}),
        error_message=row.error_message,
        created_by=str(row.created_by),
        create_time=row.create_time,
        update_time=row.update_time,
    )


def _item_data(row: SuiteRunItem) -> SuiteRunItemData:
    return SuiteRunItemData(
        run_id=row.run_id,
        item_id=str(row.item_id),
        case_key=str(row.case_key),
        ref_id=str(row.ref_id),
        item_type=_enum_value(row.item_type),
        map_id=str(row.map_id or ""),
        seed=int(row.seed),
        phase=_enum_value(row.phase),
        node_id=row.node_id,
        instance_id=row.instance_id,
        lease_deadline=row.lease_deadline,
        retry_count=int(row.retry_count),
        grade=row.grade,
        verdict=_enum_value(row.verdict) if row.verdict is not None else None,
        invalid_reasons=list(row.invalid_reasons or []),
        result=dict(row.result or {}),
        error_message=row.error_message,
        create_time=row.create_time,
        update_time=row.update_time,
    )


@router.post(
    "/suites/{suite_id}/runs",
    operation_id="createSuiteRun",
    response_model=SuiteRunResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="创建测试集批量执行（202 + run_id；按地图分组并发调度）",
    responses={**COMMON_ERRORS},
)
async def create_suite_run(
    suite_id: UUID,
    request: SuiteRunRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[SuiteRunnerService, Depends(get_suite_runner_service)],
    user_id: Annotated[str, Depends(require_execute_permission)],
) -> SuiteRunResponse:
    """快照条目创建 run；响应返回后由 BackgroundTasks 调度（轮询 GET 查进度）。"""
    run = await service.create_run(suite_id, request, user_id)
    background_tasks.add_task(service.execute_run, run.run_id)
    _run, items = await service.get_run(run.run_id)
    data = SuiteRunDetailData(**_run_data(run).model_dump(), items=[_item_data(i) for i in items])
    return SuiteRunResponse(data=data, request_id=trace_request_id())


@router.get(
    "/suites/{suite_id}/runs",
    operation_id="listSuiteRuns",
    response_model=SuiteRunListResponse,
    summary="测试集批量执行历史（新→旧）",
    responses={**COMMON_ERRORS},
)
async def list_suite_runs(
    suite_id: UUID,
    service: Annotated[SuiteRunnerService, Depends(get_suite_runner_service)],
    _user_id: Annotated[str, Depends(require_read_permission)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
) -> SuiteRunListResponse:
    rows, total = await service.list_runs(suite_id, page=page, page_size=page_size)
    data = SuiteRunListData(
        items=[_run_data(row) for row in rows], total=total, page=page, page_size=page_size
    )
    return SuiteRunListResponse(data=data, request_id=trace_request_id())


@router.get(
    "/suites/runs/{run_id}",
    operation_id="getSuiteRun",
    response_model=SuiteRunResponse,
    summary="批量执行详情（run 级状态机 + 逐用例明细 / 评估等级 / 回放包引用）",
    responses={**COMMON_ERRORS},
)
async def get_suite_run(
    run_id: UUID,
    service: Annotated[SuiteRunnerService, Depends(get_suite_runner_service)],
    _user_id: Annotated[str, Depends(require_read_permission)],
) -> SuiteRunResponse:
    run, items = await service.get_run(run_id)
    data = SuiteRunDetailData(**_run_data(run).model_dump(), items=[_item_data(i) for i in items])
    return SuiteRunResponse(data=data, request_id=trace_request_id())


__all__ = ["router"]