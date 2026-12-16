"""测试集批量执行账本仓储（V1.29.0，对应 09_suite_runs.sql）。

- 会话边界与 ``app/repositories/engine.py`` 一致（``session()`` 退出即提交）；
- run + items 单事务创建（快照语义：创建后条目冻结，不受 suite 后续编辑影响）；
- item 更新按 (run_id, item_id) 定位；run 计数器由服务层按 item 终态重算后写回；
- 测试替身（``app/tests/fakes_engine.py``）实现同名异步方法。
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID

from hunter_common.database import DatabaseSessionManager
from sqlalchemy import func, select

from app.models.scene_engine import SuiteRun, SuiteRunItem


class SuiteRunRepository:
    """suite_runs / suite_run_items 读写。"""

    def __init__(self, db: DatabaseSessionManager) -> None:
        self._db = db

    async def create_with_items(
        self, run_values: dict[str, Any], items: Sequence[dict[str, Any]]
    ) -> SuiteRun:
        """单事务创建 run + 逐用例明细（item 初始 phase=IDLE）。"""
        run = SuiteRun(**run_values)
        async with self._db.session() as session:
            session.add(run)
            await session.flush()
            for item in items:
                session.add(SuiteRunItem(run_id=run.run_id, **item))
            await session.flush()
            await session.refresh(run)
        return run

    async def get(self, run_id: UUID) -> SuiteRun | None:
        async with self._db.session() as session:
            return (
                await session.execute(select(SuiteRun).where(SuiteRun.run_id == run_id))
            ).scalars().first()

    async def list_page(
        self, suite_id: UUID, *, page: int, page_size: int
    ) -> tuple[list[SuiteRun], int]:
        async with self._db.session() as session:
            total = (
                await session.execute(
                    select(func.count())
                    .select_from(SuiteRun)
                    .where(SuiteRun.suite_id == suite_id)
                )
            ).scalar_one()
            rows = (
                await session.execute(
                    select(SuiteRun)
                    .where(SuiteRun.suite_id == suite_id)
                    .order_by(SuiteRun.create_time.desc(), SuiteRun.run_id)
                    .offset((page - 1) * page_size)
                    .limit(page_size)
                )
            ).scalars().all()
        return list(rows), int(total)

    async def list_items(self, run_id: UUID) -> list[SuiteRunItem]:
        async with self._db.session() as session:
            return list(
                (
                    await session.execute(
                        select(SuiteRunItem)
                        .where(SuiteRunItem.run_id == run_id)
                        .order_by(SuiteRunItem.item_id)
                    )
                ).scalars().all()
            )

    async def update_run(self, run_id: UUID, **values: Any) -> SuiteRun | None:
        async with self._db.session() as session:
            row = (
                await session.execute(select(SuiteRun).where(SuiteRun.run_id == run_id))
            ).scalars().first()
            if row is None:
                return None
            for key, value in values.items():
                setattr(row, key, value)
            await session.flush()
            await session.refresh(row)
        return row

    async def update_item(self, run_id: UUID, item_id: str, **values: Any) -> SuiteRunItem | None:
        async with self._db.session() as session:
            row = (
                await session.execute(
                    select(SuiteRunItem).where(
                        SuiteRunItem.run_id == run_id, SuiteRunItem.item_id == item_id
                    )
                )
            ).scalars().first()
            if row is None:
                return None
            for key, value in values.items():
                setattr(row, key, value)
            await session.flush()
            await session.refresh(row)
        return row

    async def list_active_runs(self) -> list[SuiteRun]:
        """非终态 run（启动对账用：服务重启后调度协程已丢失，统一置 ERROR）。"""
        async with self._db.session() as session:
            return list(
                (
                    await session.execute(
                        select(SuiteRun).where(
                            SuiteRun.status.not_in(("COMPLETED", "FAILED", "ERROR"))
                        )
                    )
                ).scalars().all()
            )


__all__ = ["SuiteRunRepository"]