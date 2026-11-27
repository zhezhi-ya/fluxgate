"""模型计费单价异步数据仓储（对应 DEV_SPEC 第 6.3、6.6.1、7.1 章）。"""

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.ext.asyncio import AsyncSession

from fluxgate.storage.mysql.models import ModelPricing, utcnow
from fluxgate.storage.mysql.repositories.base import BaseRepository


class PricingRepository(BaseRepository[ModelPricing]):
    """封装 ``model_pricings`` 表的 MySQL ``INSERT ... ON DUPLICATE KEY UPDATE`` 与查询。"""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, ModelPricing)

    async def get_by_model_name(self, model_name: str) -> ModelPricing | None:
        """按模型名查询计费单价配置。"""
        stmt = select(ModelPricing).where(ModelPricing.model_name == model_name)
        return await self.session.scalar(stmt)

    async def upsert(
        self,
        *,
        model_name: str,
        input_micros_per_1m: int,
        output_micros_per_1m: int,
        default_max_tokens: int,
    ) -> ModelPricing:
        """使用 MySQL ``INSERT ... ON DUPLICATE KEY UPDATE`` 幂等创建或更新模型单价。"""
        now = utcnow()
        insert_stmt = mysql_insert(ModelPricing).values(
            model_name=model_name,
            input_micros_per_1m=input_micros_per_1m,
            output_micros_per_1m=output_micros_per_1m,
            default_max_tokens=default_max_tokens,
            created_at=now,
            updated_at=now,
        )
        upsert_stmt = insert_stmt.on_duplicate_key_update(
            input_micros_per_1m=insert_stmt.inserted.input_micros_per_1m,
            output_micros_per_1m=insert_stmt.inserted.output_micros_per_1m,
            default_max_tokens=insert_stmt.inserted.default_max_tokens,
            updated_at=now,
        )
        await self.session.execute(upsert_stmt)

        select_stmt = (
            select(ModelPricing)
            .where(ModelPricing.model_name == model_name)
            .execution_options(populate_existing=True)
        )
        pricing = await self.session.scalar(select_stmt)
        assert pricing is not None
        return pricing


__all__ = ["PricingRepository"]
