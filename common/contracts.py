"""Суммы передаются целым числом копеек."""

from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import Header
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

UserId = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_.-]{1,64}$")]
User = Annotated[UserId, Header(alias="X-User-Id", examples=["student1"])]
Key = Annotated[str | None, Header(alias="Idempotency-Key", pattern=r"^[!-~]{1,100}$")]
Amount = Annotated[int, Field(strict=True, gt=0, le=10**12, description="Сумма в копейках", examples=[35000])]
Reason = Literal["NO_ACCOUNT", "INSUFFICIENT_FUNDS"]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Credit(Contract):
    amount: Amount


class NewOrder(Credit):
    description: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=250)] = (
        Field(examples=["Свитшот ВШЭ"])
    )


class Order(NewOrder):
    id: UUID
    user_id: UserId
    status: Literal["NEW", "FINISHED", "CANCELLED"]
    reason: Reason | None
    created_at: str


class Account(Contract):
    user_id: UserId
    balance: int = Field(description="Остаток в копейках")


class Charge(Contract):
    event_id: UUID
    order_id: UUID
    user_id: UserId
    amount: Amount

    def result(self, reason: Reason | None):
        return PaymentResult(**self.model_dump(exclude={"event_id"}), event_id=uuid4(), reason=reason)


class PaymentResult(Charge):
    # Отсутствие причины означает успешное списание.
    reason: Reason | None
