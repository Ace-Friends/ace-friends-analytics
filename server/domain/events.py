import re
from datetime import UTC, datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

SearchType = Literal["JUST_PLAY", "REAL_MEETING"]


class ProductEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Annotated[int, Field(strict=True, ge=1, le=1)]
    event_id: UUID
    event_name: Literal[
        "app_opened", "onboarding_started", "profile_completed", "registered_app_opened"
    ]
    actor_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")]
    channel: Literal["mini_app", "backend"]
    occurred_at: Annotated[
        AwareDatetime,
        Field(ge=datetime(1900, 1, 1, tzinfo=UTC), lt=datetime(2300, 1, 1, tzinfo=UTC)),
    ]

    profile_id: Annotated[int, Field(strict=True, gt=0, lt=2**63)] | None = None
    search_type: SearchType | None = None

    @model_validator(mode="after")
    def validate_event_identity(self) -> Self:
        registered_actor = re.fullmatch(r"user_[1-9][0-9]{0,18}", self.actor_id)
        if self.event_name == "registered_app_opened" and not registered_actor:
            raise ValueError("Registered opening requires an internal user actor")
        if self.channel == "backend":
            if self.event_name != "profile_completed" or not registered_actor:
                raise ValueError("Backend profile completion requires an internal user actor")
            if self.profile_id is None or self.search_type is None:
                raise ValueError("Backend profile completion requires profile_id and search_type")
        elif self.profile_id is not None or self.search_type is not None:
            raise ValueError("Only backend completions can contain profile fields")
        return self
