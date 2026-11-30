import logging
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


logger = logging.getLogger("agent")


class AuthenticatedIdentity(BaseModel):
    """Account established by a trusted server authenticator, never attributes."""

    model_config = ConfigDict(frozen=True, strict=True, extra="forbid")
    project_id: str = Field(min_length=1)
    subject_type: Literal["user", "service_account"]
    subject_id: str = Field(min_length=1)

    @field_validator("project_id", "subject_id")
    @classmethod
    def nonblank_identity(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("authenticated identity must not be blank")
        return value


class Participant:
    def __init__(
        self,
        *,
        id: str,
        attributes: dict,
        authenticated_identity: AuthenticatedIdentity | None = None,
        authenticated_room_name: str | None = None,
    ):
        self._id = id
        self._attributes = attributes.copy()
        self._authenticated_identity = authenticated_identity
        self._authenticated_room_name = authenticated_room_name

    @property
    def authenticated_identity(self) -> AuthenticatedIdentity | None:
        return self._authenticated_identity

    @property
    def authenticated_room_name(self) -> str | None:
        return self._authenticated_room_name

    @property
    def id(self):
        return self._id

    @property
    def attributes(self) -> dict:
        return self._attributes.copy()

    def get_attribute(self, name: str):
        return self._attributes.get(name, None)
