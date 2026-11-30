from __future__ import annotations

import base64
import binascii
from collections.abc import Sequence
from datetime import datetime
from email.errors import HeaderParseError
from email.headerregistry import Address
from typing import Literal, Self, TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

if TYPE_CHECKING:
    from meshagent.api.client import Meshagent

MAIL_SEND_MAX_BODY_BYTES = 16 * 1024 * 1024
MAIL_SEND_MAX_RENDERED_BYTES = 32 * 1024 * 1024
MAIL_SEND_MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024


def single_line(value: str) -> str:
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        raise ValueError("mail header values must fit on a single line")
    return value


class MailAddress(BaseModel):
    model_config = ConfigDict(extra="forbid")

    email: str = Field(min_length=3, max_length=320)
    name: str | None = Field(default=None, max_length=256)

    @field_validator("email")
    @classmethod
    def validate_email(cls, email: str) -> str:
        try:
            address = Address(addr_spec=single_line(email))
        except HeaderParseError as error:
            raise ValueError("invalid email address") from error
        if not address.username or not address.domain:
            raise ValueError("email must include a local part and domain")
        return address.addr_spec

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        return single_line(value) if value is not None else None


class MailPersonalization(BaseModel):
    model_config = ConfigDict(extra="forbid")

    to: list[MailAddress] = Field(min_length=1, max_length=100)
    cc: list[MailAddress] = Field(default_factory=list, max_length=100)
    bcc: list[MailAddress] = Field(default_factory=list, max_length=100)
    subject: str | None = Field(default=None, max_length=998)

    @field_validator("subject")
    @classmethod
    def validate_subject(cls, value: str | None) -> str | None:
        return single_line(value) if value is not None else None


class MailContent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["text/plain", "text/html"]
    value: str


class MailAttachment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    filename: str = Field(min_length=1, max_length=255)
    content: str
    type: str = Field(
        default="application/octet-stream",
        pattern=r"^[a-zA-Z0-9.+_-]+/[a-zA-Z0-9.+_-]+$",
    )
    disposition: Literal["attachment", "inline"] = "attachment"
    content_id: str | None = Field(default=None, max_length=255)

    @field_validator("filename", "content_id")
    @classmethod
    def validate_header_value(cls, value: str | None) -> str | None:
        return single_line(value) if value is not None else None

    def decoded_content(self) -> bytes:
        try:
            return base64.b64decode(self.content, validate=True)
        except (ValueError, binascii.Error) as error:
            raise ValueError("attachment content must be valid base64") from error


class MailSendRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    from_: MailAddress | None = Field(default=None, alias="from")
    personalizations: list[MailPersonalization] = Field(min_length=1, max_length=100)
    subject: str | None = Field(default=None, max_length=998)
    content: list[MailContent] = Field(min_length=1, max_length=2)
    reply_to: MailAddress | None = None
    attachments: list[MailAttachment] = Field(default_factory=list, max_length=25)
    headers: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_message(self) -> Self:
        if self.subject is not None:
            single_line(self.subject)
        if self.subject is None and any(
            entry.subject is None for entry in self.personalizations
        ):
            raise ValueError("each message needs a subject")
        if len({entry.type for entry in self.content}) != len(self.content):
            raise ValueError("each content type may occur once")
        if (
            sum(
                len(item.to) + len(item.cc) + len(item.bcc)
                for item in self.personalizations
            )
            > 100
        ):
            raise ValueError("a submission may have at most 100 recipients")
        seen = set()
        for name, value in self.headers.items():
            key = name.lower()
            if key not in {"in-reply-to", "references"} or key in seen:
                raise ValueError("only In-Reply-To and References headers are accepted")
            single_line(value)
            seen.add(key)
        if (
            sum(len(attachment.decoded_content()) for attachment in self.attachments)
            > MAIL_SEND_MAX_ATTACHMENT_BYTES
        ):
            raise ValueError("decoded attachments exceed the size limit")
        return self


class MailMessageSubmission(BaseModel):
    message_id: str
    accepted_recipients: int
    rejected_recipients: int = 0


class MailSubmission(BaseModel):
    submission_id: str
    messages: list[MailMessageSubmission]


MailboxDeliveryStatus = Literal["accepted", "deferred", "delivered", "failed"]


class MailboxDelivery(BaseModel):
    id: str
    submission_id: str
    recipient: str
    message_id: str
    status: MailboxDeliveryStatus
    submitted_at: datetime
    status_at: datetime
    attempt_count: int = 0
    smtp_code: int | None = None
    enhanced_smtp_code: str | None = None
    reason: str | None = None
    description: str | None = None
    mx_host: str | None = None
    tls: bool | None = None
    certificate_verified: bool | None = None


class MailboxDeliveryEvent(BaseModel):
    id: str
    delivery_id: str
    provider: str
    provider_event_id: str
    event_type: Literal["accepted", "temporary_failed", "delivered", "permanent_failed"]
    status: MailboxDeliveryStatus
    occurred_at: datetime
    received_at: datetime
    attempt_no: int | None = None
    smtp_code: int | None = None
    enhanced_smtp_code: str | None = None
    reason: str | None = None
    description: str | None = None
    mx_host: str | None = None
    tls: bool | None = None
    certificate_verified: bool | None = None


class MailboxDeliveriesPage(BaseModel):
    deliveries: list[MailboxDelivery]
    total: int = 0


class MailboxDeliveryEventsPage(BaseModel):
    events: list[MailboxDeliveryEvent]
    total: int = 0


class MailboxesClient:
    def __init__(self, api: Meshagent):
        self._api = api

    def for_project(self, *, project_id: str) -> ProjectMailboxesClient:
        return ProjectMailboxesClient(self._api, project_id=project_id)


class ProjectMailboxesClient:
    def __init__(self, api: Meshagent, *, project_id: str):
        self._api = api
        self._project_id = project_id

    def mailbox(self, address: str) -> MailboxClient:
        return self._api.mailbox(address, project_id=self._project_id)


class MailboxClient:
    def __init__(self, api: Meshagent, *, project_id: str, address: str):
        self._api = api
        self._project_id = project_id
        self._address = address

    async def send(
        self,
        request: MailSendRequest | dict | None = None,
        *,
        to: Sequence[str | MailAddress] | None = None,
        subject: str | None = None,
        text: str | None = None,
        html: str | None = None,
    ) -> MailSubmission:
        if request is None:
            if isinstance(to, str):
                raise ValueError("to must be a sequence of addresses")
            request = MailSendRequest(
                personalizations=[
                    MailPersonalization(
                        to=[
                            MailAddress(email=value)
                            if isinstance(value, str)
                            else value
                            for value in to or ()
                        ]
                    )
                ],
                subject=subject,
                content=[
                    *(
                        [MailContent(type="text/plain", value=text)]
                        if text is not None
                        else []
                    ),
                    *(
                        [MailContent(type="text/html", value=html)]
                        if html is not None
                        else []
                    ),
                ],
            )
        elif any(value is not None for value in (to, subject, text, html)):
            raise ValueError("pass a mail request or message fields")
        return await self._api.send_from_mailbox(
            project_id=self._project_id,
            address=self._address,
            request=MailSendRequest.model_validate(request),
        )

    async def list_deliveries(
        self,
        *,
        count: int = 100,
        offset: int = 0,
        status: MailboxDeliveryStatus | None = None,
        recipient: str | None = None,
        message_id: str | None = None,
    ) -> MailboxDeliveriesPage:
        return await self._api.list_mailbox_deliveries(
            project_id=self._project_id,
            address=self._address,
            count=count,
            offset=offset,
            status=status,
            recipient=recipient,
            message_id=message_id,
        )

    async def get_delivery(self, delivery_id: str) -> MailboxDelivery:
        return await self._api.get_mailbox_delivery(
            project_id=self._project_id, address=self._address, delivery_id=delivery_id
        )

    async def list_delivery_events(
        self, delivery_id: str, *, count: int = 100, offset: int = 0
    ) -> MailboxDeliveryEventsPage:
        return await self._api.list_mailbox_delivery_events(
            project_id=self._project_id,
            address=self._address,
            delivery_id=delivery_id,
            count=count,
            offset=offset,
        )
