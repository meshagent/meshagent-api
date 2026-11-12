"""Credentials for sending HTTP callbacks to a single room queue."""

from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator


def validate_queue_webhook_name(name: str) -> str:
    if (
        not name
        or name in (".", "..")
        or any(ord(char) < 32 or ord(char) == 127 for char in name)
    ):
        raise ValueError("Invalid webhook queue name")
    return name


def validate_queue_webhook_url(url: str) -> str:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or "?" in url
        or "#" in url
        or "\\" in url
        or any(ord(char) <= 32 or ord(char) == 127 for char in url)
    ):
        raise ValueError(
            "Queue webhook URL must be an absolute HTTPS URL without credentials, query or fragment"
        )
    _ = parsed.port  # Reject malformed and out-of-range ports.
    return url


class QueueWebhook(BaseModel):
    """A queue-send-only credential with the source token's optional expiry."""

    model_config = ConfigDict(extra="forbid")

    url: str
    token: str = Field(repr=False)
    expires_at: int | None = Field(default=None, strict=True, gt=0)

    _validate_url = field_validator("url")(validate_queue_webhook_url)

    @field_validator("token")
    @classmethod
    def validate_token(cls, token: str) -> str:
        if not token or any(ord(char) <= 32 or ord(char) >= 127 for char in token):
            raise ValueError("Invalid queue webhook credential")
        return token
