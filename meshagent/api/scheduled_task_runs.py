"""Models for safely reporting failures from scheduled scripts."""

from pydantic import BaseModel, Field


class ScheduledScriptStackFrame(BaseModel):
    line: int
    column: int


class ScheduledScriptDiagnostic(BaseModel):
    kind: str = Field(max_length=128)
    stack: list[ScheduledScriptStackFrame] = Field(max_length=64)


class ScheduledScriptResult(BaseModel):
    error: str | None = Field(default=None, max_length=1024)
    error_code: str | None = Field(default=None, max_length=128)
    diagnostic: ScheduledScriptDiagnostic | None = None
