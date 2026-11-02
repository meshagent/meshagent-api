"""Batch regex search with Python semantics and a killable execution deadline."""

import asyncio
from collections.abc import Iterable
import json
from pathlib import Path
import re
import subprocess
import sys

from ._regex_worker import (
    MAX_INPUT_BYTES,
    MAX_ITEMS,
    MAX_PATTERN_BYTES,
    WORKER_ARGUMENT,
)

_TIMEOUT_SECONDS = 2.0


class RegexLimitError(ValueError):
    """The search exceeded its input or execution budget."""


def _request(pattern: str, texts: Iterable[str], flags: int) -> bytes:
    if (
        len(pattern) > MAX_PATTERN_BYTES
        or len(pattern.encode("utf-8", errors="surrogatepass")) > MAX_PATTERN_BYTES
    ):
        raise RegexLimitError("regular expression pattern exceeds 4096 bytes")
    batch: list[str] = []
    remaining = MAX_INPUT_BYTES
    for text in texts:
        if len(batch) >= MAX_ITEMS or len(text) > remaining:
            raise RegexLimitError("regular expression input limit exceeded")
        remaining -= len(text.encode("utf-8", errors="surrogatepass"))
        if remaining < 0:
            raise RegexLimitError("regular expression input limit exceeded")
        batch.append(text)
    return json.dumps({"pattern": pattern, "texts": batch, "flags": flags}).encode()


def _command() -> list[str]:
    if sys.__dict__.get("frozen", False):
        # Only re-exec bundles that installed our early runtime dispatcher.
        # An arbitrary SDK consumer's frozen executable must not be launched.
        if sys.__dict__.get("_meshagent_regex_worker_enabled") is not True:
            raise RegexLimitError(
                "regular expression worker is unavailable in this frozen application"
            )
        return [sys.executable, WORKER_ARGUMENT]
    return [sys.executable, "-I", str(Path(__file__).with_name("_regex_worker.py"))]


def _response(data: bytes, pattern: str) -> list[int]:
    result = json.loads(data)
    if "error" in result:
        raise re.error(result["error"], pattern, result["position"])
    return result["matches"]


def matching_indices(pattern: str, texts: Iterable[str], flags: int = 0) -> list[int]:
    """Search one bounded batch; compilation and every match share one deadline."""
    request = _request(pattern, texts, flags)
    try:
        result = subprocess.run(
            _command(),
            input=request,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as ex:
        # subprocess.run kills and reaps the worker before raising.
        raise RegexLimitError(
            "regular expression search exceeded its time limit"
        ) from ex
    if result.returncode != 0:
        raise RegexLimitError("regular expression worker could not complete the search")
    return _response(result.stdout, pattern)


async def matching_indices_async(
    pattern: str, texts: Iterable[str], flags: int = 0
) -> list[int]:
    """Async variant: cancellation also kills and reaps the worker."""
    request = _request(pattern, texts, flags)
    process = await asyncio.create_subprocess_exec(
        *_command(),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        try:
            stdout, _ = await asyncio.wait_for(
                process.communicate(request), timeout=_TIMEOUT_SECONDS
            )
        except TimeoutError as ex:
            raise RegexLimitError(
                "regular expression search exceeded its time limit"
            ) from ex
        if process.returncode != 0:
            raise RegexLimitError(
                "regular expression worker could not complete the search"
            )
        return _response(stdout, pattern)
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
        # Drain pipes as well as reaping, including a cancelled communicate().
        await process.communicate()
