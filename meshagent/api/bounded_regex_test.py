import asyncio
import re

import pytest

from meshagent.api import bounded_regex
from meshagent.api.bounded_regex import (
    RegexLimitError,
    matching_indices,
    matching_indices_async,
)


@pytest.mark.parametrize(
    "pattern",
    [
        r"(?<=two )target",
        r"target(?!x)",
        r"(\w+) \1",
        r"(?P<x>foo) (?P=x)",
        r"(?i)word",
        r"(?s)a.*b",
        r"(?m)^target",
        r"^$",
        r"\B",
        "\ud800",
        r"\ud800",
    ],
)
def test_matching_indices_preserves_python_regex_semantics(pattern):
    texts = ["two target", "targetx", "foo foo", "WORD", "a\nb", "", "é", "\ud800"]
    assert matching_indices(pattern, texts) == [
        index for index, text in enumerate(texts) if re.search(pattern, text)
    ]


@pytest.mark.parametrize("pattern", ["[", "(", r"\q", "(?i)", "(?P<x>a)(?P=x)"])
@pytest.mark.asyncio
async def test_async_and_sync_compile_empty_batches_consistently(pattern):
    try:
        re.compile(pattern)
    except re.error as expected:
        for search in (matching_indices,):
            with pytest.raises(re.error) as actual:
                search(pattern, [])
            assert str(actual.value) == str(expected)
        with pytest.raises(re.error) as actual:
            await matching_indices_async(pattern, [])
        assert str(actual.value) == str(expected)
    else:
        assert matching_indices(pattern, []) == []
        assert await matching_indices_async(pattern, []) == []


def test_input_limits_reject_before_spawning(monkeypatch):
    def no_worker():
        pytest.fail("oversized inputs must not start a worker")

    monkeypatch.setattr(bounded_regex, "_command", no_worker)
    for pattern, texts in [
        ("a" * 4097, []),
        ("é" * 2049, []),
        ("a", ["a" * (8 * 1024 * 1024 + 1)]),
        ("a", ["é" * (4 * 1024 * 1024 + 1)]),
        ("a", ("" for _ in range(100001))),
        ("a", ("a" * (1024 * 1024) for _ in range(9))),
    ]:
        with pytest.raises(RegexLimitError):
            matching_indices(pattern, texts)


def test_sync_timeout_kills_and_reaps_worker(monkeypatch):
    original = bounded_regex.subprocess.Popen
    processes = []

    def launch(*args, **kwargs):
        process = original(*args, **kwargs)
        processes.append(process)
        return process

    monkeypatch.setattr(bounded_regex.subprocess, "Popen", launch)
    monkeypatch.setattr(bounded_regex, "_TIMEOUT_SECONDS", 0.25)
    with pytest.raises(RegexLimitError, match="time limit"):
        matching_indices(r"(a+)+$", ["a" * 128 + "!"])
    assert len(processes) == 1
    assert processes[0].returncode is not None
    assert matching_indices("ready", ["ready"]) == [0]


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_async_timeout_and_cancellation_reap_without_blocking(
    monkeypatch, cancel
):
    original = asyncio.create_subprocess_exec
    processes = []
    started = asyncio.Event()

    async def launch(*args, **kwargs):
        process = await original(*args, **kwargs)
        processes.append(process)
        started.set()
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)
    monkeypatch.setattr(bounded_regex, "_TIMEOUT_SECONDS", 0.25)
    task = asyncio.create_task(matching_indices_async(r"(a+)+$", ["a" * 128 + "!"]))
    await asyncio.wait_for(started.wait(), timeout=2)
    # The caller's event loop remains responsive while matching is in progress.
    await asyncio.sleep(0.03)
    assert not task.done()
    if cancel:
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else RegexLimitError):
        await asyncio.wait_for(task, timeout=2)
    assert len(processes) == 1
    assert processes[0].returncode is not None
    assert await matching_indices_async("ready", ["ready"]) == [0]


def test_frozen_consumers_without_dispatcher_fail_closed(monkeypatch):
    monkeypatch.setitem(bounded_regex.sys.__dict__, "frozen", True)
    monkeypatch.delitem(
        bounded_regex.sys.__dict__, "_meshagent_regex_worker_enabled", raising=False
    )
    with pytest.raises(RegexLimitError, match="unavailable"):
        matching_indices("safe", ["safe"])
