"""Stdlib-only worker, also bundled as data for frozen applications."""

import json
import re
import sys

MAX_PATTERN_BYTES = 4096
MAX_INPUT_BYTES = 8 * 1024 * 1024
MAX_ITEMS = 100_000
MAX_WIRE_BYTES = 6 * MAX_INPUT_BYTES + 16 * MAX_ITEMS + 65536
WORKER_ARGUMENT = "--meshagent-regex-worker"


def main() -> None:
    # The parent validates the batch before spawning us. Bound the wire input
    # too, including JSON escaping, for direct invocation of the worker.
    data = sys.stdin.buffer.read(MAX_WIRE_BYTES + 1)
    if len(data) > MAX_WIRE_BYTES:
        raise ValueError("regular expression input limit exceeded")
    request = json.loads(data)
    pattern = request["pattern"]
    texts = request["texts"]
    if (
        not isinstance(pattern, str)
        or len(pattern.encode("utf-8", errors="surrogatepass")) > MAX_PATTERN_BYTES
        or not isinstance(texts, list)
        or len(texts) > MAX_ITEMS
        or any(not isinstance(text, str) for text in texts)
        or sum(len(text.encode("utf-8", errors="surrogatepass")) for text in texts)
        > MAX_INPUT_BYTES
    ):
        raise ValueError("regular expression input limit exceeded")
    try:
        regex = re.compile(pattern, request["flags"])
        result = {"matches": [i for i, text in enumerate(texts) if regex.search(text)]}
    except re.error as ex:
        result = {"error": ex.msg, "position": ex.pos}
    json.dump(result, sys.stdout)
    sys.stdout.flush()


if __name__ == "__main__":
    main()
