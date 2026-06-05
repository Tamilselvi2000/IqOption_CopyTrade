"""
signal_bridge.py — shared file pipe between scanner_bot and trader_bot.

Scanner appends JSON lines; trader reads from the last byte offset it saw.
Cross-process safety relies on OS O_APPEND semantics (Linux/POSIX guaranteed).
"""

import json
import logging
import threading

log = logging.getLogger(__name__)

_write_lock = threading.Lock()


def write_signal(signal: dict, filepath: str) -> None:
    """Append one signal as a JSON line to filepath."""
    line = json.dumps(signal) + "\n"
    with _write_lock:
        with open(filepath, "a") as fh:
            fh.write(line)


def read_new_signals(filepath: str, offset_filepath: str) -> list:
    """
    Read any lines appended since the last call.

    Byte offset is persisted in offset_filepath so the reader survives
    restarts without re-processing old signals.
    """
    offset = _read_offset(offset_filepath)

    try:
        with open(filepath, "r") as fh:
            fh.seek(offset)
            new_data = fh.read()
            new_offset = fh.tell()
    except FileNotFoundError:
        return []

    signals = []
    for raw_line in new_data.splitlines():
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        try:
            signals.append(json.loads(raw_line))
        except json.JSONDecodeError as exc:
            log.warning("signal_bridge: malformed line skipped: %s | %s", raw_line, exc)

    if new_offset != offset:
        _write_offset(offset_filepath, new_offset)

    return signals


# ── internal helpers ──────────────────────────────────────────────────────────

def _read_offset(offset_filepath: str) -> int:
    try:
        with open(offset_filepath, "r") as fh:
            return int(fh.read().strip())
    except (FileNotFoundError, ValueError):
        return 0


def _write_offset(offset_filepath: str, position: int) -> None:
    with open(offset_filepath, "w") as fh:
        fh.write(str(position))
