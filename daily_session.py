"""The day's broker session for brokers that need a browser login every morning (Zerodha, ICICI).

`<broker>_recorder.py login ...` stores the session in data/<broker>_session.json (mode 600). The
recorder accepts it only on the IST date it was created: both brokers end sessions overnight, so an
old session could only fail later in the day.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from recorder_common import LoginRejected, now


def save(path: Path, fields: dict) -> None:
    """Write the session with today's IST date, readable by the service account only."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    data = {"date": now().date().isoformat(), "saved_at": now().isoformat(timespec="seconds"), **fields}
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)


def load(path: Path, broker: str, login_hint: str) -> dict:
    """Today's stored session; LoginRejected (exit 78, no automatic restarts) when there is none."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise LoginRejected(f"{broker}: no session at {path}. Log in first: {login_hint}") from None
    if data.get("date") != now().date().isoformat():
        raise LoginRejected(f"{broker}: the stored session is from {data.get('date')}, not today. Log in: {login_hint}")
    return data
