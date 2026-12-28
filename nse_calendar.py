#!/usr/bin/env python3
"""NSE trading calendar shared by the recorders, the API, the EOD loader and the Telegram updates.

Two files in data/, one YYYY-MM-DD per line, `#` starts a comment, UTF-8 with an optional BOM:

  nse_holidays.txt          Official NSE holidays. `refresh` adds the dates NSE publishes for the
                            cash market (www.nseindia.com/api/holiday-master), one request per year;
                            lines already there, including hand-written ones, are never removed or
                            changed.
  nse_special_sessions.txt  Days NSE opens at normal hours although they are a weekend or a listed
                            holiday, for example a Saturday Union Budget session. NSE announces these
                            in circulars only, so they are listed by hand. Such a day wins over the
                            holiday list.

A trading day is a listed special session, or a weekday that is not a listed holiday.

Run: `python3 nse_calendar.py refresh [FIRST_YEAR]` adds the holidays of FIRST_YEAR (default: this year)
through this year. The EOD service does this before every sync, from the first year it may read.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
import urllib.request
from pathlib import Path

HOLIDAYS_FILE = "nse_holidays.txt"
SPECIAL_SESSIONS_FILE = "nse_special_sessions.txt"
HOLIDAY_API = "https://www.nseindia.com/api/holiday-master?type=trading&year={year}"
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
# NSE lists about 15 cash-market holidays a year; a shorter answer is a truncated or changed response.
MIN_PUBLISHED_HOLIDAYS = 5
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0",
    "Referer": "https://www.nseindia.com/",
    "Accept": "application/json",
}


def read_entries(path: str | Path) -> dict[str, str]:
    """{date: comment} for each line of `path` (date before `#`, comment after); {} without the file."""
    path = Path(path)
    if not path.is_file():
        return {}
    entries: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        day, _, comment = line.partition("#")
        if day.strip():
            entries[day.strip()] = comment.strip() or entries.get(day.strip(), "")
    return entries


def read_dates(path: str | Path) -> set[str]:
    """The dates listed in `path` (text before `#` on each line); empty when the file does not exist."""
    return set(read_entries(path))


def is_listed_holiday(data_dir: str | Path, day: dt.date) -> bool:
    """True when `day` is in `data_dir`/nse_holidays.txt."""
    return day.isoformat() in read_dates(Path(data_dir) / HOLIDAYS_FILE)


def is_special_session(data_dir: str | Path, day: dt.date) -> bool:
    """True when `day` is in `data_dir`/nse_special_sessions.txt."""
    return day.isoformat() in read_dates(Path(data_dir) / SPECIAL_SESSIONS_FILE)


def is_trading_day(data_dir: str | Path, day: dt.date) -> bool:
    """True for a listed special session, or a weekday that is not a listed holiday."""
    if is_special_session(data_dir, day):
        return True
    return day.weekday() < 5 and not is_listed_holiday(data_dir, day)


def describe_day(data_dir: str | Path, day: dt.date) -> dict:
    """Whether `day` is a trading day, and why not: reason weekend, holiday or special_session.

    `description` is the comment of the matching line in the calendar files (for example "Christmas").
    """
    iso = day.isoformat()
    special = read_entries(Path(data_dir) / SPECIAL_SESSIONS_FILE)
    if iso in special:
        return {"trading_day": True, "reason": "special_session", "description": special[iso] or None}
    holidays = read_entries(Path(data_dir) / HOLIDAYS_FILE)
    if iso in holidays:
        return {"trading_day": False, "reason": "holiday", "description": holidays[iso] or None}
    if day.weekday() >= 5:
        return {"trading_day": False, "reason": "weekend", "description": None}
    return {"trading_day": True, "reason": None, "description": None}


def listed_years(data_dir: str | Path) -> list[int]:
    """Years that nse_holidays.txt has at least one date for; later years may still miss holidays."""
    years = set()
    for day in read_dates(Path(data_dir) / HOLIDAYS_FILE):
        try:
            years.add(dt.date.fromisoformat(day).year)
        except ValueError:
            continue
    return sorted(years)


def parse_holiday_master(payload, year: int) -> dict[str, str]:
    """{ISO date: description} from NSE's holiday-master answer for `year`, cash market (CM) segment.

    Raises ValueError for any answer that is not the expected shape or lists a date outside `year`, so
    a broken response never reaches the holiday file.
    """
    if not isinstance(payload, dict) or not isinstance(payload.get("CM"), list):
        raise ValueError("NSE holiday answer has no CM list")
    holidays: dict[str, str] = {}
    for item in payload["CM"]:
        if not isinstance(item, dict):
            raise ValueError("NSE holiday entry is not an object")
        try:
            day = dt.datetime.strptime(str(item.get("tradingDate", "")).strip(), "%d-%b-%Y").date()
        except ValueError as exc:
            raise ValueError(f"NSE holiday date {item.get('tradingDate')!r} is not DD-Mon-YYYY") from exc
        if day.year != year:
            raise ValueError(f"NSE answered {day.isoformat()} for the holidays of {year}")
        description = " ".join(str(item.get("description") or "").split()).replace("#", "")
        holidays[day.isoformat()] = description
    if len(holidays) < MIN_PUBLISHED_HOLIDAYS:
        raise ValueError(
            f"NSE listed only {len(holidays)} holidays for {year}; expected at least {MIN_PUBLISHED_HOLIDAYS}"
        )
    return holidays


def download_holiday_master(year: int, timeout: float = 20.0):
    request = urllib.request.Request(HOLIDAY_API.format(year=int(year)), headers=HEADERS)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8-sig"))


def current_year() -> int:
    return dt.datetime.now(IST).year


def refresh_holidays(data_dir: str | Path, first_year: int | None = None, download=None) -> list[str]:
    """Add NSE's published holidays of `first_year` (default: this year) through this year that are not
    yet in nse_holidays.txt; return the added dates.

    Every year is downloaded and checked before the file is touched, so one bad answer adds nothing.
    Existing lines stay exactly as they are. The file is written to a temporary name and renamed, so a
    crash never leaves half a file. `download(year)` replaces the NSE request (tests).
    """
    this_year = current_year()
    download = download or download_holiday_master
    published: dict[str, str] = {}
    for year in range(min(first_year or this_year, this_year), this_year + 1):
        published.update(parse_holiday_master(download(year), year))
    path = Path(data_dir) / HOLIDAYS_FILE
    existing = path.read_text(encoding="utf-8-sig") if path.is_file() else ""
    known = read_dates(path)
    added = sorted(day for day in published if day not in known)
    if not added:
        return []
    if existing:
        text = existing if existing.endswith("\n") else existing + "\n"
    else:
        text = "# Official NSE holidays, YYYY-MM-DD, one per line\n"
    text += "".join(f"{day}  # {published[day] or 'NSE holiday'} (NSE holiday list)\n" for day in added)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    os.replace(temporary, path)
    return added


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    data_dir = Path(os.environ.get("HOLIDAY_DIR", Path(__file__).resolve().parent / "data"))
    if not args or args[0] != "refresh" or len(args) > 2 or (len(args) == 2 and not args[1].isdigit()):
        print("usage: nse_calendar.py refresh [FIRST_YEAR]")
        return 2
    try:
        added = refresh_holidays(data_dir, int(args[1]) if len(args) == 2 else None)
    except Exception as exc:  # the old list stays in use; the next run tries again
        print(f"[calendar] NSE holiday list not refreshed: {type(exc).__name__}: {exc}")
        return 1
    print(f"[calendar] {len(added)} new NSE holidays added" + (f": {', '.join(added)}" if added else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
