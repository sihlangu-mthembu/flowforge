"""Part 4: Business-calendar scheduling with South African public holidays + firm closures."""

from __future__ import annotations

import calendar
import datetime
import re
from typing import Iterable


def _easter_sunday(year: int) -> datetime.date:
    """Anonymous Gregorian algorithm for Easter Sunday."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return datetime.date(year, month, day)


def sa_public_holidays(year: int) -> set[datetime.date]:
    """Return South African statutory public holidays for `year` (Public Holidays Act 36 of 1994, incl. Sunday->Monday observance)."""
    try:
        import holidays  # type: ignore

        return set(holidays.country_holidays("ZA", years=[year]).keys())
    except Exception:
        pass

    easter = _easter_sunday(year)
    fixed = [
        datetime.date(year, 1, 1),   # New Year's Day
        datetime.date(year, 3, 21),  # Human Rights Day
        datetime.date(year, 4, 27),  # Freedom Day
        datetime.date(year, 5, 1),   # Workers' Day
        datetime.date(year, 6, 16),  # Youth Day
        datetime.date(year, 8, 9),   # National Women's Day
        datetime.date(year, 9, 24),  # Heritage Day
        datetime.date(year, 12, 16), # Day of Reconciliation
        datetime.date(year, 12, 25), # Christmas Day
        datetime.date(year, 12, 26), # Day of Goodwill
    ]
    out: set[datetime.date] = {
        easter - datetime.timedelta(days=2),  # Good Friday
        easter + datetime.timedelta(days=1),  # Family Day
    }
    for d in fixed:
        out.add(d)
        # Public Holidays Act: whenever a public holiday falls on a Sunday, the following Monday is also a public holiday
        if d.weekday() == 6:
            out.add(d + datetime.timedelta(days=1))
    return out


def _parse_extra_closures(extra_closures: Iterable[str | datetime.date] | None) -> set[datetime.date]:
    out: set[datetime.date] = set()
    if not extra_closures:
        return out
    for item in extra_closures:
        if isinstance(item, datetime.date):
            out.add(item)
        elif isinstance(item, str) and item.strip():
            out.add(datetime.date.fromisoformat(item.strip()[:10]))
    return out


def is_business_day(
    d: datetime.date,
    *,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> bool:
    if d.weekday() >= 5:
        return False
    if d in sa_public_holidays(d.year):
        return False
    if d in _parse_extra_closures(extra_closures):
        return False
    return True


def add_business_days(
    start: datetime.date,
    offset: int,
    *,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> datetime.date:
    """Compute T+N (or T-N) business days from `start`, skipping weekends, SA holidays & firm closures."""
    closures = _parse_extra_closures(extra_closures)
    step = 1 if offset >= 0 else -1
    rem = abs(int(offset))
    cur = start
    while rem > 0:
        cur += datetime.timedelta(days=step)
        if is_business_day(cur, extra_closures=closures):
            rem -= 1
    return cur


def nth_business_day_of_month(
    year: int,
    month: int,
    n: int,
    *,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> datetime.date:
    """Return the Nth business day of `(year, month)` (1-indexed; negative n counts from end, e.g. -1 = last)."""
    closures = _parse_extra_closures(extra_closures)
    days_in_month = calendar.monthrange(year, month)[1]
    bdays = [
        datetime.date(year, month, day)
        for day in range(1, days_in_month + 1)
        if is_business_day(datetime.date(year, month, day), extra_closures=closures)
    ]
    if not bdays:
        raise ValueError(f"No business days found in {year}-{month:02d}")
    if n < 0:
        idx = max(0, len(bdays) + n)
        return bdays[idx]
    idx = min(len(bdays) - 1, max(0, n - 1))
    return bdays[idx]


def business_days_between(
    start: datetime.date,
    end: datetime.date,
    *,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> int:
    if end <= start:
        return 0
    closures = _parse_extra_closures(extra_closures)
    cur = start
    count = 0
    while cur < end:
        cur += datetime.timedelta(days=1)
        if is_business_day(cur, extra_closures=closures):
            count += 1
    return count


_RE_BD_MONTH = re.compile(r"(?:business\s+day|bd)\s*(\d+)\s*(?:of\s+(?:each|every)?\s*month)?", re.I)
_RE_LAST_BD_MONTH = re.compile(r"last\s+business\s+day\s+of\s+(?:the\s+|each\s+)?month", re.I)
_RE_LAST_BD_QUARTER = re.compile(r"last\s+business\s+day\s+of\s+(?:the\s+|each\s+)?quarter", re.I)
_RE_T_PLUS = re.compile(r"^t\s*\+\s*(\d+)(?:\s+after\s+(\d{4}-\d{2}-\d{2}))?$", re.I)


def preview_next_run_dates(
    expr: str,
    *,
    start_date: datetime.date | None = None,
    count: int = 12,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> list[str]:
    """Return the next `count` ISO-8601 run dates for a finance business-calendar expression."""
    raw = (expr or "").strip()
    if not raw:
        raise ValueError("Business calendar expression is empty")
    ref = start_date or datetime.date.today()
    closures = _parse_extra_closures(extra_closures)
    n_out = max(1, min(int(count or 12), 60))

    # 1. T+N (single settlement date from trade date or rolling N upcoming trade dates)
    m_t = _RE_T_PLUS.match(raw)
    if m_t:
        offset = int(m_t.group(1))
        base = datetime.date.fromisoformat(m_t.group(2)) if m_t.group(2) else ref
        if m_t.group(2):
            return [add_business_days(base, offset, extra_closures=closures).isoformat()]
        # Next `count` T+offset dates starting from business days >= ref
        results: list[str] = []
        cur = base
        while len(results) < n_out:
            if is_business_day(cur, extra_closures=closures):
                results.append(add_business_days(cur, offset, extra_closures=closures).isoformat())
            cur += datetime.timedelta(days=1)
        return results

    # 2. Last business day of the quarter (Mar, Jun, Sep, Dec)
    if _RE_LAST_BD_QUARTER.search(raw):
        results = []
        y, m = ref.year, ref.month
        q_months = (3, 6, 9, 12)
        while len(results) < n_out:
            for qm in q_months:
                if y == ref.year and qm < m:
                    continue
                d = nth_business_day_of_month(y, qm, -1, extra_closures=closures)
                if d >= ref:
                    results.append(d.isoformat())
                    if len(results) >= n_out:
                        break
            y += 1
            m = 1
        return results

    # 3. Last business day of the month
    if _RE_LAST_BD_MONTH.search(raw):
        results = []
        y, m = ref.year, ref.month
        while len(results) < n_out:
            d = nth_business_day_of_month(y, m, -1, extra_closures=closures)
            if d >= ref:
                results.append(d.isoformat())
            m += 1
            if m > 12:
                m = 1
                y += 1
        return results

    # 4. Business day N of each month
    m_bd = _RE_BD_MONTH.search(raw)
    if m_bd:
        nth = max(1, min(int(m_bd.group(1)), 23))
        results = []
        y, m = ref.year, ref.month
        while len(results) < n_out:
            d = nth_business_day_of_month(y, m, nth, extra_closures=closures)
            if d >= ref:
                results.append(d.isoformat())
            m += 1
            if m > 12:
                m = 1
                y += 1
        return results

    raise ValueError(
        f"Unsupported business calendar expression: {raw!r}. "
        "Examples: 'business day 3 of each month', 'last business day of the quarter', 'last business day of the month', 'T+2'."
    )


def is_business_calendar_due(
    expr: str,
    today: datetime.date,
    *,
    extra_closures: Iterable[str | datetime.date] | None = None,
) -> bool:
    """Return True if `today` is a scheduled run date for `expr`."""
    upcoming = preview_next_run_dates(expr, start_date=today, count=1, extra_closures=extra_closures)
    return bool(upcoming and upcoming[0] == today.isoformat())
