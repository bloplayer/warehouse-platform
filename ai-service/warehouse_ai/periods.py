import calendar
import re
from datetime import date, timedelta


def month_at(day: date, offset: int) -> date:
    index = day.year * 12 + day.month - 1 + offset
    year, month = divmod(index, 12)
    return date(year, month + 1, min(day.day, calendar.monthrange(year, month + 1)[1]))


def relative_period(question: str, today: date) -> tuple[date, date] | None:
    """Resolve one explicit calendar window in business time, with an exclusive end."""
    first_week = today - timedelta(days=today.weekday())
    first_month = today.replace(day=1)
    first_quarter = first_month.replace(month=(today.month - 1) // 3 * 3 + 1)
    first_year = today.replace(month=1, day=1)
    day = timedelta(days=1)
    week = timedelta(weeks=1)
    periods = {
        "今天": (today, today + day),
        "昨天": (today - day, today),
        "前天": (today - 2 * day, today - day),
        "本周": (first_week, first_week + week),
        "上周": (first_week - week, first_week),
        "本月": (first_month, month_at(first_month, 1)),
        "上月": (month_at(first_month, -1), first_month),
        "本季度": (first_quarter, month_at(first_quarter, 3)),
        "上季度": (month_at(first_quarter, -3), first_quarter),
        "今年": (first_year, first_year.replace(year=first_year.year + 1)),
        "去年": (first_year.replace(year=first_year.year - 1), first_year),
    }
    normalized = question.replace("上个月", "上月").replace("这个月", "本月").replace("这个季度", "本季度")
    matches = [period for token, period in periods.items() if token in normalized]
    for value, unit in re.findall(r"(?:最近|过去|近)\s*([0-9]{1,3}|[一二两三四五六七八九十])\s*(天|周|个月|月|年)", normalized):
        chinese = dict(zip("一二两三四五六七八九十", (1, 2, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
        number = int(value) if value.isascii() else chinese[value]
        if 0 < number <= 365 and unit == "天":
            matches.append((today - (number - 1) * day, today + day))
        if 0 < number <= 52 and unit == "周":
            matches.append((today + day - number * week, today + day))
        if 0 < number <= 24 and unit in {"月", "个月"}:
            matches.append((month_at(today + day, -number), today + day))
        if 0 < number <= 10 and unit == "年":
            matches.append((month_at(today + day, -12 * number), today + day))
    if len(set(matches)) == 1 and not any(term in normalized for term in ("截至", "以来", "之前", "之后")):
        return matches[0]
    return None
