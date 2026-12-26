"""A short daily brief for managers, written by Claude from the figures in the marts.

The model only words the message. Every figure is calculated in SQL beforehand, and a text that contains any other
number is thrown away. Only totals leave the warehouse, never data about customers. When Claude is switched off,
unavailable or wrong, the same figures go into a fixed template, so there is a brief every day.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from datetime import date

import anthropic
import psycopg
from pydantic import BaseModel, Field, ValidationError

from pipeline import ops
from pipeline.config import settings
from pipeline.db import connect

MODEL = "claude-opus-5-6"
INSTRUCTIONS = """\
Bạn viết bản tin đầu ngày cho ban điều hành một chuỗi cho vay có tài sản đảm bảo. Người đọc có một phút.

Dữ liệu đầu vào là các số liệu đã tính sẵn của ngày hôm qua. Hãy nêu điều đáng chú ý nhất trước, rồi rủi ro cần \
theo dõi và việc nên làm. Viết tiếng Việt, câu ngắn, giọng trung tính.

Chỉ dùng những con số có trong dữ liệu và chép y nguyên cách viết. Không tự tính thêm số mới, không làm tròn lại, \
không suy đoán nguyên nhân mà dữ liệu không cho thấy."""


class Brief(BaseModel):
    headline: str = Field(description="Một câu nêu điều quan trọng nhất trong ngày")
    highlights: list[str] = Field(description="2 đến 4 điểm chính")
    risks: list[str] = Field(description="1 đến 3 rủi ro cần theo dõi")
    actions: list[str] = Field(description="1 đến 3 việc nên làm hôm nay")


@dataclass
class Written:
    brief: Brief
    by: str
    input_tokens: int | None = None
    output_tokens: int | None = None


def write_brief(day: date) -> None:
    with ops.step("brief", day) as result, connect(settings().dwh_dsn) as conn:
        facts = collect_facts(conn, day)
        written = None
        if os.environ.get("BRIEF_WRITER", "template") == "claude":
            try:
                written = ask_claude(facts)
            except BriefError as error:
                ops.alert("warn", "brief", f"used the template instead of Claude: {error}", day)
        written = written or Written(from_template(facts), "template")
        conn.execute(
            "insert into ops.daily_brief (business_date, headline, body, written_by, input_tokens, output_tokens)"
            " values (%s, %s, %s, %s, %s, %s) on conflict (business_date) do update set headline = excluded.headline,"
            " body = excluded.body, written_by = excluded.written_by, input_tokens = excluded.input_tokens,"
            " output_tokens = excluded.output_tokens, created_at = now()",
            (day, written.brief.headline, as_markdown(written.brief), written.by, written.input_tokens,
             written.output_tokens),
        )
        result.written = 1
        result.message = f"written by {written.by}"


class BriefError(Exception):
    """Claude did not deliver a usable brief."""


def ask_claude(facts: dict, client: anthropic.Anthropic | None = None) -> Written:
    try:
        client = client or anthropic.Anthropic()
        response = client.beta.messages.parse(
            model=MODEL,
            max_tokens=16000,
            system=INSTRUCTIONS,
            messages=[{"role": "user", "content": json.dumps(facts, ensure_ascii=False, indent=1)}],
            output_format=Brief,
            output_config={"effort": "low"},
            # If the safety filter wrongly declines the request, let another model answer it.
            fallbacks="default",
            betas=["server-side-fallback-2026-07-01"],
        )
    except anthropic.AuthenticationError as error:
        raise BriefError("the API key is not valid") from error
    except anthropic.RateLimitError as error:
        raise BriefError("rate limited, even after retries") from error
    except anthropic.APIStatusError as error:
        raise BriefError(f"the API answered {error.status_code}") from error
    except anthropic.APIConnectionError as error:
        raise BriefError("the API could not be reached") from error
    except ValidationError as error:
        raise BriefError("the answer was not complete") from error
    except TypeError as error:  # raised by the SDK when it finds no credentials at all
        raise BriefError(str(error)) from error
    if response.stop_reason != "end_turn" or response.parsed_output is None:
        raise BriefError(f"no usable answer (stop reason: {response.stop_reason})")

    brief = response.parsed_output
    if invented := numbers(as_markdown(brief) + brief.headline) - numbers(json.dumps(facts, ensure_ascii=False)):
        raise BriefError(f"it contains numbers that are not in the data: {sorted(invented)}")
    return Written(brief, response.model, response.usage.input_tokens, response.usage.output_tokens)


def numbers(text: str) -> set[str]:
    return set(re.findall(r"\d+(?:[.,]\d+)*", text))


def as_markdown(brief: Brief) -> str:
    sections = (("Điểm chính", brief.highlights), ("Rủi ro", brief.risks), ("Việc nên làm", brief.actions))
    return "\n\n".join(f"**{title}**\n" + "\n".join(f"- {line}" for line in lines) for title, lines in sections)


# --- figures ----------------------------------------------------------------------------------------


def collect_facts(conn: psycopg.Connection, day: date) -> dict:
    """Everything the brief may mention, already formatted the Vietnamese way."""
    today = _row(conn, """
        with book as (
            select
                sum(outstanding_principal) filter (where snapshot_date = %(day)s) as outstanding,
                sum(outstanding_principal) filter (where snapshot_date = %(day)s - 7) as outstanding_before,
                sum(par30_principal) filter (where snapshot_date = %(day)s) as par30,
                sum(par30_principal) filter (where snapshot_date = %(day)s - 7) as par30_before,
                sum(bad_debt_principal) filter (where snapshot_date = %(day)s) as bad_debt,
                sum(collateral_value) filter (where snapshot_date = %(day)s) as collateral
            from marts.mart_portfolio_daily
            where snapshot_date in (%(day)s, %(day)s - 7)
        ),
        cash as (
            select
                coalesce(sum(new_contracts) filter (where date_day = %(day)s), 0) as new_contracts,
                coalesce(sum(disbursed) filter (where date_day = %(day)s), 0) as disbursed,
                sum(disbursed) filter (where date_day < %(day)s) / 7 as disbursed_usual,
                coalesce(sum(collected) filter (where date_day = %(day)s), 0) as collected,
                sum(collected) filter (where date_day < %(day)s) / 7 as collected_usual
            from marts.mart_cashflow_daily
            where date_day between %(day)s - 7 and %(day)s
        )
        select * from book, cash""", day)
    worse = conn.execute("""
        with late_share as (
            select
                branch_name,
                sum(par30_principal) filter (where snapshot_date = %(day)s)
                    / sum(outstanding_principal) filter (where snapshot_date = %(day)s) as now,
                sum(par30_principal) filter (where snapshot_date = %(day)s - 7)
                    / sum(outstanding_principal) filter (where snapshot_date = %(day)s - 7) as before
            from marts.mart_portfolio_daily
            where snapshot_date in (%(day)s, %(day)s - 7)
            group by branch_name
        )
        select branch_name, now, before from late_share where now > before order by now - before desc limit 3""",
        {"day": day}).fetchall()
    app = _row(conn, """
        select coalesce(sum(visits), 0) as visits, coalesce(sum(submitted_application), 0) as submitted,
            coalesce(sum(approved), 0) as approved
        from marts.mart_app_funnel_daily where session_date = %(day)s""", day)
    checks = _row(conn, """
        select count(*) as total, count(*) filter (where not passed) as failed,
            (select count(*) from ops.quarantine where business_date = %(day)s) as quarantined
        from ops.dq_results where business_date = %(day)s""", day)

    par30 = today["par30"] / today["outstanding"]
    facts = {
        "ngày": f"{day:%d/%m/%Y}",
        "dư nợ gốc": _money(today["outstanding"]),
        "giải ngân": f"{_money(today['disbursed'])}, {_whole(today['new_contracts'])} hợp đồng mới"
                     + _versus(today["disbursed"], today["disbursed_usual"]),
        "thu hồi": _money(today["collected"]) + _versus(today["collected"], today["collected_usual"]),
        "tỷ lệ quá hạn trên 30 ngày": _percent(par30),
        "tỷ lệ nợ xấu (nhóm 3-5)": _percent(today["bad_debt"] / today["outstanding"]),
        "tài sản đảm bảo trên dư nợ": _percent(today["collateral"] / today["outstanding"]),
        "kênh app": f"{_whole(app['visits'])} lượt truy cập, {_whole(app['submitted'])} hồ sơ, "
                    f"{_whole(app['approved'])} được duyệt",
        "chất lượng dữ liệu": f"{_whole(checks['failed'])} trên {_whole(checks['total'])} kiểm tra không đạt, "
                              f"{_whole(checks['quarantined'])} bản ghi bị cách ly",
    }
    if today["outstanding_before"]:
        facts["dư nợ gốc 7 ngày trước"] = _money(today["outstanding_before"])
        facts["tỷ lệ quá hạn trên 30 ngày của 7 ngày trước"] = _percent(
            today["par30_before"] / today["outstanding_before"])
    facts["chi nhánh có tỷ lệ quá hạn tăng nhanh nhất trong 7 ngày"] = [
        f"{name}: từ {_percent(before)} lên {_percent(now)}" for name, now, before in worse]
    return facts


def from_template(facts: dict) -> Brief:
    worse = facts["chi nhánh có tỷ lệ quá hạn tăng nhanh nhất trong 7 ngày"]
    return Brief(
        headline=f"Dư nợ {facts['dư nợ gốc']}, quá hạn trên 30 ngày {facts['tỷ lệ quá hạn trên 30 ngày']}",
        highlights=[f"Giải ngân: {facts['giải ngân']}", f"Thu hồi: {facts['thu hồi']}", f"App: {facts['kênh app']}"],
        risks=[f"Nợ xấu: {facts['tỷ lệ nợ xấu (nhóm 3-5)']}", *(f"Quá hạn tăng ở {line}" for line in worse)],
        actions=[
            f"Rà soát hợp đồng quá hạn tại {worse[0].split(':')[0]}" if worse else "Theo dõi thu hồi như thường lệ",
            f"Chất lượng dữ liệu: {facts['chất lượng dữ liệu']}",
        ],
    )


def _row(conn: psycopg.Connection, query: str, day: date) -> dict:
    cur = conn.execute(query, {"day": day})
    return dict(zip([c.name for c in cur.description], cur.fetchone(), strict=True))


def _vietnamese(text: str) -> str:
    return text.translate(str.maketrans(",.", ".,"))  # 1,234.5 -> 1.234,5


def _money(value) -> str:
    return _vietnamese(f"{float(value) / 1e9:,.1f}") + " tỷ đồng"


def _percent(value) -> str:
    return _vietnamese(f"{float(value):.2%}")


def _whole(value) -> str:
    return _vietnamese(f"{int(value):,}")


def _versus(value, usual) -> str:
    if not usual:
        return ""
    change = float(value) / float(usual) - 1
    return f" ({'cao' if change >= 0 else 'thấp'} hơn {abs(change):.0%} so với trung bình 7 ngày trước)"
