"""Management dashboard on top of the marts. Run it with: python -m streamlit run dashboard/app.py"""

from __future__ import annotations

from datetime import timedelta

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import charts
from pipeline.config import settings
from pipeline.db import connect, query_frame

st.set_page_config(page_title="Danh mục cho vay", layout="wide")


@st.cache_data(ttl=300)
def load(query: str, params: tuple = ()) -> pd.DataFrame:
    with connect(settings().dwh_dsn) as conn:
        frame = query_frame(conn, query, params)
    for column in frame.columns:  # numeric arrives as Decimal
        if frame[column].map(type).astype(str).str.contains("Decimal").any():
            frame[column] = frame[column].astype(float)
    return frame


def vn(value: float, digits: int = 1) -> str:
    """1234.5 -> 1.234,5"""
    return f"{value:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def show_table(frame: pd.DataFrame, digits: int = 2, height: int | None = None) -> None:
    """Numbers and dates are written the Vietnamese way, while sorting still uses the real values."""
    dates = {c: "{:%d/%m/%Y}" for c in frame if c in ("Ngày dữ liệu", "Gần nhất")}
    times = {c: "{:%d/%m/%Y %H:%M:%S}" for c in frame if c in ("Bắt đầu", "Lúc")}
    styled = frame.style.format(dates | times, precision=digits, decimal=",", thousands=".", na_rep="")
    st.dataframe(styled, hide_index=True, **({"height": height} if height else {}))


def billions(value: float) -> str:
    return f"{vn(value / 1e9)} tỷ"


def percent(value: float, digits: int = 2) -> str:
    return f"{vn(value * 100, digits)}%"


def tile(column, label: str, value: str, change: float, *, good: str | None = None, unit: str = "điểm %") -> None:
    """A figure with its change over the last seven days. `good` tells which direction is good news: up or down."""
    if abs(change) < 0.00005:
        column.metric(label, value, "không đổi so với 7 ngày trước", delta_color="off", delta_arrow="off")
        return
    color = {None: "off", "up": "normal", "down": "inverse"}[good]
    text = f"{'+' if change > 0 else '-'}{vn(abs(change) * 100, 2)}{'%' if unit == '%' else ' ' + unit}"
    column.metric(label, value, f"{text} so với 7 ngày trước", delta_color=color)


last_day = load("select max(snapshot_date) as day from marts.mart_portfolio_daily").day[0]
if last_day is None:
    st.info("Kho dữ liệu chưa có số liệu. Hãy chạy pipeline trước.")
    st.stop()

st.title("Danh mục cho vay")
st.caption(f"Số liệu hết ngày {last_day:%d/%m/%Y}. Dữ liệu giả lập, không phải của doanh nghiệp nào.")

regions = load("select distinct region from marts.dim_branch order by 1").region.tolist()
products = load("select product_code, product_name from marts.dim_product order by 2")
left, middle, right = st.columns([2, 2, 1])
region = left.selectbox("Khu vực", ["Tất cả", *regions])
product = middle.selectbox("Sản phẩm", ["Tất cả", *products.product_name])
days = right.selectbox("Khoảng thời gian", [30, 14, 7], format_func=lambda n: f"{n} ngày gần nhất")
where = "(%s = 'Tất cả' or region = %s) and (%s = 'Tất cả' or product_name = %s)"
chosen = (region, region, product, product)

tab_book, tab_branch, tab_vintage, tab_app, tab_ops = st.tabs(
    ["Tổng quan", "Chi nhánh", "Chất lượng theo tháng giải ngân", "Kênh app", "Vận hành pipeline"])

with tab_book:
    book = load(
        "select snapshot_date, sum(outstanding_principal) as outstanding, sum(par30_principal) as par30,"
        " sum(bad_debt_principal) as bad_debt, sum(collateral_value) as collateral"
        f" from marts.mart_portfolio_daily where snapshot_date > %s and {where} group by 1 order by 1",
        (last_day - timedelta(days=max(days, 8)), *chosen))
    if book.empty:
        st.info("Không có hợp đồng nào khớp với bộ lọc.")
    else:
        book["par30_rate"], book["bad_rate"] = book.par30 / book.outstanding, book.bad_debt / book.outstanding
        now, before = book.iloc[-1], book.iloc[-8] if len(book) >= 8 else book.iloc[0]
        tiles = st.columns(4)
        tile(tiles[0], "Dư nợ gốc", billions(now.outstanding), now.outstanding / before.outstanding - 1, unit="%")
        tile(tiles[1], "Quá hạn trên 30 ngày", percent(now.par30_rate), now.par30_rate - before.par30_rate, good="down")
        tile(tiles[2], "Nợ xấu (nhóm 3-5)", percent(now.bad_rate), now.bad_rate - before.bad_rate, good="down")
        cover, cover_before = now.collateral / now.outstanding, before.collateral / before.outstanding
        tile(tiles[3], "Tài sản đảm bảo trên dư nợ", percent(cover, 0), cover - cover_before, good="up")

        shown = book[book.snapshot_date > last_day - timedelta(days=days)]
        a, b = st.columns(2)
        with a:
            st.subheader("Dư nợ gốc (tỷ đồng)")
            frame = shown.assign(value=shown.outstanding / 1e9, text=shown.outstanding.map(billions))
            st.altair_chart(charts.lines(frame, "snapshot_date", "value", "text", zero=False), theme=None)
        with b:
            st.subheader("Tỷ lệ nợ quá hạn")
            frame = shown.melt("snapshot_date", ["par30_rate", "bad_rate"], "series", "value")
            frame["series"] = frame.series.map({"par30_rate": "Quá hạn trên 30 ngày", "bad_rate": "Nợ xấu (nhóm 3-5)"})
            frame["text"] = frame.value.map(percent)
            frame["value"] *= 100
            st.altair_chart(charts.lines(frame, "snapshot_date", "value", "text", "series", suffix="%"), theme=None)

        a, b = st.columns(2)
        with a:
            st.subheader("Giải ngân và thu hồi theo tháng (tỷ đồng)")
            cash = load(
                "select date_trunc('month', date_day)::date as month, sum(disbursed) as disbursed,"
                f" sum(collected) as collected from marts.mart_cashflow_daily where date_day >= %s and {where}"
                " group by 1 order by 1", ((last_day.replace(day=1) - timedelta(days=150)).replace(day=1), *chosen))
            frame = cash.melt("month", ["disbursed", "collected"], "series", "value")
            frame["series"] = frame.series.map({"disbursed": "Giải ngân", "collected": "Thu hồi"})
            frame["text"], frame["value"] = frame.value.map(billions), frame.value / 1e9
            frame["label"] = [f"{m:%m/%Y}" for m in frame.month]
            st.altair_chart(charts.columns(frame, "label", "value", "series", "text"), theme=None)
            st.caption("Tháng cuối cùng chưa trọn tháng.")
        with b:
            brief = load("select headline, body, written_by from ops.daily_brief where business_date = %s", (last_day,))
            st.subheader("Bản tin trong ngày")
            if brief.empty:
                st.write("Chưa có bản tin cho ngày này.")
            else:
                st.markdown(f"**{brief.headline[0]}**")
                st.markdown(brief.body[0])
                writer = "mẫu có sẵn" if brief.written_by[0] == "template" else f"AI ({brief.written_by[0]})"
                st.caption(f"Bản tin tính trên toàn danh mục, không theo bộ lọc. Viết bằng {writer}.")

with tab_branch:
    branches = load(
        "select branch_name, province, sum(open_contracts) as contracts, sum(outstanding_principal) as outstanding,"
        " sum(par30_principal) / nullif(sum(outstanding_principal), 0) as par30_rate,"
        " sum(bad_debt_principal) / nullif(sum(outstanding_principal), 0) as bad_rate"
        f" from marts.mart_portfolio_daily where snapshot_date = %s and {where}"
        " group by 1, 2 order by par30_rate desc nulls last", (last_day, *chosen))
    a, b = st.columns([1, 1])
    with a:
        st.subheader("15 chi nhánh có tỷ lệ quá hạn cao nhất")
        top = branches.head(15).fillna({"par30_rate": 0})
        top = top.assign(text=top.par30_rate.map(percent), book=top.outstanding.map(billions))
        st.altair_chart(charts.bars(top, "par30_rate", "branch_name", "text", tooltip=[
            alt.Tooltip("branch_name:N", title="Chi nhánh"), alt.Tooltip("text:N", title="Quá hạn trên 30 ngày"),
            alt.Tooltip("book:N", title="Dư nợ gốc")]), theme=None)
        st.caption("Dư nợ của các hợp đồng quá hạn trên 30 ngày, chia cho tổng dư nợ gốc của chi nhánh.")
    with b:
        st.subheader("Tất cả chi nhánh")
        table = pd.DataFrame({
            "Chi nhánh": branches.branch_name, "Tỉnh, thành": branches.province,
            "Hợp đồng": branches.contracts.astype(int), "Dư nợ (tỷ)": branches.outstanding / 1e9,
            "Quá hạn >30 ngày (%)": branches.par30_rate * 100, "Nợ xấu (%)": branches.bad_rate * 100})
        show_table(table, height=470)

with tab_vintage:
    st.subheader("Tỷ lệ nợ quá hạn trên 30 ngày hoặc đã mất, theo tuổi khoản vay")
    st.caption("Mỗi hàng là các hợp đồng giải ngân trong cùng một tháng. So các hàng ở cùng một cột để biết "
               "khoản vay mới tốt hơn hay xấu hơn khoản vay cũ. Áp dụng bộ lọc sản phẩm, không áp dụng khu vực.")
    vintage = load(
        "select cohort_month, months_on_book, sum(late_principal + written_off) / sum(disbursed) as bad_rate"
        " from marts.mart_vintage join marts.dim_product using (product_code)"
        " where months_on_book between 1 and 12 and (%s = 'Tất cả' or product_name = %s)"
        " group by 1, 2 order by 1, 2", (product, product))
    vintage["label"] = [f"{m:%m/%Y}" for m in vintage.cohort_month]
    vintage["text"] = vintage.bad_rate.map(lambda r: vn(r * 100, 1))
    st.altair_chart(charts.heatmap(vintage, "months_on_book", "label", "bad_rate", "text",
                                   x_title="Số tháng sau tháng giải ngân (giá trị trong ô: %)"), theme=None)

with tab_app:
    funnel = load(
        "select sum(visits) as a, sum(viewed_product) as b, sum(started_application) as c,"
        " sum(submitted_documents) as d, sum(submitted_application) as e, sum(approved) as f"
        " from marts.mart_app_funnel_daily where session_date > %s", (last_day - timedelta(days=days),))
    if not funnel.a[0]:
        st.info("Chưa có sự kiện nào từ app trong khoảng thời gian này.")
    else:
        names = ["Mở app", "Xem sản phẩm", "Bắt đầu hồ sơ", "Gửi giấy tờ", "Nộp hồ sơ", "Được duyệt"]
        steps = pd.DataFrame({"step": names, "visits": funnel.iloc[0].astype(float).to_numpy()})
        steps["text"] = steps.visits.map(lambda n: vn(n, 0))
        steps["share"] = (steps.visits / steps.visits[0]).map(lambda r: percent(r, 1))
        a, b = st.columns(2)
        with a:
            st.subheader(f"Lượt truy cập đi tới từng bước, {days} ngày gần nhất")
            st.altair_chart(charts.bars(steps, "visits", "step", "text", height=230, tooltip=[
                alt.Tooltip("step:N", title="Bước"), alt.Tooltip("text:N", title="Lượt truy cập"),
                alt.Tooltip("share:N", title="So với bước đầu")]), theme=None)
        with b:
            st.subheader("Số hồ sơ được nộp mỗi ngày")
            daily = load(
                "select session_date, sum(submitted_application) as submitted from marts.mart_app_funnel_daily"
                " where session_date > %s group by 1 order by 1", (last_day - timedelta(days=days),))
            daily["text"] = daily.submitted.map(lambda n: vn(n, 0))
            st.altair_chart(charts.lines(daily, "session_date", "submitted", "text", height=230), theme=None)
        st.caption("Kênh app không áp dụng bộ lọc khu vực và sản phẩm.")

with tab_ops:
    runs = load(
        "select distinct on (step) step, business_date, status, started_at,"
        " extract(epoch from finished_at - started_at) as seconds, rows_read, rows_written, rows_rejected, message"
        " from ops.pipeline_runs order by step, run_id desc")
    checks = load("select check_name, origin, severity, passed, observed, expected from ops.dq_results"
                  " where business_date = %s order by passed, origin desc, check_name", (last_day,))
    alerts = load("select created_at, severity, source, business_date, message from ops.alerts"
                  " order by alert_id desc limit 20")
    tiles = st.columns(3)
    tiles[0].metric("Bước chạy thành công", f"{(runs.status == 'success').sum()} trên {len(runs)}")
    tiles[1].metric("Kiểm tra dữ liệu đạt", f"{checks.passed.sum()} trên {len(checks)}")
    tiles[2].metric("Thời gian xử lý ngày gần nhất", f"{vn(runs.seconds.sum(), 0)} giây")
    st.subheader("Lần chạy gần nhất của từng bước")
    runs["status"] = runs.status.map({"success": "thành công", "failed": "lỗi", "running": "đang chạy"})
    runs["message"] = runs.message.fillna("")
    show_table(runs.sort_values("started_at").rename(columns={
        "step": "Bước", "business_date": "Ngày dữ liệu", "status": "Trạng thái", "started_at": "Bắt đầu",
        "seconds": "Giây", "rows_read": "Đọc", "rows_written": "Ghi", "rows_rejected": "Loại", "message": "Ghi chú",
    }), digits=1, height=530)
    a, b = st.columns(2)
    with a:
        st.subheader("Kết quả kiểm tra dữ liệu")
        show_table(checks.rename(columns={
            "check_name": "Kiểm tra", "origin": "Nguồn", "severity": "Mức", "passed": "Đạt", "observed": "Thực tế",
            "expected": "Mong đợi"}), height=300)
    with b:
        st.subheader("Bản ghi bị cách ly")
        show_table(load("select source as \"Nguồn\", reason as \"Lý do\", count(*) as \"Số bản ghi\","
                        " max(business_date) as \"Gần nhất\" from ops.quarantine group by 1, 2 order by 3 desc"),
                   height=300)
    st.subheader("Cảnh báo gần đây")
    if alerts.empty:
        st.write("Không có cảnh báo nào.")
    else:
        show_table(alerts.rename(columns={"created_at": "Lúc", "severity": "Mức", "source": "Nguồn",
                                          "business_date": "Ngày dữ liệu", "message": "Nội dung"}))
