"""Chart helpers, so every chart in the dashboard looks and behaves the same."""

from __future__ import annotations

import altair as alt
import pandas as pd

SERIES = ["#257de0", "#f47230", "#00b894"]  # always assigned in this order
RAMP = ["#f2f7fe", "#cfe3fc", "#9dc8f7", "#64aaf3", "#1d6ac4"]
INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
FONT = "system-ui, -apple-system, 'Segoe UI', sans-serif"
DECIMAL_COMMA = "replace(format(datum.value, ',.1~f'), '.', ',')"


def lines(df: pd.DataFrame, x: str, y: str, text: str, series: str | None = None, *, suffix: str = "",
          height: int = 260, zero: bool = True) -> alt.LayerChart:
    """Line chart with a crosshair. `text` is the column with the formatted value for the tooltip."""
    base = alt.Chart(df).encode(
        x=alt.X(f"{x}:T", title=None, axis=alt.Axis(format="%d/%m", grid=False, tickCount=8)),
        y=alt.Y(f"{y}:Q", title=None, scale=alt.Scale(zero=zero, nice=True),
                axis=alt.Axis(labelExpr=f"{DECIMAL_COMMA} + '{suffix}'", tickCount=5)),
    )
    if series:
        order = list(dict.fromkeys(df[series]))
        color = alt.Color(f"{series}:N", title=None, scale=alt.Scale(domain=order, range=SERIES[: len(order)]),
                          legend=alt.Legend(orient="top", symbolType="stroke", symbolStrokeWidth=3))
    else:
        color = alt.value(SERIES[0])
    near = alt.selection_point(nearest=True, on="pointerover", fields=[x], empty=False, clear="pointerout")
    tips = [alt.Tooltip(f"{x}:T", title="Ngày", format="%d/%m/%Y")]
    tips += [alt.Tooltip(f"{series}:N", title="Chỉ số")] if series else []
    tips += [alt.Tooltip(f"{text}:N", title="Giá trị")]
    line = base.mark_line(strokeWidth=2, strokeCap="round", strokeJoin="round").encode(color=color)
    dots = base.mark_circle(size=80, stroke="white", strokeWidth=2).encode(
        color=color, tooltip=tips, opacity=alt.condition(near, alt.value(1), alt.value(0))).add_params(near)
    rule = alt.Chart(df).mark_rule(color=AXIS).encode(x=f"{x}:T").transform_filter(near)
    return _finish(rule + line + dots, height)


def bars(df: pd.DataFrame, value: str, label: str, text: str, *, height: int | None = None,
         tooltip: list[alt.Tooltip] | None = None) -> alt.LayerChart:
    """Horizontal bars in the order of the frame, with the value at the tip."""
    base = alt.Chart(df).encode(
        y=alt.Y(f"{label}:N", title=None, sort=None, axis=alt.Axis(ticks=False, domain=False, labelLimit=220)),
        x=alt.X(f"{value}:Q", title=None, axis=None, scale=alt.Scale(domain=[0, float(df[value].max()) * 1.18])),
        tooltip=tooltip or [alt.Tooltip(f"{label}:N", title=" "), alt.Tooltip(f"{text}:N", title="Giá trị")],
    )
    bar = base.mark_bar(size=16, color=SERIES[0], cornerRadiusEnd=4)
    tip = base.mark_text(align="left", dx=6, color=INK).encode(text=f"{text}:N")
    return _finish(bar + tip, height or 28 * len(df) + 10)


def columns(df: pd.DataFrame, x: str, y: str, series: str, text: str, height: int = 260) -> alt.Chart:
    """Grouped columns for a few series over a few periods."""
    order = list(dict.fromkeys(df[series]))
    chart = alt.Chart(df).mark_bar(cornerRadiusEnd=4).encode(
        x=alt.X(f"{x}:O", title=None, sort=None, axis=alt.Axis(labelAngle=0, ticks=False),
                scale=alt.Scale(paddingInner=0.35)),
        xOffset=alt.XOffset(f"{series}:N", sort=order, scale=alt.Scale(paddingInner=0.12)),
        y=alt.Y(f"{y}:Q", title=None, axis=alt.Axis(labelExpr=DECIMAL_COMMA, tickCount=5)),
        color=alt.Color(f"{series}:N", title=None, scale=alt.Scale(domain=order, range=SERIES[: len(order)]),
                        legend=alt.Legend(orient="top", symbolType="square")),
        tooltip=[alt.Tooltip(f"{x}:O", title="Tháng"), alt.Tooltip(f"{series}:N", title="Chỉ số"),
                 alt.Tooltip(f"{text}:N", title="Giá trị")],
    )
    return _finish(chart, height)


def heatmap(df: pd.DataFrame, x: str, y: str, value: str, text: str, *, x_title: str) -> alt.LayerChart:
    """Triangle of values, from light (low) to dark (high)."""
    top = float(df[value].max())
    base = alt.Chart(df).encode(
        x=alt.X(f"{x}:O", title=x_title, axis=alt.Axis(labelAngle=0, ticks=False, domain=False)),
        y=alt.Y(f"{y}:O", title=None, sort=None, axis=alt.Axis(ticks=False, domain=False)),
        tooltip=[alt.Tooltip(f"{y}:O", title="Tháng giải ngân"), alt.Tooltip(f"{x}:O", title=x_title),
                 alt.Tooltip(f"{text}:N", title="Tỷ lệ")],
    )
    cells = base.mark_rect(stroke="white", strokeWidth=2, cornerRadius=3).encode(
        color=alt.Color(f"{value}:Q", scale=alt.Scale(range=RAMP, domain=[0, top]), legend=None))
    labels = base.mark_text(fontSize=11).encode(
        text=f"{text}:N", color=alt.condition(alt.datum[value] > top * 0.85, alt.value("#ffffff"), alt.value(INK)))
    return _finish(cells + labels, 26 * df[y].nunique() + 40)


def _finish(chart, height: int):
    return (
        chart.properties(height=height, width="container")
        .configure(font=FONT, background="#ffffff")
        .configure_view(stroke=None)
        .configure_axis(labelColor=MUTED, titleColor=MUTED, gridColor=GRID, domainColor=AXIS, tickColor=AXIS,
                        labelFontSize=12, titleFontSize=12, titleFontWeight="normal")
        .configure_axisY(domain=False, ticks=False)
        .configure_legend(labelColor=MUTED, labelFontSize=12)
    )
