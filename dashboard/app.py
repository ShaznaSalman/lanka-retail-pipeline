"""
Lanka Retail dashboard (Streamlit).

    streamlit run dashboard/app.py

Reads the read-only serving snapshot written at the end of every pipeline run (pipeline/serving.py). If there is
none (for example on Streamlit Community Cloud), it falls back to the demo snapshot in dashboard/demo/.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from pipeline.config import get_settings  # noqa: E402

DEMO_DB = Path(__file__).resolve().parent / "demo" / "lanka_retail_serving.duckdb"

# data palette: dark-mode steps, validated against the #191919 surface (see docs/dashboard.md)
BLUE, ORANGE, AQUA, YELLOW, MAGENTA = "#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b"
RED = "#eb6263"
SURFACE, TEXT, MUTED, GRID = "#191919", "#efefef", "#9c9c9c", "#2c2c2c"
SEQUENTIAL = ["#0e3d7e", "#1b64be", "#338ced", "#84b9f3", "#cce3fd"]

st.set_page_config(page_title="Lanka Retail", page_icon=":material/storefront:", layout="wide")


@alt.theme.register("lanka", enable=True)
def _theme() -> alt.theme.ThemeConfig:
    return {
        "config": {
            "background": SURFACE,
            "view": {"stroke": None},
            "font": "sans-serif",
            "axis": {
                "gridColor": GRID,
                "domain": False,
                "tickColor": GRID,
                "labelColor": MUTED,
                "titleColor": MUTED,
                "labelFontSize": 12,
                "titleFontSize": 12,
                "titleFontWeight": "normal",
            },
            "legend": {"labelColor": TEXT, "titleColor": MUTED, "orient": "top", "labelFontSize": 12},
            "title": {"color": TEXT, "anchor": "start", "fontSize": 14, "fontWeight": "normal"},
            "line": {"strokeWidth": 2},
            "bar": {"cornerRadiusEnd": 4},
        }
    }


# ---------------------------------------------------------------- data
def _db_path() -> Path:
    if os.environ.get("SERVING_DB_PATH") or get_settings().serving_path.exists():
        return get_settings().serving_path
    return DEMO_DB


@st.cache_data(show_spinner=False)
def _query(sql: str, mtime: float, params: tuple = ()) -> pd.DataFrame:
    with duckdb.connect(str(_db_path()), read_only=True) as con:
        df = con.execute(sql, list(params)).df()
    for c in df.columns:  # DECIMAL columns arrive as objects
        values = df[c].dropna()
        if df[c].dtype == object and len(values) and type(values.iloc[0]).__name__ == "Decimal":
            df[c] = df[c].astype(float)
    return df


def q(sql: str, *params) -> pd.DataFrame:
    path = _db_path()
    if not path.exists():
        st.error("No data yet. Run the pipeline (`lanka-pipeline backfill --start 2025-01-01`) and reload.")
        st.stop()
    return _query(sql, path.stat().st_mtime, params)


def lkr(x: float) -> str:
    if abs(x) >= 1e8:
        return f"LKR {x / 1e6:,.0f}M"
    return f"LKR {x / 1e6:,.1f}M" if abs(x) >= 1e6 else f"LKR {x:,.0f}"


def pct_change(now: float, before: float) -> str | None:
    """None (no delta shown) when there is no earlier period to compare with."""
    return f"{(now / before - 1):+.1%}" if before and before == before else None


def show_data(df: pd.DataFrame, label: str = "Show the data") -> None:
    with st.expander(label):
        st.dataframe(df, hide_index=True, width="stretch")


def meta() -> pd.Series:
    return q("SELECT * FROM meta").iloc[0]


def stores() -> pd.DataFrame:
    return q("SELECT store_id, store_name, city FROM stores ORDER BY store_id")


# ---------------------------------------------------------------- pages
def overview() -> None:
    m = meta()
    st.title("Lanka Retail at a glance")
    st.caption(
        f"Ten simulated supermarkets in Sri Lanka · real exchange rates and weather · data through **{m.data_through:%d %b %Y}**"
    )

    k = q("""SELECT sale_date, sum(net_revenue_lkr) AS rev, sum(net_revenue_usd) AS usd, sum(transactions) AS txn,
                    sum(gross_margin_lkr) AS margin
             FROM daily_store_kpis GROUP BY sale_date ORDER BY sale_date""")
    k["sale_date"] = pd.to_datetime(k["sale_date"])
    end = k["sale_date"].max()
    cur = k[k.sale_date > end - pd.Timedelta(days=28)].sum(numeric_only=True)
    prev = k[(k.sale_date <= end - pd.Timedelta(days=28)) & (k.sale_date > end - pd.Timedelta(days=56))].sum(numeric_only=True)

    c = st.columns(5)
    c[0].metric("Net revenue, last 28 days", lkr(cur.rev), pct_change(cur.rev, prev.rev), border=True)
    c[1].metric("In US dollars", f"USD {cur.usd / 1e3:,.0f} k", pct_change(cur.usd, prev.usd), border=True)
    c[2].metric("Receipts", f"{cur.txn:,.0f}", pct_change(cur.txn, prev.txn), border=True)
    has_prev = bool(prev.txn)
    c[3].metric("Average basket", f"LKR {cur.rev / cur.txn:,.0f}",
                pct_change(cur.rev / cur.txn, prev.rev / prev.txn) if has_prev else None, border=True)
    c[4].metric("Gross margin", f"{cur.margin / cur.rev:.1%}",
                f"{(cur.margin / cur.rev - prev.margin / prev.rev) * 100:+.1f} pts" if has_prev else None, border=True)
    st.caption("Change against the 28 days before." if has_prev else "Less than 56 days of data: no comparison yet.")

    k["rolling"] = k["rev"].rolling(7, min_periods=1).mean()
    hover = alt.selection_point(fields=["sale_date"], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(k).encode(x=alt.X("sale_date:T", title=None))
    line = base.mark_line(color=BLUE).encode(
        y=alt.Y("rolling:Q", title="Net revenue (LKR), 7-day average", axis=alt.Axis(format="~s"))
    )
    points = (
        base.mark_point(size=80, filled=True, color=BLUE, stroke=SURFACE, strokeWidth=2)
        .encode(
            y="rolling:Q",
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip("sale_date:T", title="Date"),
                alt.Tooltip("rolling:Q", title="7-day average", format=",.0f"),
                alt.Tooltip("rev:Q", title="That day", format=",.0f"),
            ],
        )
        .add_params(hover)
    )
    rule = base.mark_rule(color=MUTED).encode(opacity=alt.condition(hover, alt.value(0.5), alt.value(0))).transform_filter(hover)
    st.altair_chart((line + rule + points).properties(height=300, title="All stores: daily net revenue"), width="stretch")
    st.caption("Peaks in April (Sinhala and Tamil New Year) and December; store S10 opens in June 2025.")

    left, right = st.columns(2)
    by_store = q("""SELECT s.store_id || ' ' || s.store_name AS store, sum(k.net_revenue_lkr) AS rev
                    FROM daily_store_kpis k JOIN stores s USING (store_id)
                    WHERE k.sale_date > (SELECT data_through FROM meta) - 28 GROUP BY ALL ORDER BY rev DESC""")
    bars = alt.Chart(by_store).encode(
        y=alt.Y("store:N", sort="-x", title=None, axis=alt.Axis(labelLimit=220)),
        x=alt.X("rev:Q", title="Net revenue (LKR)", axis=alt.Axis(format="~s")),
    )
    chart = bars.mark_bar(color=BLUE, height={"band": 0.7}).encode(
        tooltip=[alt.Tooltip("store:N", title="Store"), alt.Tooltip("rev:Q", title="Net revenue", format=",.0f")]
    )
    labels = bars.mark_text(align="left", dx=4, color=TEXT).encode(text=alt.Text("rev:Q", format=".3~s"))
    left.altair_chart((chart + labels).properties(height=320, title="Net revenue by store, last 28 days"), width="stretch")

    pnl = q("""SELECT month, sum(operating_profit_lkr) AS profit, sum(net_revenue_lkr) AS rev FROM monthly_pnl
               WHERE month < date_trunc('month', (SELECT data_through FROM meta))
                  OR (SELECT min(month) FROM monthly_pnl) >= date_trunc('month', (SELECT data_through FROM meta))
               GROUP BY month ORDER BY month""")
    pnl["month"] = pd.to_datetime(pnl["month"])
    right.altair_chart(
        alt.Chart(pnl)
        .mark_bar(color=AQUA)
        .encode(
            x=alt.X("yearmonth(month):T", title=None),
            y=alt.Y("profit:Q", title="Operating profit (LKR)", axis=alt.Axis(format="~s")),
            tooltip=[
                alt.Tooltip("yearmonth(month):T", title="Month"),
                alt.Tooltip("profit:Q", title="Operating profit", format=",.0f"),
                alt.Tooltip("rev:Q", title="Net revenue", format=",.0f"),
            ],
        )
        .properties(height=320, title="Operating profit per month, all stores (complete months)"),
        width="stretch",
    )
    show_data(pnl, "Show monthly profit and loss")


def store_explorer() -> None:
    st.title("Store explorer")
    s = stores()
    labels = dict(zip(s.store_id, s.store_id + " · " + s.store_name, strict=True))
    store = st.selectbox("Store", s.store_id, format_func=labels.get)

    k = q("SELECT * FROM daily_store_kpis WHERE store_id = ? ORDER BY sale_date", store)
    k["sale_date"] = pd.to_datetime(k["sale_date"])
    last = k[k.sale_date > k.sale_date.max() - pd.Timedelta(days=28)]
    c = st.columns(4)
    c[0].metric("Net revenue, last 28 days", lkr(last.net_revenue_lkr.sum()), border=True)
    c[1].metric("Receipts per day", f"{last.transactions.mean():,.0f}", border=True)
    c[2].metric(
        "Loyalty members' share of receipts", f"{last.loyalty_transactions.sum() / last.transactions.sum():.0%}", border=True
    )
    c[3].metric("Gross margin", f"{last.gross_margin_lkr.sum() / last.net_revenue_lkr.sum():.1%}", border=True)

    # actuals and forecasts
    m = meta()
    fc = q("SELECT * FROM forecasts WHERE store_id = ?", store)
    fc["forecast_date"] = pd.to_datetime(fc["forecast_date"])
    model_name = m.champion_model
    fc["series"] = fc["method"].map(lambda x: "Model forecast" if x == model_name else "Baseline forecast")
    act = (
        k[k.sale_date > k.sale_date.max() - pd.Timedelta(days=90)][["sale_date", "net_revenue_lkr"]]
        .rename(columns={"sale_date": "date", "net_revenue_lkr": "value"})
        .assign(series="Actual")
    )
    fcl = fc.rename(columns={"forecast_date": "date", "net_revenue_lkr_forecast": "value"})[["date", "value", "series"]]
    data = pd.concat([act, fcl])
    domain, rng = ["Actual", "Model forecast", "Baseline forecast"], [BLUE, ORANGE, AQUA]
    color = alt.Color("series:N", scale=alt.Scale(domain=domain, range=rng), title=None)
    band = (
        alt.Chart(fc[fc.series == "Model forecast"])
        .mark_area(color=ORANGE, opacity=0.18)
        .encode(x="forecast_date:T", y="lower_80:Q", y2="upper_80:Q")
    )
    hover = alt.selection_point(fields=["date"], nearest=True, on="pointerover", empty=False)
    lines = (
        alt.Chart(data)
        .mark_line()
        .encode(
            x=alt.X("date:T", title=None),
            y=alt.Y("value:Q", title="Net revenue (LKR)", axis=alt.Axis(format="~s")),
            color=color,
            strokeDash=alt.condition(alt.datum.series == "Baseline forecast", alt.value([5, 4]), alt.value([1, 0])),
        )
    )
    pts = (
        alt.Chart(data)
        .mark_point(size=70, filled=True, stroke=SURFACE, strokeWidth=2)
        .encode(
            x="date:T",
            y="value:Q",
            color=color,
            opacity=alt.condition(hover, alt.value(1), alt.value(0)),
            tooltip=[
                alt.Tooltip("date:T", title="Date"),
                alt.Tooltip("series:N", title="Series"),
                alt.Tooltip("value:Q", title="Net revenue", format=",.0f"),
            ],
        )
        .add_params(hover)
    )
    st.altair_chart((band + lines + pts).properties(height=340, title="Last 90 days and the next 28"), width="stretch")
    st.caption(
        "The shaded band is the model's 80 % interval. The model is used only because it beat the baseline "
        "in a year-long backtest (see *Forecast model*). Daily swings the model cannot know in advance come "
        "mostly from rain."
    )

    left, right = st.columns(2)
    h = q("SELECT * FROM hourly_traffic WHERE store_id = ? AND sale_hour BETWEEN 8 AND 21", store)
    days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    h["day"] = h["iso_day_of_week"].map(lambda d: days[d - 1])
    left.altair_chart(
        alt.Chart(h)
        .mark_rect(stroke=SURFACE, strokeWidth=2, cornerRadius=3)
        .encode(
            x=alt.X("sale_hour:O", title="Hour", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("day:N", sort=days, title=None, axis=alt.Axis(labelOverlap=False)),
            color=alt.Color("avg_receipts:Q", scale=alt.Scale(range=SEQUENTIAL), title="Receipts per hour",
                            legend=alt.Legend(orient="right", gradientLength=160)),
            tooltip=[
                alt.Tooltip("day:N", title="Day"),
                alt.Tooltip("sale_hour:O", title="Hour"),
                alt.Tooltip("avg_receipts:Q", title="Average receipts", format=".1f"),
            ],
        )
        .properties(height=300, title="When shoppers come (last 13 weeks)"),
        width="stretch",
    )

    cat = q(
        """SELECT category, sum(net_sales_lkr) AS sales, sum(gross_margin_lkr) / sum(net_sales_lkr) AS margin
               FROM category_monthly WHERE store_id = ?
                 AND month >= date_trunc('month', (SELECT data_through FROM meta)) - INTERVAL 2 MONTH
               GROUP BY category""",
        store,
    )
    b = alt.Chart(cat).encode(
        y=alt.Y("category:N", sort="-x", title=None), x=alt.X("sales:Q", title="Net sales (LKR)", axis=alt.Axis(format="~s"))
    )
    right.altair_chart(
        (
            b.mark_bar(color=BLUE, height={"band": 0.7}).encode(
                tooltip=[
                    alt.Tooltip("category:N", title="Category"),
                    alt.Tooltip("sales:Q", title="Net sales", format=",.0f"),
                    alt.Tooltip("margin:Q", title="Gross margin", format=".1%"),
                ]
            )
            + b.mark_text(align="left", dx=4, color=TEXT).encode(text=alt.Text("sales:Q", format=".3~s"))
        ).properties(height=300, title="Sales by category (this month and the two before)"),
        width="stretch",
    )
    show_data(k.sort_values("sale_date", ascending=False), "Show daily KPIs for this store")


def customers_payments() -> None:
    st.title("Customers and payments")
    pay = q("""WITH m AS (SELECT month, payment_method, sum(receipts) AS receipts FROM payment_monthly GROUP BY ALL)
               SELECT *, receipts / sum(receipts) OVER (PARTITION BY month) AS share FROM m
               WHERE month < date_trunc('month', (SELECT data_through FROM meta))
                  OR (SELECT min(month) FROM payment_monthly) >= date_trunc('month', (SELECT data_through FROM meta))
               ORDER BY month""")
    pay["month"] = pd.to_datetime(pay["month"])
    order = ["Cash", "Card", "LankaQR", "Mobile wallet"]
    pay["order"] = pay["payment_method"].map(order.index)
    st.altair_chart(
        alt.Chart(pay)
        .mark_area(stroke=SURFACE, strokeWidth=2)
        .encode(
            x=alt.X("yearmonth(month):T", title=None),
            y=alt.Y("share:Q", stack="normalize", title="Share of receipts", axis=alt.Axis(format="%")),
            color=alt.Color("payment_method:N", scale=alt.Scale(domain=order, range=[BLUE, ORANGE, AQUA, YELLOW]), title=None),
            order="order:Q",
            tooltip=[
                alt.Tooltip("yearmonth(month):T", title="Month"),
                alt.Tooltip("payment_method:N", title="Method"),
                alt.Tooltip("share:Q", title="Share", format=".1%"),
                alt.Tooltip("receipts:Q", title="Receipts", format=","),
            ],
        )
        .properties(height=320, title="How shoppers pay: cash gives way to LankaQR"),
        width="stretch",
    )
    first, last = pay.month.min(), pay.month.max()
    f = pay.set_index(["month", "payment_method"])["share"]
    st.caption(
        f"Cash: {f[(first, 'Cash')]:.0%} of receipts in {first:%b %Y}, {f[(last, 'Cash')]:.0%} in {last:%b %Y}. "
        f"LankaQR: {f[(first, 'LankaQR')]:.0%} → {f[(last, 'LankaQR')]:.0%}."
    )

    seg = q("""SELECT segment, sum(members) AS members, sum(net_sales_lkr) AS sales,
                      sum(avg_receipts * members) / sum(members) AS receipts,
                      sum(avg_recency_days * members) / sum(members) AS recency
               FROM customer_segments GROUP BY segment ORDER BY sales DESC""")
    st.subheader("Loyalty members by segment")
    st.caption(
        "Recency, frequency and spend scored in quintiles. Only segment totals leave the warehouse; "
        "no individual customer is visible here."
    )
    left, right = st.columns(2)
    for col, field, title, color in ((left, "members", "Members", BLUE), (right, "sales", "Lifetime net sales (LKR)", AQUA)):
        b = alt.Chart(seg).encode(
            y=alt.Y("segment:N", sort=list(seg.segment), title=None),
            x=alt.X(f"{field}:Q", title=title, axis=alt.Axis(format="~s")),
        )
        col.altair_chart(
            (
                b.mark_bar(color=color, height={"band": 0.7}).encode(
                    tooltip=[
                        alt.Tooltip("segment:N", title="Segment"),
                        alt.Tooltip("members:Q", title="Members", format=","),
                        alt.Tooltip("sales:Q", title="Net sales", format=",.0f"),
                        alt.Tooltip("receipts:Q", title="Receipts per member", format=".1f"),
                        alt.Tooltip("recency:Q", title="Days since last visit", format=".0f"),
                    ]
                )
                + b.mark_text(align="left", dx=4, color=TEXT).encode(text=alt.Text(f"{field}:Q", format=".3~s"))
            ).properties(height=240),
            width="stretch",
        )
    show_data(seg)


def weather() -> None:
    st.title("Rain and footfall")
    w = q("SELECT * FROM weather_impact ORDER BY avg_precipitation_mm")
    w["direction"] = w["traffic_vs_normal"].map(lambda v: "Above normal" if v >= 0 else "Below normal")
    b = alt.Chart(w).encode(
        x=alt.X("rain_band:N", sort=list(w.rain_band), title=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("traffic_vs_normal:Q", title="Receipts vs normal", axis=alt.Axis(format="+%")),
    )
    bars = b.mark_bar(cornerRadiusEnd=4, width={"band": 0.6}).encode(
        color=alt.Color("direction:N", scale=alt.Scale(domain=["Above normal", "Below normal"], range=[BLUE, RED]), title=None),
        tooltip=[
            alt.Tooltip("rain_band:N", title="Rain"),
            alt.Tooltip("store_days:Q", title="Store-days", format=","),
            alt.Tooltip("avg_precipitation_mm:Q", title="Average rain (mm)"),
            alt.Tooltip("traffic_vs_normal:Q", title="Receipts vs normal", format="+.1%"),
        ],
    )
    text = b.mark_text(dy=alt.expr("datum.traffic_vs_normal < 0 ? 12 : -8"), color=TEXT).encode(
        text=alt.Text("traffic_vs_normal:Q", format="+.0%")
    )
    zero = alt.Chart(pd.DataFrame({"y": [0]})).mark_rule(color=MUTED).encode(y="y:Q")
    st.altair_chart(
        (bars + text + zero).properties(height=340, title="Store traffic by rain in the store's city"), width="stretch"
    )
    st.info(
        "The weather is real (Open-Meteo), the sales are simulated with a rain effect built in. This chart "
        "shows that the pipeline joins each store's sales to the right city and day; with real POS data the "
        "same model would measure the real effect.",
        icon=":material/info:",
    )
    show_data(w)


def model_page() -> None:
    st.title("Forecast model")
    reg = q("SELECT * FROM model_registry ORDER BY trained_at DESC")
    if reg.empty:
        st.warning("No model trained yet: it needs about 18 months of history. The baseline forecast is used.")
        return
    champ = reg[reg.is_champion]
    r = (champ if not champ.empty else reg).iloc[0]
    st.caption(
        f"Model **{r.model_version}** · {r.algorithm} · trained on {r.train_rows:,} examples up to "
        f"{r.trained_through:%d %b %Y} · {'**champion**' if r.is_champion else 'not promoted'}"
    )
    c = st.columns(4)
    c[0].metric(
        "Daily error (MAPE), model",
        f"{r.mape:.1%}",
        f"{(r.mape - r.baseline_mape) * 100:+.1f} pts vs baseline",
        delta_color="inverse",
        border=True,
    )
    c[1].metric("Daily error, baseline", f"{r.baseline_mape:.1%}", border=True)
    c[2].metric(
        "Weekly-total error, model",
        f"{r.weekly_mape:.1%}",
        f"{(r.weekly_mape / r.baseline_weekly_mape - 1):+.0%} vs baseline {r.baseline_weekly_mape:.1%}",
        delta_color="inverse",
        border=True,
    )
    c[3].metric(
        "80 % interval coverage",
        f"{r.interval_coverage:.0%}",
        border=True,
        help="Share of actual values inside the 80 % interval, on backtest weeks the interval was not "
        "calibrated on. Close to 80 % means the stated uncertainty is honest.",
    )

    bt = q("SELECT * FROM model_backtest WHERE model_version = ? ORDER BY fold_start", r.model_version)
    bt["fold_start"] = pd.to_datetime(bt["fold_start"])
    long = bt.melt(id_vars=["fold_start", "rows"], value_vars=["mape", "baseline_mape"], var_name="series", value_name="err")
    long["series"] = long["series"].map({"mape": "Model", "baseline_mape": "Baseline"})
    color = alt.Color("series:N", scale=alt.Scale(domain=["Model", "Baseline"], range=[BLUE, ORANGE]), title=None)
    base = alt.Chart(long).encode(
        x=alt.X("fold_start:T", title="Forecasts made from (each block = 4 weekly forecasts)"),
        y=alt.Y("err:Q", title="Daily error (MAPE)", axis=alt.Axis(format="%")),
        color=color,
    )
    st.altair_chart(
        (
            base.mark_line()
            + base.mark_point(size=70, filled=True, stroke=SURFACE, strokeWidth=2).encode(
                tooltip=[
                    alt.Tooltip("fold_start:T", title="Block from"),
                    alt.Tooltip("series:N", title="Forecast"),
                    alt.Tooltip("err:Q", title="MAPE", format=".1%"),
                    alt.Tooltip("rows:Q", title="Store-days", format=","),
                ]
            )
        ).properties(height=320, title="Rolling backtest over the last year: lower is better"),
        width="stretch",
    )
    st.caption(
        "Each block retrains the model on data before it only, then forecasts 28 days ahead. "
        "In December 2025 the model was worse: it had no previous December to learn from. "
        "With a year of history (March 2026 onwards) it anticipates the April and seasonal shifts "
        "that the 8-week baseline misses."
    )

    left, right = st.columns([3, 2])
    fi = q("SELECT feature, importance FROM feature_importance WHERE model_version = ? ORDER BY importance DESC", r.model_version)
    names = {
        "dow": "Day of week",
        "month": "Month",
        "day_of_month": "Day of month",
        "horizon": "Days ahead",
        "is_weekend": "Weekend",
        "is_new_year_season": "New Year season",
        "is_december": "December",
        "wd_ratio": "Weekday average (8 weeks)",
        "mean7_ratio": "Last 7 days vs 28",
        "mean56_ratio": "Last 56 days vs 28",
        "yoy_ratio": "Same time last year",
        "size_factor": "Store size",
        "store_age_days": "Store age",
        "store_code": "Store",
    }
    fi["feature"] = fi["feature"].map(names).fillna(fi["feature"])
    left.altair_chart(
        alt.Chart(fi[fi.importance > 0])
        .mark_bar(color=BLUE, height={"band": 0.7})
        .encode(
            y=alt.Y("feature:N", sort="-x", title=None),
            x=alt.X("importance:Q", title="Increase in error when shuffled"),
            tooltip=[alt.Tooltip("feature:N", title="Feature"), alt.Tooltip("importance:Q", title="Importance", format=".4f")],
        )
        .properties(height=260, title="What the model relies on (permutation importance, last block)"),
        width="stretch",
    )
    right.markdown("""
**How a model gets used**

1. Retrained every week on all history.
2. Scored against the baseline on the same 13 blocks of the last year.
3. Promoted only if it is better daily **and** at least 10 % better on weekly totals.
4. Otherwise the previous champion, or the baseline, keeps serving forecasts.

Every version is kept in `ml.model_registry` with its metrics.
""")
    show_data(reg.drop(columns=["features", "params"], errors="ignore"), "Show all model versions")


def pipeline_health() -> None:
    st.title("Pipeline health")
    m = meta()
    files = q("SELECT source, status, sum(files) AS files, sum(rows) AS rows FROM file_summary GROUP BY ALL")
    runs = q("SELECT * FROM pipeline_runs ORDER BY started_at DESC")
    quar = q("SELECT sum(rows) AS n FROM quarantine_monthly").n.iloc[0]
    dbt = q("""SELECT count(*) FILTER (WHERE status = 'pass') AS passed, count(*) AS total FROM dq_results
               WHERE dataset = 'dbt'
                 AND run_id = (SELECT run_id FROM dq_results WHERE dataset = 'dbt' ORDER BY checked_at DESC LIMIT 1)""")
    st.caption(f"Snapshot published {m.published_at:%d %b %Y, %H:%M}")
    c = st.columns(4)
    c[0].metric("Data through", f"{m.data_through:%d %b %Y}", border=True)
    loaded = files[(files.source == "sales_lines") & (files.status == "loaded")].files.sum()
    rejected = files[files.status == "rejected"].files.sum()
    c[1].metric(f"Store files loaded ({int(rejected)} rejected)", f"{int(loaded):,}", border=True)
    c[2].metric("Rows quarantined", f"{quar:,.0f}", border=True)
    if not dbt.empty and dbt.total.iloc[0]:
        c[3].metric("dbt tests passed, last build", f"{dbt.passed.iloc[0]} of {dbt.total.iloc[0]}", border=True)

    dur = runs.groupby("task", as_index=False).agg(
        median_s=("duration_s", "median"), runs=("task", "size"), failed=("status", lambda s: int((s == "failed").sum()))
    )
    order = [
        "extract_apis",
        "simulate_store_exports",
        "ingest_files",
        "validate",
        "dbt_build",
        "post_load_checks",
        "train_model",
        "forecast_revenue",
        "publish_serving",
    ]
    dur = dur[dur.task.isin(order)]
    daily = dur[dur.runs >= 5]  # one-off backfill steps would dwarf the nightly ones
    b = alt.Chart(daily).encode(y=alt.Y("task:N", sort=order, title=None), x=alt.X("median_s:Q", title="Median seconds"))
    left, right = st.columns(2)
    left.altair_chart(
        (
            b.mark_bar(color=BLUE, height={"band": 0.6}).encode(
                tooltip=[
                    alt.Tooltip("task:N", title="Task"),
                    alt.Tooltip("median_s:Q", title="Median seconds", format=".2f"),
                    alt.Tooltip("runs:Q", title="Runs"),
                    alt.Tooltip("failed:Q", title="Failed"),
                ]
            )
            + b.mark_text(align="left", dx=4, color=TEXT).encode(text=alt.Text("median_s:Q", format=".2f"))
        ).properties(height=220, title="Per-day tasks: median run time"),
        width="stretch",
    )
    once = dur[(dur.runs < 5) & dur.median_s.notna()].sort_values("task", key=lambda t: t.map(order.index))
    if len(once):
        left.caption(
            "Steps that run once per backfill or per night: "
            + ", ".join(f"{t} {v:,.1f} s" for t, v in zip(once.task, once.median_s, strict=True))
            + ". The backfill's extract_apis fetched two years of API history in one go; "
            "a nightly run takes about 37 seconds end to end (docs/performance.md)."
        )

    qm = q("SELECT month, rules_broken, rows AS quarantined FROM quarantine_monthly")

    def reason(r: str) -> str:
        for key, label in (
            ("sku_present", "Missing SKU"),
            ("sku_in_catalogue", "Unknown SKU"),
            ("sold_at_valid", "Impossible timestamp"),
            ("quantity", "Zero or invalid quantity"),
            ("price_near", "Price far from list price"),
            ("sold_on_business_date", "Sale on another day"),
        ):
            if key in r:
                return label
        return "Other"

    qm["reason"] = qm["rules_broken"].map(reason)
    qm = qm.groupby([pd.to_datetime(qm["month"]), "reason"], as_index=False)["quarantined"].sum()
    reasons = list(qm.groupby("reason")["quarantined"].sum().sort_values(ascending=False).index)
    qm["order"] = qm["reason"].map(reasons.index)
    palette = [BLUE, ORANGE, AQUA, YELLOW, MAGENTA, "#9887ef", RED][: len(reasons)]
    right.altair_chart(
        alt.Chart(qm)
        .mark_bar(stroke=SURFACE, strokeWidth=1)
        .encode(
            x=alt.X("yearmonth(month):T", title=None),
            y=alt.Y("quarantined:Q", title="Rows quarantined"),
            color=alt.Color(
                "reason:N",
                sort=reasons,
                scale=alt.Scale(domain=reasons, range=palette),
                title=None,
                legend=alt.Legend(orient="bottom", columns=2, labelLimit=250),
            ),
            order="order:Q",
            tooltip=[
                alt.Tooltip("yearmonth(month):T", title="Month"),
                alt.Tooltip("reason:N", title="Reason"),
                alt.Tooltip("quarantined:Q", title="Rows", format=","),
            ],
        )
        .properties(height=360, title="Why rows were quarantined"),
        width="stretch",
    )

    st.subheader("Data-quality warnings and failures, last 14 days")
    dq = q("""SELECT logical_date, dataset, check_name, status, details FROM dq_results
              WHERE status <> 'pass' AND logical_date > (SELECT max(logical_date) FROM dq_results) - 14
              ORDER BY logical_date DESC, status""")
    dq["logical_date"] = pd.to_datetime(dq["logical_date"]).dt.date
    dq["status"] = dq["status"].map({"warn": "⚠ warning", "fail": "✖ failed"}).fillna(dq["status"])
    st.dataframe(dq, hide_index=True, width="stretch")
    st.subheader("Latest alerts")
    st.dataframe(
        q("SELECT raised_at, level, title, body FROM alerts ORDER BY raised_at DESC LIMIT 20"), hide_index=True, width="stretch"
    )
    show_data(runs.head(200), "Show recent task runs")


def about() -> None:
    st.title("About this project")
    st.markdown("""
A production-style data pipeline for a fictional chain of ten supermarkets in Sri Lanka.

* **Simulated:** store sales and loyalty members. No real company's data is used. The simulation includes
  duplicates, bad prices, late files, a schema change and a broken export, so the pipeline has real problems to catch.
* **Real:** daily USD/LKR exchange rates ([currency-api](https://github.com/fawazahmed0/exchange-api)) and daily
  weather for each store's city ([Open-Meteo](https://open-meteo.com/)).

**How the numbers get here:** store files and APIs → data contracts and quality checks → DuckDB warehouse
(Bronze, Silver, Gold) built with dbt → forecasting model → a read-only snapshot that this dashboard and the
REST API read. Airflow runs it nightly; GitHub Actions tests it on every change.

Source code and documentation: [github.com/ShaznaSalman/lanka-retail-pipeline](https://github.com/ShaznaSalman/lanka-retail-pipeline)
""")
    if _db_path() == DEMO_DB:
        st.caption("Showing the demo snapshot bundled with the repository.")


PAGES = ["overview", "store_explorer", "customers_payments", "weather", "model_page", "pipeline_health", "about"]
_only = os.environ.get("LANKA_DASHBOARD_PAGE")  # lets the tests render one page directly
if _only in PAGES:
    globals()[_only]()
    st.stop()

pages = st.navigation(
    {
        "Business": [
            st.Page(overview, title="Overview", icon=":material/dashboard:", default=True),
            st.Page(store_explorer, title="Store explorer", icon=":material/storefront:"),
            st.Page(customers_payments, title="Customers and payments", icon=":material/group:"),
            st.Page(weather, title="Rain and footfall", icon=":material/rainy:"),
        ],
        "Data science": [st.Page(model_page, title="Forecast model", icon=":material/insights:")],
        "Operations": [
            st.Page(pipeline_health, title="Pipeline health", icon=":material/monitor_heart:"),
            st.Page(about, title="About", icon=":material/info:"),
        ],
    }
)
pages.run()
