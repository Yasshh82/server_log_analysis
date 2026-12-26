from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st


st.set_page_config(
    page_title="Web Server Log Analytics",
    page_icon="📊",
    layout="wide",
)


PAGES = {
    "Traffic overview": {
        "report": "traffic_summary",
        "kind": "traffic_summary",
        "description": "Request volume, distinct client hosts, and recorded bytes served.",
    },
    "Requests per minute": {
        "report": "traffic_per_minute",
        "kind": "line",
        "x": "minute",
        "y": "requests",
        "description": "Traffic volume grouped into UTC minute buckets.",
    },
    "Peak traffic minute": {
        "report": "peak_traffic_minute",
        "kind": "peak_minute",
        "description": "The minute with the highest request count.",
    },
    "Top endpoints": {
        "report": "top_endpoints",
        "kind": "bar",
        "x": "endpoint",
        "y": "requests",
        "description": "The most frequently requested normalized endpoints.",
    },
    "Hourly traffic": {
        "report": "hourly_traffic",
        "kind": "bar",
        "x": "hour_of_day",
        "y": "requests",
        "description": "Requests grouped by UTC hour of day.",
    },
    "HTTP methods": {
        "report": "method_distribution",
        "kind": "bar",
        "x": "method",
        "y": "requests",
        "description": "Request counts by normalized HTTP method.",
    },
    "Status categories": {
        "report": "status_distribution",
        "kind": "bar",
        "x": "status_category",
        "y": "requests",
        "description": "Request counts by HTTP status category.",
    },
    "Bandwidth by endpoint": {
        "report": "bytes_by_endpoint",
        "kind": "bar",
        "x": "endpoint",
        "y": "total_bytes",
        "description": "Recorded response bytes grouped by endpoint.",
    },
    "HTTP error summary": {
        "report": "error_summary",
        "kind": "error_summary",
        "description": "Overall, client, and server error counts and rates.",
    },
    "Errors by status code": {
        "report": "error_status_codes",
        "kind": "bar",
        "x": "status_code",
        "y": "error_count",
        "description": "Counts of individual 4xx and 5xx status codes.",
    },
    "Endpoint errors": {
        "report": "endpoint_errors",
        "kind": "endpoint_errors",
        "description": "Endpoints with the most 404 and 500 responses.",
    },
    "Server error rate": {
        "report": "server_error_rate_per_minute",
        "kind": "line",
        "x": "minute",
        "y": "server_error_rate_percent",
        "description": "Per-minute 5xx response rate.",
    },
    "Suspicious activity": {
        "report": "suspicious_activity",
        "kind": "table",
        "description": "Rule matches from the configured activity detector.",
    },
    "Data quality review": {
        "report": "review_records",
        "kind": "table",
        "description": "Malformed records, invalid timestamps, and invalid status codes.",
    },
}


@st.cache_data(show_spinner=False)
def load_report(reports_dir: str, report_name: str) -> pd.DataFrame:
    report_path = Path(reports_dir).expanduser() / report_name
    part_files = sorted(report_path.glob("part-*.csv"))
    frames: list[pd.DataFrame] = []
    for part_file in part_files:
        try:
            frames.append(pd.read_csv(part_file))
        except pd.errors.EmptyDataError:
            continue

    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def show_summary_metrics(row: pd.Series, fields: list[tuple[str, str, bool]]) -> None:
    columns = st.columns(len(fields))
    for column, (field, label, is_percent) in zip(columns, fields):
        value = row.get(field, 0)
        if pd.isna(value):
            display = "—"
        elif is_percent:
            display = f"{float(value):.2f}%"
        else:
            display = f"{float(value):,.0f}"
        column.metric(label, display)


def render_page(title: str, page: dict[str, str], frame: pd.DataFrame) -> None:
    st.title(title)
    st.caption(page["description"])

    if frame.empty:
        st.info("No report rows are available yet. Run the Scala Spark pipeline to generate reports.")
        st.code('sbt "runMain loganalytics.Main"', language="powershell")
    else:
        kind = page["kind"]
        if kind == "traffic_summary":
            show_summary_metrics(
                frame.iloc[0],
                [
                    ("total_requests", "Total requests", False),
                    ("distinct_clients", "Distinct client hosts", False),
                    ("total_bytes_served", "Recorded bytes served", False),
                ],
            )
        elif kind == "error_summary":
            show_summary_metrics(
                frame.iloc[0],
                [
                    ("errors", "4xx + 5xx errors", False),
                    ("error_rate_percent", "Overall error rate", True),
                    ("client_errors", "4xx errors", False),
                    ("client_error_rate_percent", "4xx rate", True),
                    ("server_errors", "5xx errors", False),
                    ("server_error_rate_percent", "5xx rate", True),
                    ("total_404", "404 responses", False),
                    ("total_500", "500 responses", False),
                ],
            )
        elif kind == "peak_minute":
            row = frame.iloc[0]
            left, right = st.columns(2)
            left.metric("Peak minute (UTC)", str(row.get("minute", "—")))
            right.metric("Requests", f"{float(row.get('requests', 0)):,.0f}")
        elif kind == "line":
            chart_frame = frame[[page["x"], page["y"]]].copy()
            chart_frame[page["x"]] = pd.to_datetime(chart_frame[page["x"]], errors="coerce")
            chart_frame = chart_frame.dropna(subset=[page["x"]]).set_index(page["x"])
            st.line_chart(chart_frame[page["y"]])
        elif kind == "bar":
            chart_frame = frame[[page["x"], page["y"]]].copy()
            chart_frame = chart_frame.set_index(page["x"])
            st.bar_chart(chart_frame[page["y"]])
        elif kind == "endpoint_errors":
            chart_frame = frame.copy()
            chart_frame["endpoint_status"] = (
                chart_frame["endpoint"].astype(str)
                + " ("
                + chart_frame["status_code"].astype(str)
                + ")"
            )
            st.bar_chart(chart_frame.set_index("endpoint_status")["error_count"])

        st.subheader("Report data")
        st.dataframe(frame, use_container_width=True, hide_index=True)

    csv_bytes = frame.to_csv(index=False).encode("utf-8")
    st.download_button(
        "Download this page as CSV",
        data=csv_bytes,
        file_name=f"{page['report']}.csv",
        mime="text/csv",
        disabled=frame.empty,
        key=f"download_{page['report']}",
    )


st.sidebar.title("Web Log Analytics")
reports_dir = st.sidebar.text_input("Reports directory", value="output/reports")
st.sidebar.button("Refresh report data", on_click=load_report.clear)
selected_page = st.sidebar.radio("Analysis", list(PAGES.keys()))
page = PAGES[selected_page]
report = load_report(reports_dir, page["report"])
render_page(selected_page, page, report)
