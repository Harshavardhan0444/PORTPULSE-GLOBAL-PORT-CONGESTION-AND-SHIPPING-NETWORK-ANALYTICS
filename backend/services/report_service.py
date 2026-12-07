"""Maritime Intelligence Report Generator (PDF with embedded charts, CSV, and Excel)."""
from __future__ import annotations
import io
from datetime import datetime, timezone
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import Image as RLImage, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle
from backend.models import Dataset, ProcessingJob
from bigdata.analytics.engine import PortPulseAnalyticsEngine

REPORT_TITLES = {
    "global_port_activity": "Global Port Activity Report",
    "port_congestion": "Port Congestion Indicator Report (Activity Pressure Index)",
    "port_performance": "Port Performance Report (World Bank CPPI)",
    "shipping_connectivity": "Shipping Connectivity Report (UNCTAD LSCI & Maritime Links)",
    "chokepoint_activity": "Chokepoint Activity Report",
    "import_export": "Import and Export Analysis Report (AIS Trade Estimates)",
    "port_comparison": "Multi-Port Comparison Report",
    "big_data_processing": "Big Data Processing & Pipeline Execution Report",
}


def _collect_report_data(report_type: str, filters: dict, engine: PortPulseAnalyticsEngine) -> tuple[pd.DataFrame, dict, str]:
    """Fetch actual calculated values from processed datasets or job metadata."""
    if report_type == "global_port_activity":
        summary = engine.get_dashboard_summary(filters)
        top = engine.get_top_ports(filters, limit=25)
        df = pd.DataFrame(top)
        return df, summary, "IMF PortWatch (Daily_Ports_Data + PortWatch_ports_database)"

    if report_type == "port_congestion":
        data = engine.get_congestion_indicators(filters)
        df = pd.DataFrame(data.get("records", []))
        return df, data.get("summary", {}), "IMF PortWatch Daily Port Activity (Port Activity Pressure Index)"

    if report_type == "port_performance":
        data = engine.get_performance_analytics(filters)
        df = pd.DataFrame(data.get("records", []))
        summary = {"total_ports_evaluated": len(df), "note": data.get("metric_note", "")}
        return df, summary, "World Bank & S&P Global Container Port Performance Index (CPPI)"

    if report_type == "shipping_connectivity":
        data = engine.get_connectivity_analytics(filters)
        df = pd.DataFrame(data.get("country_lsci", []))
        summary = {
            "total_lsci_records": data.get("total_lsci_records", 0),
            "total_maritime_connections": data.get("total_connection_records", 0),
        }
        return df, summary, "UNCTAD LSCI (Data360) & IMF PortWatch Maritime Connections"

    if report_type == "chokepoint_activity":
        data = engine.get_chokepoint_analytics(filters)
        df = pd.DataFrame(data.get("ranking", []))
        summary = {"chokepoints_monitored": len(df), "record_count": data.get("record_count", 0)}
        return df, summary, "IMF PortWatch (Daily_Chokepoints_Data + Chokepoints Database)"

    if report_type == "import_export":
        data = engine.get_import_export_analytics(filters)
        df = pd.DataFrame(data.get("by_port", []))
        return df, data.get("totals", {}), "IMF PortWatch AIS Import/Export Estimates"

    if report_type == "port_comparison":
        pids = filters.get("port_ids") or []
        if isinstance(pids, str):
            pids = [p.strip() for p in pids.split(",") if p.strip()]
        data = engine.compare_ports(pids, filters.get("start_date", ""), filters.get("end_date", ""))
        df = pd.DataFrame(data.get("ports", []))
        summary = {"ports_compared": len(df)}
        return df, summary, "Integrated IMF PortWatch + World Bank CPPI + UNCTAD LSCI"

    if report_type == "big_data_processing":
        jobs = ProcessingJob.query.order_by(ProcessingJob.started_at.desc()).limit(50).all()
        rows = [j.to_dict() for j in jobs]
        for r in rows:
            r.pop("metrics_json", None)
        df = pd.DataFrame(rows)
        ds_count = Dataset.query.count()
        summary = {"total_datasets": ds_count, "total_jobs_listed": len(rows)}
        return df, summary, "PortPulse MySQL Job Registry & PySpark Pipeline Logs"

    raise ValueError(f"Unsupported report type: {report_type}")


def _build_chart_png(df: pd.DataFrame, title: str) -> bytes | None:
    if df.empty:
        return None
    # Pick first categorical label col and first numeric metric col
    str_cols = [c for c in df.columns if df[c].dtype == object]
    num_cols = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    if not str_cols or not num_cols:
        return None
    label_col = next((c for c in ["port_name", "chokepoint_name", "country_name", "country", "dataset_name"] if c in str_cols), str_cols[0])
    val_col = next((c for c in ["total_port_calls", "pressure_index_period", "latest_cppi_score", "lsci_value", "total_transits", "total_trade", "output_row_count"] if c in num_cols), num_cols[0])

    top = df[[label_col, val_col]].dropna().head(10)
    if top.empty:
        return None

    fig, ax = plt.subplots(figsize=(7.5, 3.2), dpi=140)
    fig.patch.set_facecolor("#ffffff")
    ax.set_facecolor("#f8fafc")
    labels = [str(x)[:22] for x in top[label_col]][::-1]
    vals = top[val_col].tolist()[::-1]
    ax.barh(labels, vals, color="#0ea5e9")
    ax.set_title(f"{title} — Top {len(top)} by {val_col}", fontsize=10, fontweight="bold", color="#0a192f")
    ax.tick_params(axis="both", labelsize=8, colors="#334155")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    buf = io.BytesIO()
    fig.savefig(buf, format="png")
    plt.close(fig)
    buf.seek(0)
    return buf.read()


def generate_report_file(report_uid: str, report_type: str, export_format: str, filters: dict, processed_dir: Path, reports_dir: Path) -> dict:
    """Generate PDF, CSV, or Excel report and return metadata."""
    reports_dir.mkdir(parents=True, exist_ok=True)
    engine = PortPulseAnalyticsEngine(processed_dir)
    title = REPORT_TITLES.get(report_type, "PortPulse Maritime Intelligence Report")
    df, summary, source_label = _collect_report_data(report_type, filters, engine)
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    ext = export_format.lower()
    out_path = reports_dir / f"{report_uid}_{report_type}.{ext}"

    if ext == "csv":
        header_lines = [
            f"# Title: {title}",
            f"# Generated At: {generated_at}",
            f"# Data Source: {source_label}",
            f"# Filters: {filters}",
        ]
        csv_body = df.to_csv(index=False) if not df.empty else "message\nNo records match the selected filters\n"
        out_path.write_text("\n".join(header_lines) + "\n" + csv_body, encoding="utf-8")

    elif ext == "xlsx":
        with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
            meta_df = pd.DataFrame([
                {"Field": "Report Title", "Value": title},
                {"Field": "Generated At", "Value": generated_at},
                {"Field": "Data Source", "Value": source_label},
                {"Field": "Filters", "Value": str(filters)},
                *[{"Field": f"Summary: {k}", "Value": str(v)} for k, v in summary.items()],
            ])
            meta_df.to_excel(writer, sheet_name="Report_Metadata", index=False)
            (df if not df.empty else pd.DataFrame([{"Notice": "No records match the selected filters"}])).to_excel(
                writer, sheet_name="Analytical_Data", index=False
            )

    elif ext == "pdf":
        doc = SimpleDocTemplate(str(out_path), pagesize=landscape(A4), leftMargin=28, rightMargin=28, topMargin=28, bottomMargin=28)
        styles = getSampleStyleSheet()
        title_style = ParagraphStyle("PortPulseTitle", parent=styles["Title"], textColor=colors.HexColor("#0a192f"), fontSize=18, spaceAfter=6)
        sub_style = ParagraphStyle("PortPulseSub", parent=styles["Normal"], textColor=colors.HexColor("#0284c7"), fontSize=10, spaceAfter=10)
        body_style = ParagraphStyle("PortPulseBody", parent=styles["Normal"], textColor=colors.HexColor("#1e293b"), fontSize=9, spaceAfter=6)

        story = [
            Paragraph(f"PORTPULSE — {title}", title_style),
            Paragraph("Global Maritime Intelligence and Port Analytics", sub_style),
            Paragraph(f"<b>Generated:</b> {generated_at} &nbsp;|&nbsp; <b>Data Source:</b> {source_label}", body_style),
            Paragraph(f"<b>Selected Filters:</b> {filters if filters else 'All Available Records'}", body_style),
            Spacer(1, 8),
        ]

        if summary:
            sum_rows = [["Metric", "Calculated Value"]] + [[str(k).replace("_", " ").title(), str(v)[:100]] for k, v in summary.items() if not isinstance(v, (list, dict))]
            if len(sum_rows) > 1:
                st = Table(sum_rows, colWidths=[2.8 * inch, 6.5 * inch])
                st.setStyle(TableStyle([
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#0a192f")),
                    ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, -1), 8),
                    ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cbd5e1")),
                    ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f8fafc")]),
                ]))
                story.append(st)
                story.append(Spacer(1, 10))

        chart_bytes = _build_chart_png(df, title)
        if chart_bytes:
            story.append(RLImage(io.BytesIO(chart_bytes), width=8.2 * inch, height=3.4 * inch))
            story.append(Spacer(1, 10))

        if not df.empty:
            cols = list(df.columns)[:8]
            t_df = df[cols].head(25).fillna("")
            table_data = [[str(c).replace("_", " ").title() for c in cols]]
            for _, row in t_df.iterrows():
                table_data.append([str(row[c])[:28] for c in cols])
            tbl = Table(table_data, repeatRows=1)
            tbl.setStyle(TableStyle([
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#0f2544")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor("#00d4ff")),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, -1), 7),
                ("GRID", (0, 0), (-1, -1), 0.3, colors.HexColor("#cbd5e1")),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f1f5f9")]),
            ]))
            story.append(tbl)
        else:
            story.append(Paragraph("No processed records matched the selected filters.", body_style))

        doc.build(story)
    else:
        raise ValueError(f"Unsupported export format: {export_format}")

    return {
        "title": title,
        "data_source_summary": source_label,
        "record_count": int(len(df)),
        "file_path": str(out_path),
        "file_size_bytes": out_path.stat().st_size,
    }
