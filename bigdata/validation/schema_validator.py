"""Schema validation, missing value, duplicate, and data quality profiling."""
from __future__ import annotations
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq

CATEGORY_REQUIRED_ANY = {
    "daily_port_activity": [{"portid", "port_id", "portname", "port_name"}, {"date", "year"}, {"portcalls", "port_calls", "vessel_calls"}],
    "chokepoint_activity": [{"portid", "chokepoint_id", "portname", "chokepoint_name"}, {"date", "year"}, {"n_total", "transit_calls", "total"}],
    "port_performance": [{"port_name", "portname", "port"}, {"score", "cppi_score", "rank", "cppi_rank", "value", "obs_value"}],
    "shipping_connectivity": [{"country", "country_iso3", "ref_area", "port_name", "from_name"}, {"value", "lsci", "obs_value", "plsci", "distance"}],
    "port_reference": [{"portid", "port_id", "portname", "port_name"}, {"lat", "latitude"}, {"lon", "longitude"}],
    "geographic_port_location": [{"portid", "port_id", "portname", "port_name"}, {"lat", "latitude"}, {"lon", "longitude"}],
    "maritime_connections": [{"from_id", "from_name"}, {"to_id", "to_name"}],
}


def load_dataframe_preview(file_path: str | Path, file_format: str | None = None, max_rows: int | None = None) -> pd.DataFrame:
    """Read CSV, Excel, JSON/GeoJSON, or Parquet into a pandas DataFrame for inspection."""
    path = Path(file_path)
    fmt = (file_format or path.suffix.lstrip(".")).lower()

    if fmt == "csv":
        return pd.read_csv(path, nrows=max_rows, low_memory=False)
    if fmt in ("xlsx", "xls"):
        return pd.read_excel(path, nrows=max_rows)
    if fmt == "parquet":
        tbl = pq.read_table(path)
        df = tbl.to_pandas()
        return df.head(max_rows) if max_rows else df
    if fmt in ("json", "geojson"):
        import json
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict) and "features" in raw:
            rows = []
            for feat in raw["features"]:
                props = dict(feat.get("properties") or feat.get("attributes") or {})
                geom = feat.get("geometry") or {}
                coords = geom.get("coordinates") if isinstance(geom, dict) else None
                if isinstance(coords, (list, tuple)) and len(coords) >= 2 and isinstance(coords[0], (int, float)):
                    props.setdefault("lon", coords[0])
                    props.setdefault("lat", coords[1])
                rows.append(props)
            df = pd.DataFrame(rows)
        elif isinstance(raw, dict) and "value" in raw and isinstance(raw["value"], list):
            df = pd.DataFrame(raw["value"])
        elif isinstance(raw, list):
            df = pd.DataFrame(raw)
        else:
            df = pd.json_normalize(raw)
        return df.head(max_rows) if max_rows else df
    raise ValueError(f"Unsupported dataset format: {fmt}")


def profile_dataset(file_path: str | Path, category: str = "other", file_format: str | None = None) -> dict:
    """Compute genuine row count, column types, missing values, duplicates, and schema validation."""
    df = load_dataframe_preview(file_path, file_format=file_format)
    row_count = int(len(df))
    col_count = int(len(df.columns))
    missing_by_col = {str(col): int(df[col].isna().sum()) for col in df.columns}
    total_missing = int(sum(missing_by_col.values()))
    duplicate_count = int(df.duplicated().sum()) if row_count > 0 else 0

    dtypes = {str(col): str(df[col].dtype) for col in df.columns}
    lower_cols = {str(c).strip().lower() for c in df.columns}

    # Check required column groups for the chosen category
    required_groups = CATEGORY_REQUIRED_ANY.get(category, [])
    missing_groups = []
    for grp in required_groups:
        if not (lower_cols & grp):
            missing_groups.append(sorted(grp))

    date_start = None
    date_end = None
    for candidate in ("date", "obs_date", "reporting_date", "time_period"):
        for col in df.columns:
            if str(col).strip().lower() == candidate:
                parsed = pd.to_datetime(df[col], errors="coerce").dropna()
                if not parsed.empty:
                    date_start = parsed.min().date().isoformat()
                    date_end = parsed.max().date().isoformat()
                    break
        if date_start:
            break

    return {
        "row_count": row_count,
        "column_count": col_count,
        "missing_value_count": total_missing,
        "duplicate_row_count": duplicate_count,
        "columns": [str(c) for c in df.columns],
        "dtypes": dtypes,
        "missing_by_column": missing_by_col,
        "validation_passed": len(missing_groups) == 0 and row_count > 0,
        "missing_required_column_groups": missing_groups,
        "date_coverage_start": date_start,
        "date_coverage_end": date_end,
    }
