"""Official real-world maritime data collectors for PortPulse.
Collects from IMF PortWatch ArcGIS REST FeatureServer, World Bank CPPI, and UNCTAD Data360/Open Data.
Stores raw files unchanged in datasets/raw/ with complete provenance metadata.
"""
from __future__ import annotations
import json
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
import requests
from bigdata.validation.schema_validator import profile_dataset

ARCGIS_BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services"
CPPI_XLSX_URL = "https://openknowledge.worldbank.org/bitstreams/9cf20807-7dcd-4de7-9de2-fdb2d0589a73/download"
UNCTAD_LSC_API = "https://data360api.worldbank.org/data360/data?DATABASE_ID=UNCTAD_LSC"

HEADERS = {"User-Agent": "PortPulse-Maritime-Analytics/1.0"}


def _save_provenance(raw_file: Path, metadata: dict) -> Path:
    meta_path = raw_file.with_suffix(raw_file.suffix + ".meta.json")
    meta_path.write_text(json.dumps(metadata, indent=2, default=str), encoding="utf-8")
    return meta_path


def _fetch_arcgis_paginated(service_name: str, where: str = "1=1", order_by: str = "ObjectId ASC", max_records: int = 5000, page_size: int = 1000) -> tuple[list[dict], dict]:
    """Discover service metadata and fetch paginated features from ArcGIS FeatureServer."""
    layer_url = f"{ARCGIS_BASE}/{service_name}/FeatureServer/0"
    meta_resp = requests.get(f"{layer_url}?f=json", headers=HEADERS, timeout=25)
    meta_resp.raise_for_status()
    layer_meta = meta_resp.json()
    if "error" in layer_meta:
        raise RuntimeError(f"ArcGIS metadata error for {service_name}: {layer_meta['error']}")

    server_max = min(int(layer_meta.get("maxRecordCount") or page_size), page_size)
    rows: list[dict] = []
    offset = 0
    while len(rows) < max_records:
        batch_limit = min(server_max, max_records - len(rows))
        params = {
            "where": where,
            "outFields": "*",
            "orderByFields": order_by,
            "resultOffset": offset,
            "resultRecordCount": batch_limit,
            "f": "json",
        }
        resp = requests.get(f"{layer_url}/query", params=params, headers=HEADERS, timeout=45)
        resp.raise_for_status()
        payload = resp.json()
        if "error" in payload:
            raise RuntimeError(f"ArcGIS query error for {service_name}: {payload['error']}")
        feats = payload.get("features") or []
        if not feats:
            break
        for feat in feats:
            attrs = dict(feat.get("attributes") or {})
            geom = feat.get("geometry") or {}
            if "x" in geom and "y" in geom:
                attrs.setdefault("geom_lon", geom["x"])
                attrs.setdefault("geom_lat", geom["y"])
            rows.append(attrs)
        if len(feats) < batch_limit and not payload.get("exceededTransferLimit"):
            break
        offset += len(feats)
    return rows, layer_meta


def collect_portwatch_ports_reference(raw_dir: Path, max_records: int = 2500) -> dict:
    """Collect verified global ports reference database from IMF PortWatch."""
    rows, meta = _fetch_arcgis_paginated("PortWatch_ports_database", order_by="portid ASC", max_records=max_records, page_size=1000)
    if not rows:
        raise RuntimeError("IMF PortWatch ports database returned 0 records.")
    df = pd.DataFrame(rows)
    out_file = raw_dir / "imf_portwatch_ports_reference.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="port_reference", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "imf_portwatch_ports_ref",
        "source_name": "IMF PortWatch - Global Ports Database",
        "official_url": "https://portwatch.imf.org/",
        "api_endpoint": f"{ARCGIS_BASE}/PortWatch_ports_database/FeatureServer/0/query",
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "fields": list(df.columns),
        "license": "IMF PortWatch Open Data Terms",
        "service_description": meta.get("description", ""),
    })
    return {
        "name": "IMF PortWatch Global Ports Reference",
        "category": "port_reference",
        "source_code": "imf_portwatch_ports_ref",
        "source_label": "IMF PortWatch (PortWatch_ports_database)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


def collect_portwatch_chokepoints_reference(raw_dir: Path) -> dict:
    """Collect verified maritime chokepoints catalog from IMF PortWatch."""
    rows, meta = _fetch_arcgis_paginated("PortWatch_chokepoints_database", order_by="portid ASC", max_records=200, page_size=200)
    if not rows:
        raise RuntimeError("IMF PortWatch chokepoints database returned 0 records.")
    df = pd.DataFrame(rows)
    out_file = raw_dir / "imf_portwatch_chokepoints_reference.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="geographic_port_location", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "imf_portwatch_chokepoints_ref",
        "source_name": "IMF PortWatch - Maritime Chokepoints Database",
        "official_url": "https://portwatch.imf.org/",
        "api_endpoint": f"{ARCGIS_BASE}/PortWatch_chokepoints_database/FeatureServer/0/query",
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "fields": list(df.columns),
        "license": "IMF PortWatch Open Data Terms",
    })
    return {
        "name": "IMF PortWatch Chokepoints Reference",
        "category": "geographic_port_location",
        "source_code": "imf_portwatch_chokepoints_ref",
        "source_label": "IMF PortWatch (PortWatch_chokepoints_database)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


def collect_portwatch_daily_ports(raw_dir: Path, where: str = "year >= 2024", max_records: int = 8000) -> dict:
    """Collect genuine daily port activity & import/export estimates from IMF PortWatch."""
    rows, _ = _fetch_arcgis_paginated(
        "Daily_Ports_Data",
        where=where,
        order_by="date DESC, portid ASC",
        max_records=max_records,
        page_size=1000,
    )
    if not rows:
        raise RuntimeError("IMF PortWatch Daily_Ports_Data returned 0 records for query.")
    df = pd.DataFrame(rows)
    # Convert ArcGIS epoch ms dates if numeric
    if "date" in df.columns and pd.api.types.is_numeric_dtype(df["date"]):
        df["date"] = pd.to_datetime(df["date"], unit="ms", utc=True).dt.strftime("%Y-%m-%d")
    out_file = raw_dir / "imf_portwatch_daily_ports.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="daily_port_activity", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "imf_portwatch_daily_ports",
        "source_name": "IMF PortWatch - Daily Port Activity & Trade Estimates",
        "official_url": "https://portwatch.imf.org/",
        "api_endpoint": f"{ARCGIS_BASE}/Daily_Ports_Data/FeatureServer/0/query",
        "query_filter": where,
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "date_coverage": [prof.get("date_coverage_start"), prof.get("date_coverage_end")],
        "fields": list(df.columns),
        "units": "portcalls (vessels/day); import & export (metric tons estimate)",
        "license": "IMF PortWatch Open Data Terms",
    })
    return {
        "name": "IMF PortWatch Daily Port Activity",
        "category": "daily_port_activity",
        "source_code": "imf_portwatch_daily_ports",
        "source_label": "IMF PortWatch (Daily_Ports_Data)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


def collect_portwatch_daily_chokepoints(raw_dir: Path, where: str = "year >= 2023", max_records: int = 8000) -> dict:
    """Collect genuine daily maritime chokepoint transit calls from IMF PortWatch."""
    rows, _ = _fetch_arcgis_paginated(
        "Daily_Chokepoints_Data",
        where=where,
        order_by="date DESC, portid ASC",
        max_records=max_records,
        page_size=2000,
    )
    if not rows:
        raise RuntimeError("IMF PortWatch Daily_Chokepoints_Data returned 0 records.")
    df = pd.DataFrame(rows)
    if "date" in df.columns and pd.api.types.is_numeric_dtype(df["date"]):
        df["date"] = pd.to_datetime(df["date"], unit="ms", utc=True).dt.strftime("%Y-%m-%d")
    out_file = raw_dir / "imf_portwatch_daily_chokepoints.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="chokepoint_activity", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "imf_portwatch_daily_chokepoints",
        "source_name": "IMF PortWatch - Daily Chokepoint Transit Calls",
        "official_url": "https://portwatch.imf.org/",
        "api_endpoint": f"{ARCGIS_BASE}/Daily_Chokepoints_Data/FeatureServer/0/query",
        "query_filter": where,
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "date_coverage": [prof.get("date_coverage_start"), prof.get("date_coverage_end")],
        "fields": list(df.columns),
        "units": "n_* (transit vessel calls/day); capacity_* (metric tons capacity estimate)",
        "license": "IMF PortWatch Open Data Terms",
    })
    return {
        "name": "IMF PortWatch Daily Chokepoint Transits",
        "category": "chokepoint_activity",
        "source_code": "imf_portwatch_daily_chokepoints",
        "source_label": "IMF PortWatch (Daily_Chokepoints_Data)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


def collect_portwatch_maritime_connections(raw_dir: Path, max_records: int = 5000) -> dict:
    """Collect genuine port-to-port maritime network connections from IMF PortWatch."""
    rows, _ = _fetch_arcgis_paginated(
        "Spillover_Simulator_Maritime_Connections",
        where="distance > 0",
        order_by="ObjectId ASC",
        max_records=max_records,
        page_size=1000,
    )
    if not rows:
        raise RuntimeError("IMF PortWatch Maritime Connections returned 0 records.")
    df = pd.DataFrame(rows)
    out_file = raw_dir / "imf_portwatch_maritime_connections.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="maritime_connections", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "imf_portwatch_maritime_connections",
        "source_name": "IMF PortWatch - Global Maritime Connections",
        "official_url": "https://portwatch.imf.org/",
        "api_endpoint": f"{ARCGIS_BASE}/Spillover_Simulator_Maritime_Connections/FeatureServer/0/query",
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "fields": list(df.columns),
        "units": "distance, transit_days",
        "license": "IMF PortWatch Open Data Terms",
    })
    return {
        "name": "IMF PortWatch Maritime Port Connections",
        "category": "maritime_connections",
        "source_code": "imf_portwatch_maritime_connections",
        "source_label": "IMF PortWatch (Spillover_Simulator_Maritime_Connections)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


def collect_worldbank_cppi(raw_dir: Path) -> dict:
    """Download official World Bank Container Port Performance Index (CPPI) Excel Annex."""
    resp = requests.get(CPPI_XLSX_URL, headers=HEADERS, timeout=45)
    resp.raise_for_status()
    raw_xlsx = raw_dir / "worldbank_cppi_official.xlsx"
    raw_xlsx.write_bytes(resp.content)
    prof = profile_dataset(raw_xlsx, category="port_performance", file_format="xlsx")
    _save_provenance(raw_xlsx, {
        "source_code": "worldbank_cppi_performance",
        "source_name": "World Bank - Container Port Performance Index (CPPI)",
        "official_url": "https://www.worldbank.org/en/topic/transport/publication/cppi",
        "api_endpoint": CPPI_XLSX_URL,
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": prof["row_count"],
        "fields": prof["columns"],
        "license": "CC BY 4.0 (World Bank Open Data)",
    })
    return {
        "name": "World Bank CPPI (2020-2025)",
        "category": "port_performance",
        "source_code": "worldbank_cppi_performance",
        "source_label": "World Bank & S&P Global (CPPI Official Annex)",
        "file_path": str(raw_xlsx),
        "file_format": "xlsx",
        "profile": prof,
    }


def collect_unctad_lsci(raw_dir: Path, max_records: int = 12000) -> dict:
    """Collect UNCTAD Liner Shipping Connectivity Index (LSCI) via World Bank Data360 API."""
    rows: list[dict] = []
    skip = 0
    page_size = 1000
    while len(rows) < max_records:
        resp = requests.get(
            UNCTAD_LSC_API,
            params={"top": min(page_size, max_records - len(rows)), "skip": skip},
            headers=HEADERS,
            timeout=30,
        )
        resp.raise_for_status()
        payload = resp.json()
        batch = payload.get("value") or []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < page_size:
            break
        skip += len(batch)

    if not rows:
        raise RuntimeError("UNCTAD LSCI Data360 endpoint returned 0 records.")
    df = pd.DataFrame(rows)
    out_file = raw_dir / "unctad_lsci_connectivity.csv"
    df.to_csv(out_file, index=False, encoding="utf-8")
    prof = profile_dataset(out_file, category="shipping_connectivity", file_format="csv")
    _save_provenance(out_file, {
        "source_code": "unctad_lsci_connectivity",
        "source_name": "UNCTAD - Liner Shipping Connectivity Index (LSCI)",
        "official_url": "https://unctadstat.unctad.org/",
        "api_endpoint": UNCTAD_LSC_API,
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "record_count": len(df),
        "fields": list(df.columns),
        "units": "Index (Q1 2023 = 100)",
        "license": "UNCTAD Open Data / CC BY 3.0 IGO",
    })
    return {
        "name": "UNCTAD Liner Shipping Connectivity Index",
        "category": "shipping_connectivity",
        "source_code": "unctad_lsci_connectivity",
        "source_label": "UNCTAD via World Bank Data360 (UNCTAD_LSC)",
        "file_path": str(out_file),
        "file_format": "csv",
        "profile": prof,
    }


COLLECTOR_REGISTRY = {
    "imf_portwatch_ports_ref": collect_portwatch_ports_reference,
    "imf_portwatch_chokepoints_ref": collect_portwatch_chokepoints_reference,
    "imf_portwatch_daily_ports": collect_portwatch_daily_ports,
    "imf_portwatch_daily_chokepoints": collect_portwatch_daily_chokepoints,
    "imf_portwatch_maritime_connections": collect_portwatch_maritime_connections,
    "worldbank_cppi_performance": collect_worldbank_cppi,
    "unctad_lsci_connectivity": collect_unctad_lsci,
}
