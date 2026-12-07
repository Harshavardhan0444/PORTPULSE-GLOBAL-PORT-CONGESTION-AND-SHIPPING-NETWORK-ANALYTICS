"""Analytics & Geospatial Map REST API routes."""
import json
from pathlib import Path
from flask import Blueprint, current_app, jsonify, request
from backend.models import PortReference
from backend.utilities.helpers import api_login_required
from bigdata.analytics.engine import PortPulseAnalyticsEngine
from bigdata.spark_jobs.spark_manager import read_parquet_pandas

analytics_bp = Blueprint("analytics_api", __name__)


def _filters() -> dict:
    return {
        "start_date": request.args.get("start_date", "").strip(),
        "end_date": request.args.get("end_date", "").strip(),
        "country": request.args.get("country", "").strip(),
        "region": request.args.get("region", "").strip(),
        "port_id": request.args.get("port_id", "").strip(),
        "chokepoint_id": request.args.get("chokepoint_id", "").strip(),
        "country_iso3": request.args.get("country_iso3", "").strip(),
    }


@analytics_bp.route("/api/analytics/port-activity", methods=["GET"])
@api_login_required
def api_port_activity():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    f = _filters()
    return jsonify({
        "summary": engine.get_dashboard_summary(f),
        "trends": engine.get_activity_trends(f),
        "top_ports": engine.get_top_ports(f, limit=25),
    })


@analytics_bp.route("/api/analytics/congestion-indicators", methods=["GET"])
@api_login_required
def api_congestion():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_congestion_indicators(_filters()))


@analytics_bp.route("/api/analytics/performance", methods=["GET"])
@api_login_required
def api_performance():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_performance_analytics(_filters()))


@analytics_bp.route("/api/analytics/connectivity", methods=["GET"])
@api_login_required
def api_connectivity():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_connectivity_analytics(_filters()))


@analytics_bp.route("/api/analytics/chokepoints", methods=["GET"])
@api_login_required
def api_chokepoints():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_chokepoint_analytics(_filters()))


@analytics_bp.route("/api/analytics/import-export", methods=["GET"])
@api_login_required
def api_import_export():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_import_export_analytics(_filters()))


@analytics_bp.route("/api/analytics/port-comparison", methods=["GET"])
@api_login_required
def api_port_comparison():
    raw_ids = request.args.get("port_ids", "")
    port_ids = [p.strip() for p in raw_ids.split(",") if p.strip()]
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.compare_ports(port_ids, request.args.get("start_date", ""), request.args.get("end_date", "")))


@analytics_bp.route("/api/map/ports", methods=["GET"])
@api_login_required
def api_map_ports():
    q = request.args.get("q", "").strip().lower()
    country = request.args.get("country", "").strip().lower()
    region = request.args.get("region", "").strip().lower()
    vessel_type = request.args.get("vessel_type", "").strip().lower()

    # Load optional vessel-category breakdown from processed port_reference Parquet
    vessel_map = {}
    try:
        ref_pq = Path(current_app.config["PROCESSED_DATA_DIR"]) / "port_reference"
        ref_df = read_parquet_pandas(ref_pq)
        if not ref_df.empty and "port_id" in ref_df.columns:
            for _, r in ref_df.iterrows():
                pid = str(r["port_id"])
                counts = {
                    "container": float(r.get("vessel_count_container") or 0),
                    "dry_bulk": float(r.get("vessel_count_dry_bulk") or 0),
                    "general_cargo": float(r.get("vessel_count_general_cargo") or 0),
                    "roro": float(r.get("vessel_count_roro") or 0),
                    "tanker": float(r.get("vessel_count_tanker") or 0),
                }
                dom = max(counts, key=counts.get) if any(v > 0 for v in counts.values()) else "other"
                vessel_map[pid] = {"counts": counts, "dominant": dom}
    except Exception:
        vessel_map = {}

    query = PortReference.query.filter_by(entity_type="port")
    ports = query.order_by(PortReference.vessel_count_total.desc()).all()

    results = []
    countries_set = set()
    regions_set = set()
    for p in ports:
        if p.country:
            countries_set.add(p.country)
        reg = p.region or p.continent
        if reg:
            regions_set.add(reg)
        v_info = vessel_map.get(p.port_id, {"counts": {}, "dominant": "container"})
        dom = v_info["dominant"]

        if q and q not in (p.port_name or "").lower() and q not in (p.country or "").lower() and q not in (p.locode or "").lower():
            continue
        if country and (p.country or "").lower() != country:
            continue
        if region and (reg or "").lower() != region:
            continue
        if vessel_type and dom != vessel_type:
            continue
        if p.latitude is None or p.longitude is None:
            continue
        d = p.to_dict()
        d["dominant_vessel_type"] = dom
        d["vessel_breakdown"] = v_info["counts"]
        results.append(d)

    return jsonify({
        "ports": results,
        "count": len(results),
        "countries": sorted(countries_set),
        "regions": sorted(regions_set),
    })


@analytics_bp.route("/api/map/chokepoints", methods=["GET"])
@api_login_required
def api_map_chokepoints():
    chokes = PortReference.query.filter_by(entity_type="chokepoint").order_by(PortReference.port_name.asc()).all()
    return jsonify({
        "chokepoints": [c.to_dict() for c in chokes if c.latitude is not None and c.longitude is not None],
        "count": len(chokes),
    })


@analytics_bp.route("/api/map/shipping-routes", methods=["GET"])
@api_login_required
def api_map_shipping_routes():
    """Serve verified IMF PortWatch Global_Shipping_Routes GeoJSON."""
    geojson_path = Path(current_app.config["RAW_DATA_DIR"]) / "imf_portwatch_global_shipping_routes.geojson"
    if not geojson_path.exists():
        return jsonify({"type": "FeatureCollection", "features": []})
    data = json.loads(geojson_path.read_text(encoding="utf-8"))
    return jsonify(data)
