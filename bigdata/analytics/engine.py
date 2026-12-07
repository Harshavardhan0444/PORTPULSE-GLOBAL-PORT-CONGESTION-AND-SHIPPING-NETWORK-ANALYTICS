"""Big Data Analytics Engine for PortPulse.
Computes all dashboard KPIs, Port Activity Pressure Index, network connectivity,
chokepoint analytics, CPPI performance comparisons, and import/export aggregations
strictly from processed genuine Parquet datasets & MySQL metadata (no ML/forecasting, no hardcoded values).
"""
from __future__ import annotations
from pathlib import Path
import pandas as pd
from bigdata.spark_jobs.spark_manager import read_parquet_pandas


class PortPulseAnalyticsEngine:
    """Analytical query engine backed by Parquet processed layers (and Spark SQL)."""

    def __init__(self, processed_dir: str | Path):
        self.processed_dir = Path(processed_dir)

    def _load(self, layer: str, include_synthetic: bool = False) -> pd.DataFrame:
        if layer == "daily_port_activity":
            int_path = self.processed_dir / "integrated_port_activity"
            df = read_parquet_pandas(int_path)
            if df.empty:
                df = read_parquet_pandas(self.processed_dir / "daily_port_activity")
        else:
            df = read_parquet_pandas(self.processed_dir / layer)

        if df.empty:
            return df
        if not include_synthetic and "is_synthetic" in df.columns:
            df = df[df["is_synthetic"] != True]  # noqa: E712
        return df

    def _filter_daily(self, df: pd.DataFrame, start_date: str = "", end_date: str = "", country: str = "", region: str = "", port_id: str = "") -> pd.DataFrame:
        if df.empty:
            return df
        out = df.copy()
        out["activity_date"] = pd.to_datetime(out["activity_date"], errors="coerce")
        if start_date:
            out = out[out["activity_date"] >= pd.to_datetime(start_date)]
        if end_date:
            out = out[out["activity_date"] <= pd.to_datetime(end_date)]
        if country:
            out = out[out["country"].fillna("").str.lower() == country.strip().lower()]
        if region and "region" in out.columns:
            out = out[out["region"].fillna("").str.lower() == region.strip().lower()]
        if port_id:
            out = out[out["port_id"].astype(str) == str(port_id)]
        return out

    def get_dashboard_summary(self, filters: dict) -> dict:
        daily = self._filter_daily(
            self._load("daily_port_activity"),
            start_date=filters.get("start_date", ""),
            end_date=filters.get("end_date", ""),
            country=filters.get("country", ""),
            region=filters.get("region", ""),
            port_id=filters.get("port_id", ""),
        )
        ports_ref = self._load("port_reference")
        choke_ref = self._load("chokepoint_reference")
        cppi = self._load("port_performance")

        monitored_ports = int(ports_ref["port_id"].nunique()) if not ports_ref.empty else (int(daily["port_id"].nunique()) if not daily.empty else 0)
        monitored_chokepoints = int(choke_ref["port_id"].nunique()) if not choke_ref.empty else 0
        perf_records = int(len(cppi)) if not cppi.empty else 0

        if daily.empty:
            return {
                "total_monitored_ports": monitored_ports,
                "total_port_calls": 0,
                "total_import_estimate": 0.0,
                "total_export_estimate": 0.0,
                "average_port_activity": 0.0,
                "monitored_chokepoints": monitored_chokepoints,
                "performance_records": perf_records,
                "date_min": None,
                "date_max": None,
                "active_records": 0,
                "countries": sorted(ports_ref["country"].dropna().unique().tolist()) if not ports_ref.empty else [],
                "regions": sorted(ports_ref["continent"].dropna().unique().tolist()) if not ports_ref.empty and "continent" in ports_ref.columns else [],
            }

        total_calls = int(round(daily["portcalls"].sum()))
        total_imp = float(daily["import_tons"].sum())
        total_exp = float(daily["export_tons"].sum())
        avg_activity = float(daily["portcalls"].mean())
        date_min = daily["activity_date"].min()
        date_max = daily["activity_date"].max()

        countries = sorted(daily["country"].dropna().unique().tolist())
        regions = sorted(daily["region"].dropna().unique().tolist()) if "region" in daily.columns else []

        return {
            "total_monitored_ports": monitored_ports,
            "total_port_calls": total_calls,
            "total_import_estimate": round(total_imp, 2),
            "total_export_estimate": round(total_exp, 2),
            "average_port_activity": round(avg_activity, 2),
            "monitored_chokepoints": monitored_chokepoints,
            "performance_records": perf_records,
            "date_min": date_min.strftime("%Y-%m-%d") if pd.notna(date_min) else None,
            "date_max": date_max.strftime("%Y-%m-%d") if pd.notna(date_max) else None,
            "active_records": int(len(daily)),
            "countries": countries,
            "regions": regions,
        }

    def get_activity_trends(self, filters: dict) -> dict:
        daily = self._filter_daily(
            self._load("daily_port_activity"),
            start_date=filters.get("start_date", ""),
            end_date=filters.get("end_date", ""),
            country=filters.get("country", ""),
            region=filters.get("region", ""),
            port_id=filters.get("port_id", ""),
        )
        if daily.empty:
            return {"daily": [], "monthly": [], "by_region": [], "by_country": []}

        d_grp = (
            daily.groupby(daily["activity_date"].dt.strftime("%Y-%m-%d"), as_index=False)
            .agg(
                port_calls=("portcalls", "sum"),
                import_tons=("import_tons", "sum"),
                export_tons=("export_tons", "sum"),
                active_ports=("port_id", "nunique"),
            )
            .sort_values("activity_date")
        )
        m_grp = (
            daily.assign(ym=daily["activity_date"].dt.strftime("%Y-%m"))
            .groupby("ym", as_index=False)
            .agg(
                port_calls=("portcalls", "sum"),
                import_tons=("import_tons", "sum"),
                export_tons=("export_tons", "sum"),
            )
            .sort_values("ym")
        )
        reg_col = "region" if "region" in daily.columns else "country"
        r_grp = (
            daily.groupby(daily[reg_col].fillna("Unclassified"), as_index=False)
            .agg(port_calls=("portcalls", "sum"), import_tons=("import_tons", "sum"), export_tons=("export_tons", "sum"), ports=("port_id", "nunique"))
            .sort_values("port_calls", ascending=False)
        )
        c_grp = (
            daily.groupby(daily["country"].fillna("Unknown"), as_index=False)
            .agg(port_calls=("portcalls", "sum"), import_tons=("import_tons", "sum"), export_tons=("export_tons", "sum"), ports=("port_id", "nunique"))
            .sort_values("port_calls", ascending=False)
            .head(20)
        )
        return {
            "daily": d_grp.to_dict(orient="records"),
            "monthly": m_grp.to_dict(orient="records"),
            "by_region": r_grp.to_dict(orient="records"),
            "by_country": c_grp.to_dict(orient="records"),
        }

    def get_top_ports(self, filters: dict, limit: int = 10) -> list[dict]:
        daily = self._filter_daily(
            self._load("daily_port_activity"),
            start_date=filters.get("start_date", ""),
            end_date=filters.get("end_date", ""),
            country=filters.get("country", ""),
            region=filters.get("region", ""),
        )
        if daily.empty:
            return []
        grp = (
            daily.groupby(["port_id", "port_name", "country"], as_index=False)
            .agg(
                total_port_calls=("portcalls", "sum"),
                avg_daily_calls=("portcalls", "mean"),
                total_import=("import_tons", "sum"),
                total_export=("export_tons", "sum"),
                days_observed=("activity_date", "nunique"),
            )
            .sort_values("total_port_calls", ascending=False)
            .head(limit)
        )
        grp["avg_daily_calls"] = grp["avg_daily_calls"].round(2)
        grp["total_import"] = grp["total_import"].round(2)
        grp["total_export"] = grp["total_export"].round(2)
        return grp.to_dict(orient="records")

    def get_congestion_indicators(self, filters: dict) -> dict:
        """Compute project-defined Port Activity Pressure Index:
        Pressure Index = (Selected Port's Daily Port Calls / Its Historical Average Daily Port Calls) * 100
        """
        full_daily = self._load("daily_port_activity")
        if full_daily.empty:
            return {"records": [], "summary": {}, "methodology": self._pressure_methodology()}

        full_daily["activity_date"] = pd.to_datetime(full_daily["activity_date"], errors="coerce")

        # Historical average per port across all available observations
        hist_avg = (
            full_daily.groupby(["port_id", "port_name", "country"], as_index=False)
            .agg(
                historical_avg_calls=("portcalls", "mean"),
                historical_max_calls=("portcalls", "max"),
                historical_min_calls=("portcalls", "min"),
                historical_std_calls=("portcalls", "std"),
                total_historical_days=("activity_date", "nunique"),
            )
        )

        filtered = self._filter_daily(
            full_daily,
            start_date=filters.get("start_date", ""),
            end_date=filters.get("end_date", ""),
            country=filters.get("country", ""),
            region=filters.get("region", ""),
            port_id=filters.get("port_id", ""),
        )
        if filtered.empty:
            return {"records": [], "summary": {}, "methodology": self._pressure_methodology()}

        # Period average per port & latest observed day per port
        period_agg = (
            filtered.sort_values("activity_date")
            .groupby(["port_id", "port_name", "country"], as_index=False)
            .agg(
                period_avg_calls=("portcalls", "mean"),
                latest_daily_calls=("portcalls", "last"),
                latest_date=("activity_date", "last"),
                period_total_calls=("portcalls", "sum"),
                period_days=("activity_date", "nunique"),
            )
        )

        merged = period_agg.merge(hist_avg, on=["port_id", "port_name", "country"], how="left")
        merged = merged[merged["historical_avg_calls"] > 0].copy()
        merged["pressure_index_latest"] = (merged["latest_daily_calls"] / merged["historical_avg_calls"]) * 100.0
        merged["pressure_index_period"] = (merged["period_avg_calls"] / merged["historical_avg_calls"]) * 100.0

        def classify(val: float) -> str:
            if val < 80.0:
                return "Below Historical Average (<80)"
            if val <= 120.0:
                return "Near Historical Average (80-120)"
            return "Above Historical Average (>120)"

        merged["status_band"] = merged["pressure_index_period"].apply(classify)
        merged["latest_date"] = merged["latest_date"].dt.strftime("%Y-%m-%d")
        for col in ("period_avg_calls", "historical_avg_calls", "historical_std_calls", "pressure_index_latest", "pressure_index_period"):
            merged[col] = merged[col].fillna(0.0).round(2)

        merged = merged.sort_values("pressure_index_period", ascending=False)

        # Daily time series for selected port or top port
        target_pid = filters.get("port_id") or (str(merged.iloc[0]["port_id"]) if not merged.empty else "")
        port_series = []
        if target_pid:
            p_df = filtered[filtered["port_id"].astype(str) == str(target_pid)].sort_values("activity_date")
            h_row = hist_avg[hist_avg["port_id"].astype(str) == str(target_pid)]
            h_mean = float(h_row["historical_avg_calls"].iloc[0]) if not h_row.empty else 0.0
            if h_mean > 0:
                for _, r in p_df.iterrows():
                    pi = (float(r["portcalls"]) / h_mean) * 100.0
                    port_series.append({
                        "date": r["activity_date"].strftime("%Y-%m-%d"),
                        "portcalls": float(r["portcalls"]),
                        "historical_avg": round(h_mean, 2),
                        "pressure_index": round(pi, 2),
                    })

        band_counts = merged["status_band"].value_counts().to_dict()
        return {
            "records": merged.head(150).to_dict(orient="records"),
            "selected_port_id": target_pid,
            "selected_port_series": port_series,
            "summary": {
                "ports_analyzed": int(len(merged)),
                "record_count": int(len(filtered)),
                "below_80": int(band_counts.get("Below Historical Average (<80)", 0)),
                "between_80_120": int(band_counts.get("Near Historical Average (80-120)", 0)),
                "above_120": int(band_counts.get("Above Historical Average (>120)", 0)),
                "avg_pressure_index": round(float(merged["pressure_index_period"].mean()), 2) if not merged.empty else 0.0,
            },
            "methodology": self._pressure_methodology(),
        }

    @staticmethod
    def _pressure_methodology() -> dict:
        return {
            "name": "Port Activity Pressure Index (Project-Defined Analytical Indicator)",
            "formula": "Pressure Index = (Selected Port Daily Port Calls / Historical Average Daily Port Calls) x 100",
            "thresholds": [
                {"range": "Below 80", "interpretation": "Activity below historical average"},
                {"range": "80 - 120", "interpretation": "Activity near historical average"},
                {"range": "Above 120", "interpretation": "Activity above historical average"},
            ],
            "disclaimer": "Project-defined descriptive thresholds measuring vessel activity pressure relative to historical baseline, not official congestion classifications or vessel queue/waiting times.",
        }

    def get_performance_analytics(self, filters: dict) -> dict:
        df = self._load("port_performance")
        if df.empty:
            return {"records": [], "by_region": [], "by_country": [], "top_ports": [], "bottom_ports": []}

        out = df.copy()
        country = filters.get("country", "")
        region = filters.get("region", "")
        if country:
            out = out[out["country"].fillna("").str.lower() == country.strip().lower()]
        if region and "wb_region" in out.columns:
            out = out[(out["wb_region"].fillna("").str.lower() == region.strip().lower()) | (out["maritime_region"].fillna("").str.lower() == region.strip().lower())]

        scored = out.dropna(subset=["latest_cppi_score"]).copy() if "latest_cppi_score" in out.columns else out
        top_ports = scored.sort_values("latest_cppi_score", ascending=False).head(15).to_dict(orient="records")
        bottom_ports = scored.sort_values("latest_cppi_score", ascending=True).head(15).to_dict(orient="records")

        by_region = []
        if "maritime_region" in scored.columns and not scored.empty:
            rg = scored.groupby("maritime_region", as_index=False).agg(
                avg_cppi_score=("latest_cppi_score", "mean"),
                port_count=("port_name", "nunique"),
                avg_berth_pct=("berth_hours_pct", "mean") if "berth_hours_pct" in scored.columns else ("latest_cppi_score", "count"),
            ).sort_values("avg_cppi_score", ascending=False)
            rg["avg_cppi_score"] = rg["avg_cppi_score"].round(2)
            by_region = rg.to_dict(orient="records")

        by_country = []
        if "country" in scored.columns and not scored.empty:
            cg = scored.groupby("country", as_index=False).agg(
                avg_cppi_score=("latest_cppi_score", "mean"),
                best_rank=("rank_latest", "min") if "rank_latest" in scored.columns else ("latest_cppi_score", "count"),
                port_count=("port_name", "nunique"),
            ).sort_values("avg_cppi_score", ascending=False).head(25)
            cg["avg_cppi_score"] = cg["avg_cppi_score"].round(2)
            by_country = cg.to_dict(orient="records")

        clean_records = out.astype(object).where(pd.notna(out), None).to_dict(orient="records")
        return {
            "records": clean_records,
            "top_ports": [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in top_ports],
            "bottom_ports": [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in bottom_ports],
            "by_region": [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in by_region],
            "by_country": [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in by_country],
            "metric_note": "CPPI scores, rankings (Rank 2025), and Berth Hours % of Port Hours are displayed as separate dimensions and are never combined into a single composite score.",
        }

    def get_connectivity_analytics(self, filters: dict) -> dict:
        lsci = self._load("shipping_connectivity")
        conns = self._load("maritime_connections")
        ports_ref = self._load("port_reference")

        country_iso = filters.get("country_iso3", "").strip().upper()
        lsci_latest = []
        lsci_trends = []
        if not lsci.empty:
            lsci["year"] = pd.to_numeric(lsci["year"], errors="coerce")
            lsci["lsci_value"] = pd.to_numeric(lsci["lsci_value"], errors="coerce")
            valid_lsci = lsci.dropna(subset=["lsci_value"])
            if country_iso:
                valid_lsci = valid_lsci[valid_lsci["country_iso3"] == country_iso]

            # Latest period per country
            latest = (
                valid_lsci.sort_values("time_period")
                .groupby("country_iso3", as_index=False)
                .last()
                .sort_values("lsci_value", ascending=False)
            )
            # Map ISO3 -> country name from port_reference if available
            iso_map = {}
            if not ports_ref.empty and "iso3" in ports_ref.columns:
                iso_map = ports_ref.dropna(subset=["iso3", "country"]).drop_duplicates("iso3").set_index("iso3")["country"].to_dict()
            latest["country_name"] = latest["country_iso3"].map(lambda x: iso_map.get(x, x))
            latest["lsci_value"] = latest["lsci_value"].round(2)
            lsci_latest = latest.head(40).to_dict(orient="records")

            # Historical yearly mean across selected countries
            t_grp = (
                valid_lsci.dropna(subset=["year"])
                .groupby("year", as_index=False)
                .agg(avg_lsci=("lsci_value", "mean"), max_lsci=("lsci_value", "max"), countries=("country_iso3", "nunique"))
                .sort_values("year")
            )
            t_grp["avg_lsci"] = t_grp["avg_lsci"].round(2)
            t_grp["max_lsci"] = t_grp["max_lsci"].round(2)
            lsci_trends = t_grp.to_dict(orient="records")

        top_connected_ports = []
        port_edges = []
        if not conns.empty:
            c_sub = conns.copy()
            if country_iso:
                c_sub = c_sub[(c_sub["from_iso3"] == country_iso) | (c_sub["to_iso3"] == country_iso)]
            deg = (
                c_sub.groupby(["from_id", "from_name", "from_country", "from_iso3"], as_index=False)
                .agg(
                    connected_ports=("to_id", "nunique"),
                    avg_distance=("distance", "mean"),
                    avg_transit_days=("transit_days", "mean"),
                )
                .sort_values("connected_ports", ascending=False)
                .head(25)
            )
            deg["avg_distance"] = deg["avg_distance"].round(2)
            deg["avg_transit_days"] = deg["avg_transit_days"].round(2)
            top_connected_ports = deg.to_dict(orient="records")

            # Verified port-to-port relationships (top 250 strongest/shortest verified corridors for map rendering)
            port_edges = (
                c_sub.dropna(subset=["from_lat", "from_lon", "to_lat", "to_lon"])
                .sort_values("transit_days", ascending=True)
                .head(250)
                .to_dict(orient="records")
            )

        return {
            "country_lsci": lsci_latest,
            "lsci_trends": lsci_trends,
            "top_connected_ports": top_connected_ports,
            "port_connections": port_edges,
            "total_connection_records": int(len(conns)) if not conns.empty else 0,
            "total_lsci_records": int(len(lsci)) if not lsci.empty else 0,
        }

    def get_chokepoint_analytics(self, filters: dict) -> dict:
        choke_daily = self._load("chokepoint_activity")
        choke_ref = self._load("chokepoint_reference")

        if choke_daily.empty:
            return {"chokepoints": [], "daily_trends": [], "monthly_trends": [], "ranking": []}

        df = choke_daily.copy()
        df["activity_date"] = pd.to_datetime(df["activity_date"], errors="coerce")
        if filters.get("start_date"):
            df = df[df["activity_date"] >= pd.to_datetime(filters["start_date"])]
        if filters.get("end_date"):
            df = df[df["activity_date"] <= pd.to_datetime(filters["end_date"])]
        if filters.get("chokepoint_id"):
            df = df[df["chokepoint_id"].astype(str) == str(filters["chokepoint_id"])]

        ranking = (
            df.groupby(["chokepoint_id", "chokepoint_name"], as_index=False)
            .agg(
                total_transits=("n_total", "sum"),
                avg_daily_transits=("n_total", "mean"),
                total_capacity=("capacity", "sum"),
                container_transits=("n_container", "sum"),
                tanker_transits=("n_tanker", "sum"),
                dry_bulk_transits=("n_dry_bulk", "sum"),
                days_observed=("activity_date", "nunique"),
            )
            .sort_values("total_transits", ascending=False)
        )
        ranking["avg_daily_transits"] = ranking["avg_daily_transits"].round(2)

        if not choke_ref.empty:
            ref_cols = choke_ref[["port_id", "latitude", "longitude", "continent", "country"]].rename(columns={"port_id": "chokepoint_id"})
            ranking = ranking.merge(ref_cols, on="chokepoint_id", how="left")

        d_trends = (
            df.groupby(df["activity_date"].dt.strftime("%Y-%m-%d"), as_index=False)
            .agg(total_transits=("n_total", "sum"), container=("n_container", "sum"), tanker=("n_tanker", "sum"), dry_bulk=("n_dry_bulk", "sum"))
            .sort_values("activity_date")
        )
        m_trends = (
            df.assign(ym=df["activity_date"].dt.strftime("%Y-%m"))
            .groupby("ym", as_index=False)
            .agg(total_transits=("n_total", "sum"), total_capacity=("capacity", "sum"))
            .sort_values("ym")
        )

        return {
            "ranking": ranking.astype(object).where(pd.notna(ranking), None).to_dict(orient="records"),
            "daily_trends": d_trends.astype(object).where(pd.notna(d_trends), None).to_dict(orient="records"),
            "monthly_trends": m_trends.astype(object).where(pd.notna(m_trends), None).to_dict(orient="records"),
            "record_count": int(len(df)),
        }

    def get_import_export_analytics(self, filters: dict) -> dict:
        daily = self._filter_daily(
            self._load("daily_port_activity"),
            start_date=filters.get("start_date", ""),
            end_date=filters.get("end_date", ""),
            country=filters.get("country", ""),
            region=filters.get("region", ""),
            port_id=filters.get("port_id", ""),
        )
        if daily.empty:
            return {"totals": {}, "monthly": [], "by_port": [], "by_country": [], "by_vessel_category": []}

        totals = {
            "total_import_estimate": round(float(daily["import_tons"].sum()), 2),
            "total_export_estimate": round(float(daily["export_tons"].sum()), 2),
            "net_balance_estimate": round(float(daily["export_tons"].sum() - daily["import_tons"].sum()), 2),
            "estimate_disclaimer": "Import and export figures represent AIS-derived trade volume estimates (metric tons), not verified customs declarations.",
        }
        monthly = (
            daily.assign(ym=daily["activity_date"].dt.strftime("%Y-%m"))
            .groupby("ym", as_index=False)
            .agg(import_tons=("import_tons", "sum"), export_tons=("export_tons", "sum"))
            .sort_values("ym")
        )
        by_port = (
            daily.groupby(["port_id", "port_name", "country"], as_index=False)
            .agg(import_tons=("import_tons", "sum"), export_tons=("export_tons", "sum"), port_calls=("portcalls", "sum"))
            .assign(total_trade=lambda x: x["import_tons"] + x["export_tons"])
            .sort_values("total_trade", ascending=False)
            .head(20)
        )
        by_country = (
            daily.groupby("country", as_index=False)
            .agg(import_tons=("import_tons", "sum"), export_tons=("export_tons", "sum"))
            .assign(total_trade=lambda x: x["import_tons"] + x["export_tons"])
            .sort_values("total_trade", ascending=False)
            .head(20)
        )
        vessel_cats = []
        for label, imp_col, exp_col, call_col in [
            ("Container", "import_container", "export_container", "portcalls_container"),
            ("Dry Bulk", "import_dry_bulk", "export_dry_bulk", "portcalls_dry_bulk"),
            ("Tanker", "import_tanker", "export_tanker", "portcalls_tanker"),
            ("General Cargo", "import_general_cargo", "export_general_cargo", "portcalls_general_cargo"),
            ("Ro-Ro", "import_roro", "export_roro", "portcalls_roro"),
        ]:
            vessel_cats.append({
                "category": label,
                "import_estimate": round(float(daily[imp_col].sum()), 2) if imp_col in daily.columns else 0.0,
                "export_estimate": round(float(daily[exp_col].sum()), 2) if exp_col in daily.columns else 0.0,
                "port_calls": int(daily[call_col].sum()) if call_col in daily.columns else 0,
            })

        return {
            "totals": totals,
            "monthly": monthly.round(2).to_dict(orient="records"),
            "by_port": by_port.round(2).to_dict(orient="records"),
            "by_country": by_country.round(2).to_dict(orient="records"),
            "by_vessel_category": vessel_cats,
        }

    def compare_ports(self, port_ids: list[str], start_date: str = "", end_date: str = "") -> dict:
        daily = self._filter_daily(self._load("daily_port_activity"), start_date=start_date, end_date=end_date)
        cppi = self._load("port_performance")
        conns = self._load("maritime_connections")
        lsci = self._load("shipping_connectivity")
        ports_ref = self._load("port_reference")

        if not port_ids and not daily.empty:
            port_ids = daily.groupby("port_id")["portcalls"].sum().sort_values(ascending=False).head(3).index.tolist()

        results = []
        series_by_port = {}
        for pid in port_ids:
            p_daily = daily[daily["port_id"].astype(str) == str(pid)].sort_values("activity_date") if not daily.empty else pd.DataFrame()
            ref_row = ports_ref[ports_ref["port_id"].astype(str) == str(pid)] if not ports_ref.empty else pd.DataFrame()

            pname = str(p_daily["port_name"].iloc[0]) if not p_daily.empty else (str(ref_row["port_name"].iloc[0]) if not ref_row.empty else pid)
            country = str(p_daily["country"].iloc[0]) if not p_daily.empty else (str(ref_row["country"].iloc[0]) if not ref_row.empty else "")
            iso3 = str(p_daily["iso3"].iloc[0]) if not p_daily.empty and pd.notna(p_daily["iso3"].iloc[0]) else (str(ref_row["iso3"].iloc[0]) if not ref_row.empty and pd.notna(ref_row["iso3"].iloc[0]) else "")
            locode = str(ref_row["locode"].iloc[0]) if not ref_row.empty and "locode" in ref_row.columns and pd.notna(ref_row["locode"].iloc[0]) else ""

            # Match CPPI by locode or port_name
            cppi_score = None
            cppi_rank = None
            if not cppi.empty:
                m = pd.DataFrame()
                if locode and "locode" in cppi.columns:
                    m = cppi[cppi["locode"].fillna("").str.upper() == locode.upper()]
                if m.empty:
                    m = cppi[cppi["port_name"].fillna("").str.lower() == pname.lower()]
                if not m.empty:
                    v_score = m["latest_cppi_score"].iloc[0] if "latest_cppi_score" in m.columns else None
                    v_rank = m["rank_latest"].iloc[0] if "rank_latest" in m.columns else None
                    cppi_score = None if pd.isna(v_score) else round(float(v_score), 2)
                    cppi_rank = None if pd.isna(v_rank) else int(v_rank)

            # Match country LSCI
            lsci_val = None
            if iso3 and not lsci.empty:
                m_lsci = lsci[lsci["country_iso3"] == iso3].sort_values("time_period")
                if not m_lsci.empty:
                    lsci_val = round(float(m_lsci["lsci_value"].iloc[-1]), 2)

            conn_count = 0
            if not conns.empty:
                conn_count = int(conns[conns["from_id"].astype(str) == str(pid)]["to_id"].nunique())

            results.append({
                "port_id": pid,
                "port_name": pname,
                "country": country,
                "iso3": iso3,
                "locode": locode,
                "total_port_calls": int(p_daily["portcalls"].sum()) if not p_daily.empty else 0,
                "avg_daily_calls": round(float(p_daily["portcalls"].mean()), 2) if not p_daily.empty else 0.0,
                "total_import_estimate": round(float(p_daily["import_tons"].sum()), 2) if not p_daily.empty else 0.0,
                "total_export_estimate": round(float(p_daily["export_tons"].sum()), 2) if not p_daily.empty else 0.0,
                "cppi_score": cppi_score,
                "cppi_rank": cppi_rank,
                "country_lsci": lsci_val,
                "direct_maritime_connections": conn_count,
                "records_count": int(len(p_daily)),
            })

            if not p_daily.empty:
                monthly = (
                    p_daily.assign(ym=p_daily["activity_date"].dt.strftime("%Y-%m"))
                    .groupby("ym", as_index=False)["portcalls"]
                    .sum()
                    .sort_values("ym")
                )
                series_by_port[pid] = {
                    "port_name": pname,
                    "daily": [
                        {"date": r["activity_date"].strftime("%Y-%m-%d"), "portcalls": float(r["portcalls"])}
                        for _, r in p_daily.iterrows()
                    ],
                    "monthly": monthly.to_dict(orient="records"),
                }

        return {"ports": results, "series": series_by_port}
