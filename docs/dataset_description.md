# PortPulse Dataset Descriptions

## 1. Primary Source: IMF PortWatch (`https://portwatch.imf.org/`)
- **Daily Port Activity (`Daily_Ports_Data`)**: Daily vessel port calls (`portcalls`, broken down by container, dry_bulk, general_cargo, roro, tanker) and AIS-derived import/export volume estimates (metric tons).
- **Global Ports Reference (`PortWatch_ports_database`)**: Verified WGS84 coordinates (`lat`, `lon`), `portid`, `portname`, `country`, `ISO3`, `continent`, `LOCODE`, annual vessel counts, and top industries.
- **Daily Chokepoint Activity (`Daily_Chokepoints_Data`) & Reference (`PortWatch_chokepoints_database`)**: Daily transit vessel calls and capacity across global maritime chokepoints (Suez Canal, Panama Canal, Strait of Malacca, Strait of Hormuz, Bab el-Mandeb, English Channel, etc.).
- **Maritime Connections (`Spillover_Simulator_Maritime_Connections`)**: Verified port-to-port maritime edges with distance and transit days.

## 2. Secondary Source: World Bank CPPI (`https://www.worldbank.org/en/topic/transport/publication/cppi`)
- Official Excel Annex (`CPPI 2020–2025`): Port name, `UN/LOCODE`, Territory, World Bank Region, Maritime Services Region, annual CPPI scores (2020–2025), `Rank 2025`, and `Berth hours in % of port hours`.

## 3. Third Source: UNCTAD LSCI (`https://unctadstat.unctad.org/`)
- Quarterly Liner Shipping Connectivity Index (`UNCTAD_LSC` via World Bank Data360 API): Country ISO3 (`REF_AREA`), `TIME_PERIOD` (e.g., `2006-Q4` to latest), `OBS_VALUE`.

## 4. Synthetic Demonstration Isolation
- Sample data in `datasets/sample/` or uploads flagged `is_synthetic=True` are stored in `datasets/processed/synthetic/` and are never mixed into genuine analytical aggregations.
