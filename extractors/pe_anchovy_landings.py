"""
Extractor for Peru anchovy (anchoveta) landings for fishmeal and fish oil.

PE_ANCHOVY_LANDINGS_MONTHLY -- long format, columns:
    date, Region, Level, Source_Code, landings_t

Source: Banco Central de Reserva del Peru, BCRPData API
(https://estadisticas.bcrp.gob.pe/estadisticas/series/api/...), underlying data from
PRODUCE (Ministerio de la Produccion). Monthly, tonnes, from Jan-2003.

  Level = "national"    PN01848AM  Produccion pesquera - Pesca maritima - Consumo
                        industrial - Anchoveta (published in thousand tonnes, stored
                        here in tonnes). The most timely series (lag ~1.5-2 months).
  Level = "department"  RD129xxDM  Desembarque de anchoveta para harina y aceite, by
                        department (all ports), tonnes. BCRP regional series; lag
                        ~3 months. North-Centre stock = Piura..Ica; South stock =
                        Arequipa + Moquegua.

Department rows sum to roughly, not exactly, the national row (the two series are
compiled separately; the BCRP regional total RD12950DM is not stored to avoid a
second national figure). Do not add the two levels together.
Zero landings in a month means the season was closed (veda), not missing data.

Usage:
    python extractors/pe_anchovy_landings.py --csv-only   # fetch + save CSV only
    python extractors/pe_anchovy_landings.py              # pipeline entry (CSV + offline_io hook)
"""
import logging
import sys
import time
from pathlib import Path

import pandas as pd
import requests as rq

from import_utils import save_dataset

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
BCRP_URL = "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/{codes}/json/{start}/{end}"
BCRP_MONTHS = {"Ene": 1, "Feb": 2, "Mar": 3, "Abr": 4, "May": 5, "Jun": 6, "Jul": 7,
               "Ago": 8, "Set": 9, "Sep": 9, "Oct": 10, "Nov": 11, "Dic": 12}

# code -> (Region, Level, multiplier to tonnes)
SERIES = {
    "PN01848AM": ("Peru", "national", 1000.0),
    "RD12917DM": ("Piura", "department", 1.0),
    "RD12921DM": ("La Libertad", "department", 1.0),
    "RD12924DM": ("Ancash", "department", 1.0),
    "RD12930DM": ("Lima", "department", 1.0),
    "RD12938DM": ("Ica", "department", 1.0),
    "RD12941DM": ("Arequipa", "department", 1.0),
    "RD12948DM": ("Moquegua", "department", 1.0),
}
COLUMNS = ["date", "Region", "Level", "Source_Code", "landings_t"]


def bcrp_period(name: str) -> pd.Timestamp:
    mon, year = name.split(".")
    return pd.Timestamp(int(year), BCRP_MONTHS[mon[:3]], 1)


def _get_json(url, tries=3):
    last = None
    for i in range(tries):
        try:
            r = rq.get(url, headers=UA, timeout=(30, 180))
            r.raise_for_status()
            return r.json()
        except Exception as e:  # noqa: BLE001
            last = e
            logger.warning(f"GET failed ({i + 1}/{tries}) {url[:120]}: {e}")
            time.sleep(3 * (i + 1))
    raise last


class PeruAnchovyLandingsExtractor:
    """Peru anchoveta landings for industrial use (national + by department)."""

    def __init__(self):
        self.filename = "PE_ANCHOVY_LANDINGS_MONTHLY.csv"

    def fetch_data(self) -> pd.DataFrame:
        end = f"{pd.Timestamp.today().year}-12"
        url = BCRP_URL.format(codes="-".join(SERIES), start="2000-1", end=end)
        logger.info(f"Fetching BCRP: {url}")
        j = _get_json(url)
        names = [s["name"] for s in j["config"]["series"]]
        if len(names) != len(SERIES):
            raise ValueError(f"BCRP returned {len(names)} series, expected {len(SERIES)}")
        rows = []
        for p in j["periods"]:
            d = bcrp_period(p["name"])
            for code, v in zip(SERIES, p["values"]):
                try:
                    val = float(v)
                except (TypeError, ValueError):
                    continue  # 'n.d.'
                region, level, mult = SERIES[code]
                rows.append((d, region, level, code, round(val * mult, 3)))
        df = pd.DataFrame(rows, columns=COLUMNS).sort_values(["Level", "Region", "date"]).reset_index(drop=True)
        logger.info(f"Fetched {len(df)} rows, {df['date'].min():%Y-%m} to {df['date'].max():%Y-%m}")
        return df

    def save_to_csv(self, df: pd.DataFrame):
        out = df.copy()
        out["date"] = out["date"].dt.strftime("%Y-%m-%d")
        path = save_dataset(out, self.filename, index=False)
        logger.info(f"Saved {len(out)} rows to {path}")

    def extract(self) -> pd.DataFrame:
        df = self.fetch_data()
        self.save_to_csv(df)
        return df


def run():
    """Fetch, save CSV and pass the series to the offline_io hook (pipeline entry point)."""
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from offline_io import track_run, record_series  # noqa: E402

    with track_run("pe_anchovy_landings") as stats:
        df = PeruAnchovyLandingsExtractor().extract()
        db = df.assign(date=df["date"].dt.date, value=pd.to_numeric(df["landings_t"], errors="coerce"))
        db = db.dropna(subset=["value"])
        db["dims"] = db.apply(lambda r: {"region": r["Region"], "level": r["Level"]}, axis=1)
        res = record_series(db[["date", "value", "dims"]], series_id="PE_ANCHOVY_LANDINGS_MONTHLY",
                            run_id=stats["run_id"])
        stats["rows_written"] += res.rows_written
        stats["rows_added"] += res.rows_added
        stats["rows_revised"] += res.rows_revised
        return df


if __name__ == "__main__":
    if "--csv-only" in sys.argv:
        PeruAnchovyLandingsExtractor().extract()
    else:
        run()
