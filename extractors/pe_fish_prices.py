"""Monthly Peruvian fishmeal and fish oil export unit values and shipped tonnes.

BCRPData traditional exports, all grades. Prices are USD per metric tonne,
not feed-grade spot quotes. The BCRP volume series are in thousands of tonnes.
"""
import math
import sys

import pandas as pd

if __package__:
    from .import_utils import save_dataset
    from .pe_anchovy_landings import BCRP_URL, _get_json, bcrp_period
else:
    from import_utils import save_dataset
    from pe_anchovy_landings import BCRP_URL, _get_json, bcrp_period


DATASET = "PE_FISH_PRICES_MONTHLY"
SERIES = {
    "PN38765BM": ("Harina", "Volumen", "fishmeal_t"),
    "PN38766BM": ("Harina", "Precio", "fishmeal_usd_t"),
    "PN38768BM": ("Aceite", "Volumen", "fish_oil_t"),
    "PN38769BM": ("Aceite", "Precio", "fish_oil_usd_t"),
}


def parse_bcrp(payload):
    names = [s["name"] for s in payload["config"]["series"]]
    if len(names) != len(SERIES):
        raise ValueError("Incomplete BCRP series list")
    for name, (product, measure, _) in zip(names, SERIES.values()):
        unit = "miles de toneladas" if measure == "Volumen" else "US$ por toneladas"
        if f"{product} de Pescado - {measure} ({unit})" not in name:
            raise ValueError(f"Unexpected BCRP column or unit: {name}")

    rows = []
    for period in payload["periods"]:
        values = period["values"]
        if len(values) != len(SERIES):
            raise ValueError(f"Incomplete BCRP period: {period['name']}")
        row = {"date": bcrp_period(period["name"])}
        for value, (_, measure, col) in zip(values, SERIES.values()):
            if value in (None, "", "n.d."):
                row[col] = None
                continue
            number = float(value)
            if not math.isfinite(number) or number < 0:
                raise ValueError(f"Invalid {col} for {period['name']}")
            if measure == "Volumen":
                row[col] = round(number * 1000, 3)
            else:
                row[col] = round(number, 2) if number else None
        rows.append(row)
    if not rows:
        raise ValueError("Empty BCRP response")
    df = pd.DataFrame(rows).sort_values("date").reset_index(drop=True)
    if df.date.duplicated().any():
        raise ValueError("Duplicate BCRP month")
    # Exclude unpublished trailing releases. Never roll a price forward.
    prices = ["fishmeal_usd_t", "fish_oil_usd_t"]
    df = df.dropna(subset=prices, how="all")
    if df.empty or df[prices].isna().all().any():
        raise ValueError("Missing BCRP price history")
    return df


def extract():
    url = BCRP_URL.format(codes="-".join(SERIES), start="2012-1",
                          end=pd.Timestamp.today().strftime("%Y-%m"))
    df = parse_bcrp(_get_json(url))
    if df.date.min() != pd.Timestamp("2012-01-01"):
        raise ValueError("Truncated BCRP history")
    save_dataset(df.assign(date=df.date.dt.strftime("%Y-%m-%d")), DATASET + ".csv", index=False)
    return df


def run():
    from offline_io import record_series, track_run

    with track_run("pe_fish_prices") as stats:
        df = extract()
        for product in ("fishmeal", "fish_oil"):
            values = df[["date", product + "_usd_t"]].dropna().copy()
            values.columns = ["date", "value"]
            values["date"] = values.date.dt.date
            values["dims"] = [{"product": product} for _ in values.index]
            result = record_series(values, series_id=DATASET, run_id=stats["run_id"])
            for key in ("rows_written", "rows_added", "rows_revised"):
                stats[key] += getattr(result, key)
        return df


if __name__ == "__main__":
    extract() if "--csv-only" in sys.argv else run()
