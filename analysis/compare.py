"""Sabit zamanlı ve adaptif kontrolün karşılaştırması.

RESULTS_DIR altındaki her koşu klasörünü (run_meta.json + tripinfo.xml) okur,
tohumlar üzerinden ortalama alır ve şunları üretir:
    summary/runs.csv          – koşu bazında tüm metrikler
    summary/summary.csv       – senaryo x mod ortalama ve standart sapma
    summary/comparison.csv    – adaptifin sabite göre yüzde değişimi
    summary/comparison.md     – rapora doğrudan eklenebilecek tablo
    summary/figures/*.png     – karşılaştırma grafikleri
"""
from __future__ import annotations

import json
import os
import xml.etree.ElementTree as ET
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

RESULTS = Path(os.environ.get("RESULTS_DIR", "results"))
OUT = RESULTS / "summary"

# metrik: (etiket, düşük değer daha iyi mi?)
METRICS = {
    "avg_waiting_time": ("Ort. bekleme süresi (sn)", True),
    "avg_travel_time": ("Ort. seyahat süresi (sn)", True),
    "avg_time_loss": ("Ort. zaman kaybı (sn)", True),
    "avg_stops": ("Ort. duruş sayısı", True),
    "avg_queue": ("Ort. kuyruk (araç)", True),
    "avg_speed_kmh": ("Ort. hız (km/sa)", False),
    "throughput_vph": ("Throughput (araç/sa)", False),
}
SYSTEM_METRICS = {
    "e2e_latency_ms_mean": "Ort. uçtan uca gecikme (ms)",
    "e2e_latency_ms_p95": "P95 uçtan uca gecikme (ms)",
    "records_per_sec": "Yayınlanan kayıt/sn",
    "plan_changes": "Plan değişikliği sayısı",
}


def parse_tripinfo(path: Path) -> dict:
    n = dur = wait = stops = loss = speed = 0.0
    for _, el in ET.iterparse(path, events=("end",)):
        if el.tag != "tripinfo":
            continue
        d = float(el.get("duration", 0))
        n += 1
        dur += d
        wait += float(el.get("waitingTime", 0))
        stops += float(el.get("waitingCount", 0))
        loss += float(el.get("timeLoss", 0))
        if d > 0:
            speed += float(el.get("routeLength", 0)) / d * 3.6
        el.clear()
    if n == 0:
        return {"trips": 0}
    return {
        "trips": int(n), "avg_travel_time": dur / n, "avg_waiting_time": wait / n,
        "avg_stops": stops / n, "avg_time_loss": loss / n, "avg_speed_kmh": speed / n,
    }


def load_runs() -> pd.DataFrame:
    rows = []
    for meta_path in sorted(RESULTS.glob("*/run_meta.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        trip = meta_path.parent / "tripinfo.xml"
        if not trip.exists():
            continue
        row = {k: meta.get(k) for k in ("run_id", "scenario", "mode", "seed", "sim_duration")}
        row.update(parse_tripinfo(trip))
        row["avg_queue"] = meta.get("avg_queue_total")
        hours = (meta.get("sim_duration") or 0) / 3600
        row["throughput_vph"] = row["trips"] / hours if hours else None
        for k in SYSTEM_METRICS:
            row[k] = meta.get(k)
        rows.append(row)
    return pd.DataFrame(rows)


def main() -> None:
    df = load_runs()
    if df.empty:
        raise SystemExit(f"{RESULTS} altında tamamlanmış koşu bulunamadı")
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "figures").mkdir(exist_ok=True)
    # aynı senaryo/mod/tohum için birden fazla koşu varsa en sonuncuyu al
    df = df.sort_values("run_id").drop_duplicates(["scenario", "mode", "seed"], keep="last")
    df.to_csv(OUT / "runs.csv", index=False)

    cols = list(METRICS) + list(SYSTEM_METRICS)
    summary = df.groupby(["scenario", "mode"])[cols].agg(["mean", "std"]).round(3)
    summary.to_csv(OUT / "summary.csv")

    means = df.groupby(["scenario", "mode"])[list(METRICS)].mean()
    comp_rows = []
    for scenario in sorted(df["scenario"].unique()):
        if (scenario, "fixed") not in means.index or (scenario, "adaptive") not in means.index:
            continue
        f, a = means.loc[(scenario, "fixed")], means.loc[(scenario, "adaptive")]
        for m, (label, lower_better) in METRICS.items():
            change = (a[m] - f[m]) / f[m] * 100 if f[m] else float("nan")
            improvement = -change if lower_better else change
            comp_rows.append({"senaryo": scenario, "metrik": label, "sabit": round(f[m], 2),
                              "adaptif": round(a[m], 2), "degisim_%": round(change, 2),
                              "iyilesme_%": round(improvement, 2)})
    comp = pd.DataFrame(comp_rows)
    comp.to_csv(OUT / "comparison.csv", index=False)

    if not comp.empty:
        lines = ["| Senaryo | Metrik | Sabit | Adaptif | Değişim % | İyileşme % |", "|---|---|---|---|---|---|"]
        for r in comp.itertuples(index=False):
            lines.append(f"| {r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} |")
        (OUT / "comparison.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # --- grafikler ---
    stds = df.groupby(["scenario", "mode"])[list(METRICS)].std()
    for m, (label, _) in METRICS.items():
        pivot = means[m].unstack("mode")
        err = stds[m].unstack("mode")
        order = [c for c in ("fixed", "adaptive") if c in pivot.columns]
        ax = pivot[order].plot(kind="bar", yerr=err[order], capsize=4, figsize=(8, 4.5),
                               color=["#9aa5b1", "#2f80ed"][: len(order)], rot=0)
        ax.set_title(label)
        ax.set_xlabel("Senaryo")
        ax.set_ylabel(label)
        ax.legend(["Sabit zamanlı" if c == "fixed" else "Adaptif" for c in order])
        ax.grid(axis="y", alpha=0.3)
        plt.tight_layout()
        plt.savefig(OUT / "figures" / f"{m}.png", dpi=150)
        plt.close()

    print(df[["scenario", "mode", "seed", "trips", "avg_waiting_time", "avg_queue"]].to_string(index=False))
    print(f"\nÇıktılar: {OUT}")


if __name__ == "__main__":
    main()
