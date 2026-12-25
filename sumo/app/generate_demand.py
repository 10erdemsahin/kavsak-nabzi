"""Senaryo ve tohuma göre tekrarlanabilir sentetik trafik talebi üretir.

Çıktı klasörü: GENERATED_DIR/<senaryo>_s<tohum>/
    trips.xml      – randomTrips ile taban talep
    events.rou.xml – senaryoya özel ek akışlar (ani talep artışı, yan yol katılımı)
    manifest.json  – çözümlenmiş kenarlar ve parametreler

Aynı senaryo+tohum için sabit zamanlı ve adaptif koşular AYNI dosyaları kullanır.

Kullanım:
    python generate_demand.py --scenario directional_surge --seed 1
    python generate_demand.py --all --seeds 1 2 3
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path
from xml.sax.saxutils import quoteattr

from common import (
    generated_dir, load_network_config, load_scenarios, net_file, pick_destinations,
    read_net, resolve_edge, write_json,
)


def scenario_dir(scenario: str, seed: int) -> Path:
    return generated_dir() / f"{scenario}_s{seed}"


def run_random_trips(net_path: Path, out: Path, seed: int, duration: int, period: float, defaults: dict) -> None:
    script = Path(os.environ["SUMO_HOME"]) / "tools" / "randomTrips.py"
    cmd = [
        sys.executable, str(script),
        "-n", str(net_path),
        "-o", out.name,
        "-r", "routes.rou.xml",
        "--seed", str(seed),
        "-b", "0", "-e", str(duration),
        "-p", str(period),
        "--fringe-factor", str(defaults.get("fringe_factor", 5)),
        "--min-distance", str(defaults.get("min_distance", 250)),
        "--vehicle-class", "passenger",
        "--prefix", "base_",
        "--trip-attributes", 'departLane="best" departSpeed="max"',
        "--validate",
    ]
    # senaryo klasöründe çalıştır: ara dosyalar oraya yazılır
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, cwd=out.parent)


def write_event_flows(path: Path, flows: list[dict]) -> None:
    lines = ['<?xml version="1.0" encoding="UTF-8"?>', "<routes>"]
    for f in sorted(flows, key=lambda x: (x["begin"], x["id"])):
        attrs = " ".join(f"{k}={quoteattr(str(v))}" for k, v in f.items())
        lines.append(f'    <flow {attrs} departLane="best" departSpeed="max"/>')
    lines.append("</routes>")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def generate(scenario: str, seed: int, force: bool = False) -> Path:
    cfg = load_network_config()
    sc_cfg = load_scenarios()
    defaults = sc_cfg.get("defaults", {})
    if scenario not in sc_cfg["scenarios"]:
        raise SystemExit(f"Bilinmeyen senaryo: {scenario}. Seçenekler: {list(sc_cfg['scenarios'])}")
    sc = sc_cfg["scenarios"][scenario]

    out_dir = scenario_dir(scenario, seed)
    manifest_path = out_dir / "manifest.json"
    if manifest_path.exists() and not force:
        print(f"[talep] mevcut: {out_dir}")
        return out_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    net_path = net_file(cfg)
    duration = int(cfg["simulation"]["duration"])
    print(f"[talep] {scenario} / tohum {seed} üretiliyor...")
    run_random_trips(net_path, out_dir / "trips.xml", seed, duration, sc["base_period"], defaults)

    net = read_net(net_path)
    flows, resolved = [], []
    for i, ev in enumerate(sc.get("events", [])):
        edge_id = resolve_edge(net, cfg, ev)
        item = dict(ev, resolved_edge=edge_id)
        if ev["type"] == "flow":
            dests = pick_destinations(net, edge_id, int(defaults.get("destinations", 3)),
                                      seed * 1000 + i, float(defaults.get("min_distance", 250)))
            per_dest = float(ev["vehs_per_hour"]) / len(dests)
            for j, dest in enumerate(dests):
                flows.append({
                    "id": f"ev{i}_{j}", "from": edge_id, "to": dest,
                    "begin": ev["begin"], "end": ev["end"], "vehsPerHour": round(per_dest, 2),
                })
            item["destinations"] = dests
        resolved.append(item)
    write_event_flows(out_dir / "events.rou.xml", flows)

    write_json(manifest_path, {
        "scenario": scenario, "seed": seed, "duration": duration,
        "description": sc.get("description", ""),
        "route_files": ["trips.xml", "events.rou.xml"],
        "events": resolved,
    })
    print(f"[talep] hazır: {out_dir}")
    return out_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenario")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--all", action="store_true", help="tüm senaryolar")
    parser.add_argument("--seeds", type=int, nargs="*", default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    scenarios = list(load_scenarios()["scenarios"]) if args.all else [args.scenario]
    if not scenarios or scenarios == [None]:
        parser.error("--scenario veya --all gerekli")
    seeds = args.seeds or [args.seed]
    for sc in scenarios:
        for seed in seeds:
            generate(sc, seed, args.force)


if __name__ == "__main__":
    main()
