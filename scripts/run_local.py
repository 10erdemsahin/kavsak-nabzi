"""Docker'sız yerel deneme koşucusu (geliştirme ve eşik ayarı için).

Kafka/Spark yerine köprünün 'local' modu kullanılır: pencere göstergeleri
ve eşik kuralları aynı süreçte hesaplanır. Resmi deney sonuçları için
scripts/run_experiments.py (Kafka + Spark hattı) kullanılmalıdır.

Gereksinim:  pip install eclipse-sumo==1.21.0 traci==1.21.0 sumolib==1.21.0 PyYAML pandas matplotlib

Kullanım (proje kök klasöründen):
    python scripts/run_local.py                                  # tüm senaryolar, tohum 1, iki mod
    python scripts/run_local.py --scenarios directional_surge --seeds 1 2 3
    python scripts/run_local.py --duration 900 --no-analysis
"""
import argparse
import os
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    all_sc = list(yaml.safe_load((ROOT / "config" / "scenarios.yaml").read_text(encoding="utf-8"))["scenarios"])
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenarios", nargs="*", default=all_sc)
    p.add_argument("--seeds", nargs="*", type=int, default=[1])
    p.add_argument("--modes", nargs="*", default=["fixed", "adaptive"])
    p.add_argument("--duration", type=int, default=None)
    p.add_argument("--results", default=str(ROOT / "results" / "local"))
    p.add_argument("--no-analysis", action="store_true")
    args = p.parse_args()

    import sumo  # eclipse-sumo paketi

    env = dict(os.environ)
    env.update({
        "SUMO_HOME": sumo.SUMO_HOME,
        "CONFIG_DIR": str(ROOT / "config"),
        "SUMO_DIR": str(ROOT / "sumo"),
        "GENERATED_DIR": str(ROOT / "sumo" / "generated"),
        "RESULTS_DIR": args.results,
        "KAFKA_BOOTSTRAP": "local",
        "REAL_TIME_FACTOR": "0",
        "PYTHONIOENCODING": "utf-8",
    })
    if args.duration:
        env["SIM_DURATION"] = str(args.duration)

    for sc in args.scenarios:
        for seed in args.seeds:
            for mode in args.modes:
                print(f"\n=== {sc} | tohum {seed} | {mode} ===", flush=True)
                run_env = dict(env, SCENARIO=sc, SEED=str(seed), CONTROL_MODE=mode,
                               RUN_ID=f"{sc}_{mode}_s{seed}")
                subprocess.run([sys.executable, str(ROOT / "sumo" / "app" / "bridge.py")],
                               env=run_env, check=True)

    if not args.no_analysis:
        subprocess.run([sys.executable, str(ROOT / "analysis" / "compare.py")],
                       env=dict(env, RESULTS_DIR=args.results), check=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
