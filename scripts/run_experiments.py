"""Deney koşucusu: her senaryo x her kontrol modu x her tohum.

Aynı senaryo+tohum için iki mod aynı rota dosyalarını, aynı simülasyon
süresini ve aynı başlangıç koşullarını kullanır (adil karşılaştırma).

Kullanım (proje kök klasöründen):
    python scripts/run_experiments.py                      # tüm senaryolar, tohum 1 2 3
    python scripts/run_experiments.py --scenarios normal --seeds 1
    python scripts/run_experiments.py --duration 600       # hızlı deneme
"""
import argparse
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def compose(*args: str, env: dict | None = None) -> None:
    cmd = ["docker", "compose", *args]
    if env:
        extra = []
        for k, v in env.items():
            extra += ["-e", f"{k}={v}"]
        # 'run' alt komutundan sonra -e bayrakları gelir
        idx = cmd.index("run") + 1
        cmd[idx:idx] = extra
    print("$", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=ROOT, check=True)


def main() -> int:
    scenarios_all = list(yaml.safe_load((ROOT / "config" / "scenarios.yaml").read_text(encoding="utf-8"))["scenarios"])
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenarios", nargs="*", default=scenarios_all)
    p.add_argument("--seeds", nargs="*", type=int, default=[1, 2, 3])
    p.add_argument("--modes", nargs="*", default=["fixed", "adaptive"])
    p.add_argument("--duration", type=int, default=None, help="simülasyon süresini geçersiz kıl (sn)")
    p.add_argument("--rtf", type=float, default=None, help="gerçek zaman çarpanını geçersiz kıl")
    p.add_argument("--fast-fixed", action="store_true",
                   help="sabit zamanlı koşuları olabildiğince hızlı çalıştır (sonuçlar değişmez, dashboard verisi seyrekleşir)")
    p.add_argument("--skip-analysis", action="store_true")
    args = p.parse_args()

    compose("up", "-d", "--build", "kafka", "kafka-init", "clickhouse", "spark", "decision-service", "grafana")
    compose("--profile", "tools", "run", "--rm", "demand-generator", "--all", "--seeds", *map(str, args.seeds))

    total = len(args.scenarios) * len(args.seeds) * len(args.modes)
    n = 0
    for scenario in args.scenarios:
        for seed in args.seeds:
            for mode in args.modes:
                n += 1
                print(f"\n=== [{n}/{total}] {scenario} | tohum {seed} | {mode} ===", flush=True)
                env = {"SCENARIO": scenario, "SEED": seed, "CONTROL_MODE": mode}
                if args.duration:
                    env["SIM_DURATION"] = args.duration
                if mode == "fixed" and args.fast_fixed:
                    env["REAL_TIME_FACTOR"] = 0
                elif args.rtf is not None:
                    env["REAL_TIME_FACTOR"] = args.rtf
                compose("run", "--rm", "--no-deps", "sumo-bridge", env=env)

    if not args.skip_analysis:
        compose("--profile", "tools", "run", "--rm", "--build", "analysis")
    return 0


if __name__ == "__main__":
    sys.exit(main())
