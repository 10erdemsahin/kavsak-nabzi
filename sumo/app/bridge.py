"""SUMO <-> Kafka köprüsü.

1. SUMO'yu TraCI ile başlatır, senaryo talebini yükler.
2. Her örnekleme adımında izlenen kavşakların giriş şeritlerini ölçer ve
   TOPIC_RAW'a yayınlar (her mesaj = bir şerit, bir an).
3. TOPIC_COMMANDS'tan gelen plan değişikliklerini (adaptif modda) SUMO'ya
   uygular ve gecikmeyi TOPIC_EVENTS'e yazar.
4. Koşu sonunda tripinfo/summary çıktıları ve run_meta.json üretir.

Ortam değişkenleri: SCENARIO, SEED, CONTROL_MODE (fixed|adaptive),
SIM_DURATION, REAL_TIME_FACTOR, KAFKA_BOOTSTRAP, TOPIC_* , *_DIR
"""
from __future__ import annotations

import json
import statistics
import sys
import time
from pathlib import Path

import sumolib
import traci

from bus import make_bus
from common import (
    env, load_network_config, monitored_tls, net_file, read_net, results_dir, write_json,
)
from generate_demand import generate
from plans import install_plans, switch_plan


def now_ms() -> int:
    return int(time.time() * 1000)


def allocate_event_clock(duration: float) -> int:
    """Koşular arası artan olay zamanı tabanı.

    Spark watermark'ı koşular boyunca küresel olduğundan her yeni koşunun
    olay zamanları bir öncekinden sonra başlamalıdır.
    """
    path = results_dir() / ".event_clock.json"
    last_end = 0
    if path.exists():
        try:
            last_end = int(json.loads(path.read_text())["last_end_ms"])
        except (ValueError, KeyError):
            last_end = 0
    base = max(now_ms(), last_end + 60_000)
    write_json(path, {"last_end_ms": base + int(duration * 1000)})
    return base


class LaneEvents:
    """Senaryodaki şerit kapanması olaylarını zamanında uygular ve geri alır."""

    def __init__(self, events: list[dict]):
        self.events = events
        self.active: dict[int, dict] = {}

    def step(self, sim_time: float) -> None:
        for i, ev in enumerate(self.events):
            if i not in self.active and ev["begin"] <= sim_time < ev["end"]:
                self.active[i] = self._apply(ev)
                print(f"[olay] t={sim_time:.0f} başladı: {ev['type']} {ev['resolved_edge']}")
            elif i in self.active and sim_time >= ev["end"]:
                self._restore(self.active.pop(i))
                print(f"[olay] t={sim_time:.0f} bitti: {ev['type']} {ev['resolved_edge']}")

    def _apply(self, ev: dict) -> dict:
        edge = ev["resolved_edge"]
        lanes = traci.edge.getLaneNumber(edge)
        lane_id = f"{edge}_0"  # en sağ şerit
        if lanes > 1:
            state = {"lane": lane_id, "allowed": traci.lane.getAllowed(lane_id)}
            traci.lane.setAllowed(lane_id, ["emergency"])
        else:
            state = {"lane": lane_id, "speed": traci.lane.getMaxSpeed(lane_id)}
            traci.lane.setMaxSpeed(lane_id, float(ev.get("fallback_speed", 3.0)))
        return state

    @staticmethod
    def _restore(state: dict) -> None:
        if "allowed" in state:
            traci.lane.setAllowed(state["lane"], state["allowed"])
        else:
            traci.lane.setMaxSpeed(state["lane"], state["speed"])


def main() -> int:
    cfg = load_network_config()
    sim = cfg["simulation"]
    scenario = env("SCENARIO", "normal")
    seed = int(env("SEED", "1"))
    mode = env("CONTROL_MODE", "adaptive").lower()
    if mode not in ("fixed", "adaptive"):
        raise SystemExit("CONTROL_MODE 'fixed' veya 'adaptive' olmalı")
    duration = float(env("SIM_DURATION", str(sim["duration"])))
    rtf = float(env("REAL_TIME_FACTOR", str(sim["real_time_factor"])))
    step_len = float(sim["step_length"])
    sample_every = max(1, int(round(float(sim["sample_interval"]) / step_len)))

    run_id = env("RUN_ID") or f"{scenario}_{mode}_s{seed}_{time.strftime('%Y%m%d-%H%M%S')}"
    topics = {k: env(f"TOPIC_{k.upper()}", f"traffic.{k}") for k in ("raw", "commands", "events")}

    # --- talep + çıktı klasörü ---
    demand_dir = generate(scenario, seed)
    manifest = json.loads((demand_dir / "manifest.json").read_text(encoding="utf-8"))
    out_dir = results_dir() / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    net = read_net(net_file(cfg))
    tls_ids = monitored_tls(net, cfg)
    lane_events = LaneEvents([e for e in manifest["events"] if e["type"] == "lane_closure"])

    window_s = float(env("SPARK_WINDOW", "15 seconds").split()[0])
    bus = make_bus(env("KAFKA_BOOTSTRAP"), topics["commands"], f"bridge-{run_id}",
                   raw_topic=topics["raw"], cfg=cfg, window_s=window_s)

    cmd = [
        sumolib.checkBinary("sumo"),
        "-n", str(net_file(cfg)),
        "-r", ",".join(str(demand_dir / f) for f in manifest["route_files"]),
        "--seed", str(seed),
        "--step-length", str(step_len),
        "--end", str(duration),
        "--time-to-teleport", str(sim.get("time_to_teleport", 300)),
        "--tripinfo-output", str(out_dir / "tripinfo.xml"),
        "--summary-output", str(out_dir / "summary.xml"),
        "--ignore-route-errors", "true",
        "--no-step-log", "true",
        "--duration-log.disable", "true",
        "--no-warnings", "true",
    ]
    print(f"[köprü] koşu={run_id} kavşaklar={tls_ids} rtf={rtf}")
    traci.start(cmd)

    plans_cfg = cfg["plans"]
    current_plan, lane_groups = install_plans(tls_ids, plans_cfg)
    tls_lanes = {}
    lane_edge = {}
    for tls in tls_ids:
        lanes = list(dict.fromkeys(traci.trafficlight.getControlledLanes(tls)))
        tls_lanes[tls] = lanes
        for ln in lanes:
            lane_edge[ln] = traci.lane.getEdgeID(ln)

    event_base = allocate_event_clock(duration)
    queue_samples: list[float] = []
    per_tls_queue = {t: [] for t in tls_ids}
    applied_events: list[dict] = []
    ignored_commands = 0
    wall_start = time.time()
    step = 0

    try:
        while traci.simulation.getTime() < duration and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            step += 1
            sim_time = traci.simulation.getTime()
            lane_events.step(sim_time)

            if step % sample_every == 0:
                emit = now_ms()
                event_ts = event_base + int(sim_time * 1000)
                total_halting = 0
                for tls in tls_ids:
                    lanes = tls_lanes[tls]
                    tls_halting = 0
                    for ln in lanes:
                        halting = traci.lane.getLastStepHaltingNumber(ln)
                        tls_halting += halting
                        bus.publish(topics["raw"], tls, {
                            "run_id": run_id, "scenario": scenario, "mode": mode, "seed": seed,
                            "tls_id": tls, "lane_id": ln, "edge_id": lane_edge[ln],
                            "lane_count": len(lanes),
                            "phase_group": lane_groups[tls].get(ln, -1),
                            "sim_time": sim_time, "event_ts": event_ts, "emit_ts": emit,
                            "vehicles": traci.lane.getLastStepVehicleNumber(ln),
                            "halting": halting,
                            "mean_speed": traci.lane.getLastStepMeanSpeed(ln),
                            # TraCI doluluğu 0-1 oranı olarak verir -> yüzdeye çevir
                            "occupancy_pct": traci.lane.getLastStepOccupancy(ln) * 100.0,
                            "waiting_time": traci.lane.getWaitingTime(ln),
                            "current_plan": current_plan[tls],
                        })
                    per_tls_queue[tls].append(tls_halting)
                    total_halting += tls_halting
                queue_samples.append(total_halting)

            # --- kontrol komutları ---
            for c in bus.poll_commands():
                if c.get("run_id") != run_id or c.get("tls_id") not in current_plan:
                    continue
                if mode != "adaptive":
                    ignored_commands += 1
                    continue
                tls, target = c["tls_id"], c["plan"]
                if target == current_plan[tls]:
                    continue
                switch_plan(tls, target)
                applied = now_ms()
                ev = {
                    "run_id": run_id, "scenario": scenario, "mode": mode, "seed": seed,
                    "tls_id": tls, "sim_time": sim_time,
                    "from_plan": current_plan[tls], "to_plan": target,
                    "level": c.get("level"), "reason": c.get("reason"),
                    "source_emit_ts": c.get("source_emit_ts"),
                    "spark_processed_ts": c.get("spark_processed_ts"),
                    "decided_ts": c.get("decided_ts"),
                    "applied_ts": applied,
                    "e2e_latency_ms": applied - int(c.get("source_emit_ts") or applied),
                }
                current_plan[tls] = target
                applied_events.append(ev)
                bus.publish(topics["events"], tls, ev)
                print(f"[plan] t={sim_time:.0f} {tls}: {ev['from_plan']} -> {target} "
                      f"(uçtan uca {ev['e2e_latency_ms']} ms)")

            # --- gerçek zamanlı hız sınırlama ---
            if rtf > 0:
                ahead = (wall_start + sim_time / rtf) - time.time()
                if ahead > 0:
                    time.sleep(ahead)
    finally:
        sim_end = traci.simulation.getTime()
        traci.close()
        bus.close()

    wall = time.time() - wall_start
    latencies = [e["e2e_latency_ms"] for e in applied_events]
    meta = {
        "run_id": run_id, "scenario": scenario, "seed": seed, "mode": mode,
        "network": cfg["network"]["name"], "tls_ids": tls_ids,
        "sim_duration": sim_end, "wall_seconds": round(wall, 2), "real_time_factor": rtf,
        "records_published": bus.published,
        "records_per_sec": round(bus.published / wall, 1) if wall > 0 else None,
        "avg_queue_total": statistics.fmean(queue_samples) if queue_samples else 0,
        "avg_queue_per_tls": {t: (statistics.fmean(v) if v else 0) for t, v in per_tls_queue.items()},
        "plan_changes": len(applied_events),
        "ignored_commands": ignored_commands,
        "e2e_latency_ms_mean": statistics.fmean(latencies) if latencies else None,
        "e2e_latency_ms_p95": (sorted(latencies)[int(0.95 * (len(latencies) - 1))] if latencies else None),
        "events": applied_events,
        "manifest": manifest,
    }
    write_json(out_dir / "run_meta.json", meta)
    print(f"[köprü] bitti: {bus.published} kayıt, {wall:.1f} sn, {len(applied_events)} plan değişikliği "
          f"-> {out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
