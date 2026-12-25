"""Karar servisi – kontrol katmanı.

Spark'ın ürettiği pencere göstergelerini (TOPIC_METRICS) okur, eşik
kurallarını uygular:
  * her değerlendirmeyi TOPIC_DECISIONS'a yazar (dashboard ve analiz için),
  * plan değişikliği gerekiyorsa ve koşu adaptif moddaysa TOPIC_COMMANDS'a
    komut gönderir. Komutu SUMO köprüsü TraCI ile uygular.

Sabit zamanlı koşularda da değerlendirme yapılır ve 'ne yapardı' kaydedilir,
ancak komut gönderilmez.
"""
from __future__ import annotations

import json
import os
import signal
import time
from pathlib import Path

import yaml
from confluent_kafka import Consumer, Producer

from rules import TlsController


def env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


def load_config() -> dict:
    path = Path(env("CONFIG_DIR", "/app/config")) / "network.yaml"
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def main() -> None:
    cfg = load_config()
    thresholds = cfg["thresholds"]
    plans = cfg["plans"]
    bootstrap = env("KAFKA_BOOTSTRAP", "kafka:9092")
    t_metrics = env("TOPIC_METRICS", "traffic.metrics")
    t_decisions = env("TOPIC_DECISIONS", "traffic.decisions")
    t_commands = env("TOPIC_COMMANDS", "signal.commands")

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": env("DECISION_GROUP_ID", "decision-service"),
        "auto.offset.reset": "latest",
    })
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
    consumer.subscribe([t_metrics])

    controllers: dict[tuple[str, str], TlsController] = {}
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    print(f"[karar] dinleniyor: {t_metrics} -> {t_decisions}, {t_commands}", flush=True)

    while running:
        msg = consumer.poll(0.5)
        if msg is None or msg.error():
            continue
        try:
            m = json.loads(msg.value())
        except (ValueError, TypeError):
            continue

        key = (m["run_id"], m["tls_id"])
        ctrl = controllers.get(key)
        if ctrl is None:
            ctrl = TlsController(thresholds, plans["level_to_plan"],
                                 current_plan=m.get("current_plan") or plans["default"],
                                 directional=plans.get("directional"))
            controllers[key] = ctrl

        sim_time = float(m.get("sim_time_end") or 0)
        d = ctrl.update(m, sim_time)
        decided = int(time.time() * 1000)
        adaptive = m.get("mode") == "adaptive"

        record = {
            "run_id": m["run_id"], "scenario": m.get("scenario"), "mode": m.get("mode"),
            "seed": m.get("seed"), "tls_id": m["tls_id"],
            "window_start": m.get("window_start"), "window_end": m.get("window_end"),
            "sim_time": sim_time, "level": d.level,
            "current_plan": d.current_plan, "target_plan": d.target_plan,
            "action": d.action if (adaptive or d.action == "hold") else "switch_simulated",
            "reason": d.reason, "streak": d.streak,
            "queue_avg": m.get("queue_avg"), "waiting_avg": m.get("waiting_avg"),
            "occupancy_avg": m.get("occupancy_avg"), "speed_avg": m.get("speed_avg"),
            **{f"queue_g{g}": m.get(f"queue_g{g}") for g in range(4)},
            "source_emit_ts": m.get("last_emit_ts"),
            "spark_processed_ts": m.get("processed_ts"),
            "decided_ts": decided,
        }
        producer.produce(t_decisions, key=m["tls_id"].encode(), value=json.dumps(record).encode())

        if d.action == "switch" and adaptive:
            command = {
                "run_id": m["run_id"], "tls_id": m["tls_id"], "plan": d.target_plan,
                "level": d.level, "reason": d.reason, "sim_time": sim_time,
                "source_emit_ts": m.get("last_emit_ts"),
                "spark_processed_ts": m.get("processed_ts"),
                "decided_ts": decided,
            }
            producer.produce(t_commands, key=m["tls_id"].encode(), value=json.dumps(command).encode())
            print(f"[karar] {m['run_id']} {m['tls_id']}: {d.current_plan} -> {d.target_plan} ({d.reason})",
                  flush=True)
        producer.poll(0)

    producer.flush(10)
    consumer.close()


if __name__ == "__main__":
    main()
