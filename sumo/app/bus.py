"""Kafka erişim katmanı.

KAFKA_BOOTSTRAP=none verilirse Kafka'sız çalışan NullBus kullanılır
(yerel testler ve sabit zamanlı hızlı koşular için).
"""
from __future__ import annotations

import json
import time


class NullBus:
    """Mesajları sadece sayar; komut üretmez."""

    def __init__(self) -> None:
        self.published = 0

    def publish(self, topic: str, key: str, value: dict) -> None:
        self.published += 1

    def poll_commands(self) -> list[dict]:
        return []

    def close(self) -> None:
        pass


class KafkaBus:
    def __init__(self, bootstrap: str, command_topic: str, group_id: str) -> None:
        from confluent_kafka import Consumer, Producer

        self.published = 0
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "linger.ms": 20,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 500000,
        })
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        self._assigned = False
        self.consumer.subscribe([command_topic], on_assign=self._on_assign)
        self._wait_for_assignment()

    def _on_assign(self, consumer, partitions) -> None:
        self._assigned = True

    def _wait_for_assignment(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        while not self._assigned and time.time() < deadline:
            self.consumer.poll(0.5)
        if not self._assigned:
            print("[kafka] UYARI: komut topic'ine atama yapılamadı, komutlar kaçabilir")

    def publish(self, topic: str, key: str, value: dict) -> None:
        payload = json.dumps(value, separators=(",", ":")).encode()
        while True:
            try:
                self.producer.produce(topic, key=key.encode(), value=payload)
                break
            except BufferError:
                self.producer.poll(0.1)
        self.producer.poll(0)
        self.published += 1

    def poll_commands(self) -> list[dict]:
        out = []
        while True:
            msg = self.consumer.poll(0)
            if msg is None:
                break
            if msg.error():
                continue
            try:
                out.append(json.loads(msg.value()))
            except (ValueError, TypeError):
                continue
        return out

    def close(self) -> None:
        self.producer.flush(30)
        self.consumer.close()


class LocalLoopBus(NullBus):
    """Kafka/Spark olmadan kontrol döngüsünü yerelde test etmek için.

    Spark işiyle aynı formüllerle simülasyon saatine göre tumbling pencere
    göstergeleri hesaplar ve karar servisinin kurallarını (decision/rules.py)
    aynı süreçte uygular. Sadece geliştirme/eşik ayarı içindir; resmi deneyler
    Kafka + Spark hattı üzerinden yapılır.
    """

    def __init__(self, raw_topic: str, cfg: dict, window_s: float) -> None:
        super().__init__()
        import os
        import sys
        from pathlib import Path

        decision_dir = os.environ.get("DECISION_DIR") or str(Path(__file__).resolve().parents[2] / "decision")
        sys.path.insert(0, decision_dir)
        from rules import TlsController  # noqa: WPS433

        self._controller_cls = TlsController
        self.raw_topic = raw_topic
        self.cfg = cfg
        self.window_s = window_s
        self.window_idx: int | None = None
        self.acc: dict[str, dict] = {}
        self.controllers: dict[str, object] = {}
        self.pending: list[dict] = []
        self.metrics_log: list[dict] = []

    def publish(self, topic: str, key: str, value: dict) -> None:
        super().publish(topic, key, value)
        if topic != self.raw_topic:
            return
        idx = int(value["sim_time"] // self.window_s)
        if self.window_idx is None:
            self.window_idx = idx
        if idx > self.window_idx:
            self._close_window()
            self.window_idx = idx
        a = self.acc.setdefault(value["tls_id"], {
            "n": 0, "lanes": value["lane_count"], "halting": 0, "veh": 0, "wait": 0.0,
            "speed_w": 0.0, "occ": 0.0, "t_end": 0.0, "emit": 0, "plan": value["current_plan"],
            "run_id": value["run_id"], "mode": value["mode"], "groups": [0, 0, 0, 0],
        })
        a["n"] += 1
        a["halting"] += value["halting"]
        if 0 <= value.get("phase_group", -1) < 4:
            a["groups"][value["phase_group"]] += value["halting"]
        a["veh"] += value["vehicles"]
        a["wait"] += value["waiting_time"]
        a["speed_w"] += value["mean_speed"] * value["vehicles"]
        a["occ"] += value["occupancy_pct"]
        a["t_end"] = max(a["t_end"], value["sim_time"])
        a["emit"] = max(a["emit"], value["emit_ts"])
        a["plan"] = value["current_plan"]

    def _close_window(self) -> None:
        plans = self.cfg["plans"]
        for tls, a in self.acc.items():
            samples = a["n"] / max(a["lanes"], 1)
            m = {
                "tls_id": tls, "sim_time_end": a["t_end"],
                "queue_avg": a["halting"] / samples,
                "waiting_avg": a["wait"] / max(a["veh"], 1),
                "speed_avg": a["speed_w"] / a["veh"] if a["veh"] else None,
                "occupancy_avg": a["occ"] / a["n"],
                **{f"queue_g{g}": a["groups"][g] / samples for g in range(4)},
            }
            ctrl = self.controllers.get(tls)
            if ctrl is None:
                ctrl = self._controller_cls(self.cfg["thresholds"], plans["level_to_plan"], current_plan=a["plan"],
                                            directional=plans.get("directional"))
                self.controllers[tls] = ctrl
            d = ctrl.update(m, a["t_end"])
            m.update(level=d.level, action=d.action, plan=a["plan"], target=d.target_plan)
            self.metrics_log.append(m)
            if d.action == "switch":
                self.pending.append({
                    "run_id": a["run_id"], "tls_id": tls, "plan": d.target_plan, "level": d.level,
                    "reason": d.reason, "source_emit_ts": a["emit"],
                    "spark_processed_ts": int(time.time() * 1000), "decided_ts": int(time.time() * 1000),
                })
        self.acc = {}

    def poll_commands(self) -> list[dict]:
        out, self.pending = self.pending, []
        return out

    def close(self) -> None:
        if not self.metrics_log:
            return
        from collections import Counter

        levels = Counter((m["tls_id"], m["level"]) for m in self.metrics_log)
        print("[yerel-döngü] pencere düzeyleri (kavşak, düzey): adet")
        for (tls, lvl), n in sorted(levels.items()):
            print(f"    {tls[:40]:40} {lvl:6} {n}")
        for key in ("queue_avg", "waiting_avg", "occupancy_avg"):
            vals = sorted(m[key] for m in self.metrics_log)
            print(f"    {key:14} medyan={vals[len(vals) // 2]:.2f}  p90={vals[int(len(vals) * 0.9)]:.2f}  "
                  f"maks={vals[-1]:.2f}")


def make_bus(bootstrap: str | None, command_topic: str, group_id: str, raw_topic: str = "traffic.raw",
             cfg: dict | None = None, window_s: float = 15.0):
    if bootstrap and bootstrap.lower() == "local":
        print("[kafka] yerel döngü modu (Kafka/Spark yok, kurallar süreç içinde)")
        return LocalLoopBus(raw_topic, cfg or {}, window_s)
    if not bootstrap or bootstrap.lower() == "none":
        print("[kafka] devre dışı (NullBus)")
        return NullBus()
    return KafkaBus(bootstrap, command_topic, group_id)
