"""Grafana dashboard JSON'unu üretir -> grafana/dashboards/kavsak-nabzi.json

Panel eklemek/değiştirmek için bu dosyayı düzenleyip çalıştırın:
    python scripts/build_dashboard.py
"""
import json
from pathlib import Path

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
RUN = "run_id = '${run_id}'"
OUT = Path(__file__).resolve().parents[1] / "grafana" / "dashboards" / "kavsak-nabzi.json"

_panel_id = 0


def target(sql: str) -> dict:
    return {"refId": "A", "datasource": DS, "editorType": "sql", "format": 1, "queryType": "table", "rawSql": sql}


def panel(kind: str, title: str, sql: str, x: int, y: int, w: int, h: int,
          partition: bool = False, unit: str | None = None, extra: dict | None = None) -> dict:
    global _panel_id
    _panel_id += 1
    p = {
        "id": _panel_id, "type": kind, "title": title, "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": [target(sql)],
        "fieldConfig": {"defaults": {}, "overrides": []},
        "options": {},
    }
    if unit:
        p["fieldConfig"]["defaults"]["unit"] = unit
    if partition:
        p["transformations"] = [{"id": "partitionByValues", "options": {"fields": ["tls_id"], "keepFields": False}}]
    if extra:
        for k, v in extra.items():
            p[k] = v
    return p


def series(title: str, column: str, unit: str, x: int, y: int) -> dict:
    sql = f"SELECT processed_time AS time, tls_id, {column} FROM metrics WHERE {RUN} ORDER BY time"
    return panel("timeseries", title, sql, x, y, 12, 8, partition=True, unit=unit)


LEVEL_COLORS = {
    "mappings": [{"type": "value", "options": {
        "LOW": {"color": "green", "index": 0},
        "MEDIUM": {"color": "orange", "index": 1},
        "HIGH": {"color": "red", "index": 2},
    }}],
}

panels = [
    panel("table", "Kavşakların anlık durumu",
          "SELECT tls_id AS `Kavşak`, argMax(level, decided_ts) AS `Yoğunluk`, "
          "argMax(if(action = 'switch', target_plan, current_plan), decided_ts) AS `Aktif plan`, "
          "round(argMax(queue_avg, decided_ts), 1) AS `Kuyruk (araç)`, "
          "round(argMax(waiting_avg, decided_ts), 1) AS `Bekleme (sn)`, "
          "round(argMax(occupancy_avg, decided_ts), 1) AS `Doluluk (%)`, "
          "max(sim_time) AS `Sim. saati (sn)` "
          f"FROM decisions WHERE {RUN} GROUP BY tls_id ORDER BY tls_id",
          0, 0, 16, 7,
          extra={"fieldConfig": {"defaults": {"custom": {"cellOptions": {"type": "color-background"}}},
                                 "overrides": [], **{}},
                 "options": {"showHeader": True}}),
    panel("stat", "Plan değişikliği sayısı",
          f"SELECT count() AS degisiklik FROM signal_events WHERE {RUN}", 16, 0, 4, 7),
    panel("stat", "Ort. uçtan uca gecikme",
          f"SELECT avg(e2e_latency_ms) AS gecikme FROM signal_events WHERE {RUN}", 20, 0, 4, 7, unit="ms"),
    panel("state-timeline", "Seçili sinyal planı (kavşak bazında)",
          f"SELECT processed_time AS time, tls_id, current_plan FROM metrics WHERE {RUN} ORDER BY time",
          0, 7, 24, 7, partition=True),
    panel("state-timeline", "Yoğunluk düzeyi (kavşak bazında)",
          f"SELECT decided_time AS time, tls_id, level FROM decisions WHERE {RUN} ORDER BY time",
          0, 14, 24, 7, partition=True),
    series("Ortalama kuyruk uzunluğu", "queue_avg", "short", 0, 21),
    series("Ortalama bekleme süresi", "waiting_avg", "s", 12, 21),
    series("Ortalama hız", "speed_avg", "velocityms", 0, 29),
    series("Ortalama doluluk", "occupancy_avg", "percent", 12, 29),
    panel("table", "Kontrol değişiklikleri zaman çizelgesi",
          "SELECT applied_time AS `Zaman`, sim_time AS `Sim sn`, tls_id AS `Kavşak`, "
          "from_plan AS `Önceki`, to_plan AS `Yeni`, level AS `Düzey`, "
          "e2e_latency_ms AS `Uçtan uca (ms)`, analysis_latency_ms AS `Analiz (ms)`, "
          "decision_latency_ms AS `Karar (ms)`, actuation_latency_ms AS `Uygulama (ms)` "
          f"FROM signal_events WHERE {RUN} ORDER BY applied_ts DESC",
          0, 37, 24, 8),
    panel("timeseries", "Uçtan uca gecikme (SUMO -> karar uygulandı)",
          f"SELECT applied_time AS time, e2e_latency_ms FROM signal_events WHERE {RUN} ORDER BY time",
          0, 45, 12, 8, unit="ms",
          extra={"fieldConfig": {"defaults": {"unit": "ms", "custom": {"drawStyle": "points", "pointSize": 6}},
                                 "overrides": []}}),
    panel("timeseries", "İşlenen kayıt / saniye (ClickHouse alımı)",
          "SELECT toStartOfInterval(ingest_time, INTERVAL 5 SECOND) AS time, count() / 5 AS kayit_sn "
          f"FROM raw WHERE {RUN} GROUP BY time ORDER BY time",
          12, 45, 12, 8, unit="reqps"),
]

# yoğunluk renklerini durum paneline uygula
for p in panels:
    if p["title"].startswith("Yoğunluk düzeyi") or p["title"] == "Kavşakların anlık durumu":
        p["fieldConfig"]["defaults"].update(LEVEL_COLORS)

dashboard = {
    "uid": "kavsak-nabzi",
    "title": "Kavşak Nabzı – Adaptif Sinyal Kontrolü",
    "tags": ["trafik", "sumo", "kafka", "spark"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "refresh": "5s",
    "time": {"from": "now-30m", "to": "now"},
    "templating": {"list": [{
        "name": "run_id", "label": "Koşu", "type": "query", "datasource": DS,
        "query": "SELECT DISTINCT run_id FROM metrics ORDER BY run_id DESC",
        "definition": "SELECT DISTINCT run_id FROM metrics ORDER BY run_id DESC",
        "refresh": 2, "sort": 0, "current": {}, "options": [], "includeAll": False, "multi": False,
    }]},
    "panels": panels,
}

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2), encoding="utf-8")
print(f"yazıldı: {OUT}")
