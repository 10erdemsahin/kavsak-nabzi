"""Ortak yardımcılar: yapılandırma okuma, yol çözümleme ve ağ sorguları.

Tüm yollar ortam değişkenlerinden gelir; böylece aynı kod hem Docker
konteynerinde hem de yerel makinede çalışır.
"""
from __future__ import annotations

import json
import os
import random
from pathlib import Path

import yaml


def env(name: str, default: str | None = None) -> str | None:
    """Boş string'i de 'tanımsız' kabul eden ortam değişkeni okuyucu."""
    value = os.environ.get(name)
    return default if value is None or value.strip() == "" else value.strip()


def config_dir() -> Path:
    return Path(env("CONFIG_DIR", "/app/config"))


def sumo_dir() -> Path:
    return Path(env("SUMO_DIR", "/sumo"))


def generated_dir() -> Path:
    return Path(env("GENERATED_DIR", str(sumo_dir() / "generated")))


def results_dir() -> Path:
    return Path(env("RESULTS_DIR", "/data/results"))


def load_yaml(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def load_network_config() -> dict:
    return load_yaml(config_dir() / "network.yaml")


def load_scenarios() -> dict:
    return load_yaml(config_dir() / "scenarios.yaml")


def net_file(cfg: dict) -> Path:
    return sumo_dir() / cfg["network"]["net_file"]


def osm_file(cfg: dict) -> Path:
    return sumo_dir() / cfg["network"]["osm_file"]


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)


# ------------------------------------------------------------------
# Ağ sorguları (sumolib)
# ------------------------------------------------------------------

def read_net(path: Path):
    import sumolib  # noqa: WPS433 – ağır import, sadece gerektiğinde

    return sumolib.net.readNet(str(path), withPrograms=True)


def monitored_tls(net, cfg: dict) -> list[str]:
    """Yapılandırmadaki kavşaklar; liste boşsa ağdaki tüm sinyalize kavşaklar."""
    configured = cfg["network"].get("tls_ids") or []
    available = [tls.getID() for tls in net.getTrafficLights()]
    if configured:
        missing = [t for t in configured if t not in available]
        if missing:
            raise ValueError(f"Ağda bulunmayan kavşak ID'leri: {missing}")
        return list(configured)
    return sorted(available)


def incoming_edges(net, tls_id: str) -> list:
    """Bir kavşağın sinyal kontrollü giriş kenarları (tekrarsız)."""
    tls = net.getTLS(tls_id)
    seen, edges = set(), []
    for in_lane, _out_lane, _idx in tls.getConnections():
        edge = in_lane.getEdge()
        if edge.getID() not in seen:
            seen.add(edge.getID())
            edges.append(edge)
    return edges


def resolve_tls(net, cfg: dict, spec: str | None) -> str:
    tls_ids = monitored_tls(net, cfg)
    if not spec or spec == "auto":
        return tls_ids[0]
    if spec not in tls_ids:
        raise ValueError(f"Senaryodaki kavşak izlenen listede yok: {spec}")
    return spec


def resolve_edge(net, cfg: dict, event: dict) -> str:
    """Senaryo olayındaki edge alanını gerçek SUMO kenar ID'sine çevirir."""
    spec = event.get("edge", "auto_main")
    if spec not in ("auto_main", "auto_side"):
        net.getEdge(spec)  # yoksa hata fırlatır
        return spec
    tls_id = resolve_tls(net, cfg, event.get("tls"))
    edges = sorted(incoming_edges(net, tls_id), key=lambda e: (e.getLaneNumber(), e.getLength(), e.getID()))
    if not edges:
        raise ValueError(f"{tls_id} kavşağının giriş kenarı yok")
    if spec == "auto_main":
        return edges[-1].getID()
    # auto_side: ana koldan farklı, en az şeritli kol
    main = edges[-1].getID()
    side = [e for e in edges if e.getID() != main]
    return (side[0] if side else edges[0]).getID()


def pick_destinations(net, origin_id: str, count: int, seed: int, min_distance: float) -> list[str]:
    """Başlangıç kenarından ulaşılabilen, ağ kenarındaki hedefleri tohumla seçer."""
    origin = net.getEdge(origin_id)
    fringe = [
        e for e in net.getEdges()
        if e.getID() != origin_id and not e.getOutgoing() and e.allows("passenger")
    ]
    if not fringe:  # kenar tanımı olmayan ağlarda tüm kenarları dene
        fringe = [e for e in net.getEdges() if e.getID() != origin_id and e.allows("passenger")]
    rng = random.Random(seed)
    rng.shuffle(fringe)
    chosen = []
    for dest in fringe:
        path, cost = net.getShortestPath(origin, dest)
        if path and cost >= min_distance:
            chosen.append(dest.getID())
        if len(chosen) >= count:
            break
    if not chosen:
        raise ValueError(f"{origin_id} kenarından ulaşılabilir hedef bulunamadı")
    return chosen
