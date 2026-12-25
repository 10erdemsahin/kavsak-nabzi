"""Sinyal planlarının SUMO'ya yüklenmesi ve değiştirilmesi.

Her kavşağın orijinal (OSM'den gelen) sabit zamanlı programı baz alınır.
Planlar yalnızca yeşil faz sürelerini değiştirir; faz sırası ve durumları
aynı kalır. Bu sayede plan geçişinde mevcut faz indeksi korunabilir ve
sistem başka bir ağa değişiklik yapmadan taşınabilir.

Plan türleri:
  * düzey planları (low / normal / high): tüm yeşil fazlar aynı oranda ölçeklenir
  * yön öncelikli planlar (favor_0, favor_1, ...): j. yeşil faz uzatılır,
    diğer yeşil fazlar kısaltılır. Yüksek yoğunluk tek bir faz grubunda
    toplandığında karar servisi bu planlardan uygun olanı seçer.
"""
from __future__ import annotations

import traci


def is_green(state: str) -> bool:
    return ("G" in state or "g" in state) and "y" not in state.lower()


def green_phase_indices(logic) -> list[int]:
    return [i for i, ph in enumerate(logic.phases) if is_green(ph.state)]


def build_logic(base, name: str, scales: dict[int, float], default_scale: float, min_green: float):
    phases = []
    for idx, ph in enumerate(base.phases):
        dur = ph.duration
        if is_green(ph.state):
            dur = max(min_green, round(dur * scales.get(idx, default_scale)))
        phases.append(traci.trafficlight.Phase(dur, ph.state, dur, dur))
    return traci.trafficlight.Logic(name, 0, 0, phases)


def directional_plan_name(group: int) -> str:
    return f"favor_{group}"


def install_plans(tls_ids: list[str], plans_cfg: dict) -> tuple[dict[str, str], dict[str, dict[str, int]]]:
    """Tüm planları her kavşağa yükler ve varsayılan planı etkinleştirir.

    Dönüş: (aktif plan, şerit -> yeşil faz grubu eşlemesi)
    """
    default = plans_cfg["default"]
    min_green = float(plans_cfg.get("min_green", 5))
    directional = plans_cfg.get("directional") or {}
    active, lane_groups = {}, {}
    for tls in tls_ids:
        current = traci.trafficlight.getProgram(tls)
        logics = traci.trafficlight.getAllProgramLogics(tls)
        base = next((lg for lg in logics if lg.programID == current), logics[0])
        greens = green_phase_indices(base)

        for name, plan in plans_cfg["definitions"].items():
            scales = {int(k): float(v) for k, v in (plan.get("phase_scale") or {}).items()}
            logic = build_logic(base, name, scales, float(plan.get("green_scale", 1.0)), min_green)
            traci.trafficlight.setProgramLogic(tls, logic)

        if directional.get("enabled"):
            boost, reduce = float(directional["boost"]), float(directional["reduce"])
            for j, phase_idx in enumerate(greens[: int(directional.get("max_groups", 4))]):
                scales = {i: (boost if i == phase_idx else reduce) for i in greens}
                traci.trafficlight.setProgramLogic(
                    tls, build_logic(base, directional_plan_name(j), scales, 1.0, min_green))

        traci.trafficlight.setProgram(tls, default)
        traci.trafficlight.setPhase(tls, 0)
        active[tls] = default
        lane_groups[tls] = lane_phase_groups(tls, base, greens)
    return active, lane_groups


def lane_phase_groups(tls_id: str, base, greens: list[int]) -> dict[str, int]:
    """Her giriş şeridini, ona öncelikli yeşil veren ilk yeşil faza (grup) eşler."""
    links = traci.trafficlight.getControlledLinks(tls_id)
    groups: dict[str, int] = {}
    for priority in ("G", "g"):
        for j, phase_idx in enumerate(greens):
            state = base.phases[phase_idx].state
            for link_idx, link in enumerate(links):
                if not link or link_idx >= len(state) or state[link_idx] != priority:
                    continue
                lane = link[0][0]
                groups.setdefault(lane, j)
    return groups


def switch_plan(tls_id: str, plan: str) -> None:
    """Planı değiştirir; mevcut faz ve fazda geçen süre korunur.

    setProgram/setPhase fazın sayacını sıfırlar. Bunu önlemek için fazda
    geçen süre hesaplanır ve yeni plandaki aynı fazın kalan süresi
    (yeni süre - geçen süre) olarak ayarlanır. Geçen süre yeni süreyi
    aşmışsa faz hemen (1 sn içinde) biter.
    """
    now = traci.simulation.getTime()
    phase = traci.trafficlight.getPhase(tls_id)
    elapsed = traci.trafficlight.getPhaseDuration(tls_id) - (traci.trafficlight.getNextSwitch(tls_id) - now)
    traci.trafficlight.setProgram(tls_id, plan)
    traci.trafficlight.setPhase(tls_id, phase)
    new_total = traci.trafficlight.getPhaseDuration(tls_id)
    traci.trafficlight.setPhaseDuration(tls_id, max(1.0, new_total - max(0.0, elapsed)))
