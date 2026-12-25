"""Eşik tabanlı sinyal planı seçimi (makine öğrenmesi yok).

Kurallar:
  * Her gösterge için 'medium' ve 'high' eşikleri vardır. Göstergelerden
    herhangi biri eşiği aşarsa kavşak o düzeye girer (LOW < MEDIUM < HIGH).
  * Hysteresis: kavşak zaten bir düzeydeyse, o düzeyden çıkmak için tüm
    göstergelerin eşik * hysteresis_ratio altına düşmesi gerekir.
  * Plan değişikliği için aynı hedef planın `consecutive_windows` ardışık
    pencere boyunca önerilmesi gerekir.
  * HIGH düzeyinde kuyruk tek bir yeşil faz grubunda toplanmışsa o fazı
    uzatan yön öncelikli plan (favor_<grup>) seçilir.
  * İki plan değişikliği arasında en az `min_control_interval` simülasyon
    saniyesi bulunmalıdır.
"""
from __future__ import annotations

from dataclasses import dataclass, field

LEVELS = ("LOW", "MEDIUM", "HIGH")
INDICATORS = ("queue_avg", "waiting_avg", "occupancy_avg")


def classify(metrics: dict, thresholds: dict, prev_level: str | None) -> str:
    ratio = float(thresholds.get("hysteresis_ratio", 1.0))
    prev_rank = LEVELS.index(prev_level) if prev_level in LEVELS else 0

    def reaches(level: str) -> bool:
        key = level.lower()
        rank = LEVELS.index(level)
        for ind in INDICATORS:
            value = metrics.get(ind)
            if value is None or ind not in thresholds:
                continue
            limit = float(thresholds[ind][key])
            # zaten bu düzeyde ya da üstündeysek çıkış eşiği daha düşüktür
            if prev_rank >= rank:
                limit *= ratio
            if float(value) >= limit:
                return True
        return False

    if reaches("HIGH"):
        return "HIGH"
    if reaches("MEDIUM"):
        return "MEDIUM"
    return "LOW"


MAX_GROUPS = 4


def select_plan(level: str, metrics: dict, level_to_plan: dict, directional: dict | None,
                current_plan: str | None = None) -> str:
    """Düzeye göre plan; HIGH düzeyinde kuyruk tek faz grubunda toplanmışsa yön öncelikli plan.

    Yön hysteresis'i: aktif plan favor_j ise, j grubunun payı
    (dominance_ratio - switch_margin) üstünde kaldıkça ve başka bir grup
    (dominance_ratio + switch_margin) payına ulaşmadıkça plan korunur.
    Böylece yönler arası salınım engellenir.
    """
    plan = level_to_plan[level]
    if level != "HIGH" or not directional or not directional.get("enabled"):
        return plan
    groups = [float(metrics.get(f"queue_g{g}") or 0) for g in range(int(directional.get("max_groups", MAX_GROUPS)))]
    total = sum(groups)
    if total <= 0:
        return plan
    dominance = float(directional.get("dominance_ratio", 0.6))
    margin = float(directional.get("switch_margin", 0.0))
    best = max(range(len(groups)), key=lambda g: groups[g])

    if current_plan and current_plan.startswith("favor_"):
        cur = int(current_plan.split("_", 1)[1])
        if cur < len(groups) and groups[cur] / total >= dominance - margin:
            if best == cur or groups[best] / total < dominance + margin:
                return current_plan
    if groups[best] / total >= dominance:
        return f"favor_{best}"
    return plan


@dataclass
class Decision:
    level: str
    current_plan: str
    target_plan: str
    action: str          # "switch" | "hold"
    reason: str
    streak: int


@dataclass
class TlsController:
    thresholds: dict
    level_to_plan: dict
    current_plan: str
    level: str | None = None
    candidate: str | None = None
    streak: int = 0
    last_change_time: float = field(default=float("-inf"))
    directional: dict | None = None

    def update(self, metrics: dict, sim_time: float) -> Decision:
        level = classify(metrics, self.thresholds, self.level)
        self.level = level
        target = select_plan(level, metrics, self.level_to_plan, self.directional, self.current_plan)
        # ardışık pencere şartı hedef plan üzerinden sayılır (yön değişimleri de dahil)
        if target == self.candidate:
            self.streak += 1
        else:
            self.candidate, self.streak = target, 1
        need = int(self.thresholds.get("consecutive_windows", 1))
        min_gap = float(self.thresholds.get("min_control_interval", 0))

        if target == self.current_plan:
            return Decision(level, self.current_plan, target, "hold", "plan_zaten_uygun", self.streak)
        if self.streak < need:
            return Decision(level, self.current_plan, target, "hold",
                            f"ardisik_pencere_bekleniyor_{self.streak}/{need}", self.streak)
        if sim_time - self.last_change_time < min_gap:
            return Decision(level, self.current_plan, target, "hold", "minimum_kontrol_araligi", self.streak)

        previous = self.current_plan
        self.current_plan = target
        self.last_change_time = sim_time
        return Decision(level, previous, target, "switch", f"{level}_{self.streak}_pencere", self.streak)
