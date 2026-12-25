"""Eşik kurallarının birim testleri.  Çalıştırma:  python -m pytest decision/  (veya python decision/test_rules.py)"""
from rules import TlsController, classify, select_plan

TH = {
    "queue_avg": {"medium": 4, "high": 10},
    "waiting_avg": {"medium": 15, "high": 40},
    "occupancy_avg": {"medium": 10, "high": 25},
    "hysteresis_ratio": 0.8,
    "consecutive_windows": 3,
    "min_control_interval": 90,
}
PLANS = {"LOW": "low", "MEDIUM": "normal", "HIGH": "high"}


def m(q, w=0, o=0):
    return {"queue_avg": q, "waiting_avg": w, "occupancy_avg": o}


def test_classify_levels():
    assert classify(m(1), TH, None) == "LOW"
    assert classify(m(5), TH, None) == "MEDIUM"
    assert classify(m(1, w=50), TH, None) == "HIGH"  # tek gösterge yeterli


def test_hysteresis_keeps_high():
    # 9 < 10 ama 9 >= 10*0.8 -> HIGH'da kalır
    assert classify(m(9), TH, "HIGH") == "HIGH"
    assert classify(m(9), TH, "MEDIUM") == "MEDIUM"
    assert classify(m(7), TH, "HIGH") == "MEDIUM"


def test_consecutive_windows_and_min_interval():
    c = TlsController(TH, PLANS, current_plan="normal")
    assert c.update(m(12), 15).action == "hold"
    assert c.update(m(12), 30).action == "hold"
    d = c.update(m(12), 45)
    assert d.action == "switch" and d.target_plan == "high"
    # hemen geri düşüş: ardışık pencere + minimum aralık engeller
    for t in (60, 75, 90):
        assert c.update(m(1), t).action == "hold"
    assert c.update(m(1), 150).action == "switch"


def test_directional_plan_selection():
    dirc = {"enabled": True, "dominance_ratio": 0.6, "max_groups": 4}
    hi = {"queue_avg": 12, "queue_g0": 10, "queue_g1": 2}
    assert select_plan("HIGH", hi, PLANS, dirc) == "favor_0"
    balanced = {"queue_avg": 12, "queue_g0": 6, "queue_g1": 6}
    assert select_plan("HIGH", balanced, PLANS, dirc) == "high"
    assert select_plan("MEDIUM", hi, PLANS, dirc) == "normal"
    assert select_plan("HIGH", hi, PLANS, None) == "high"
    # yön hysteresis'i: favor_0 aktifken grup 1 hafif baskın -> plan korunur
    sticky = {"enabled": True, "dominance_ratio": 0.6, "switch_margin": 0.15, "max_groups": 4}
    shift = {"queue_avg": 12, "queue_g0": 5.5, "queue_g1": 6.5}  # pay: 0.46 / 0.54
    assert select_plan("HIGH", shift, PLANS, sticky, "favor_0") == "favor_0"
    strong = {"queue_avg": 12, "queue_g0": 2, "queue_g1": 10}
    assert select_plan("HIGH", strong, PLANS, sticky, "favor_0") == "favor_1"


if __name__ == "__main__":
    test_classify_levels()
    test_hysteresis_keeps_high()
    test_consecutive_windows_and_min_interval()
    test_directional_plan_selection()
    print("tüm testler geçti")
