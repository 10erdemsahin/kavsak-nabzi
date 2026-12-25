"""OpenStreetMap'ten SUMO ağı üretir.

Kullanım:
    python build_network.py            # OSM indir (yoksa) + netconvert + kavşak listesi
    python build_network.py --force    # OSM'i yeniden indir
    python build_network.py --list     # sadece mevcut ağdaki kavşakları listele
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import urllib.error
import urllib.request

import sumolib

from common import incoming_edges, load_network_config, net_file, osm_file, read_net


def download_osm(cfg: dict, force: bool) -> None:
    target = osm_file(cfg)
    if target.exists() and not force:
        print(f"[osm] mevcut dosya kullanılıyor: {target}")
        return
    south, west, north, east = cfg["network"]["osm"]["bbox"]
    bbox = f"{west},{south},{east},{north}"
    target.parent.mkdir(parents=True, exist_ok=True)
    for template in cfg["network"]["osm"]["download_urls"]:
        url = template.format(bbox=bbox)
        print(f"[osm] indiriliyor: {url}")
        req = urllib.request.Request(url, headers={"User-Agent": "kavsak-nabzi-network-builder"})
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                data = resp.read()
        except (urllib.error.URLError, TimeoutError) as exc:
            print(f"[osm] başarısız: {exc}")
            continue
        if b"<osm" not in data[:1000]:  # sunucu hata sayfası döndürdüyse
            print("[osm] geçersiz yanıt, sonraki kaynak deneniyor")
            continue
        target.write_bytes(data)
        print(f"[osm] kaydedildi ({len(data) // 1024} KB)")
        return
    raise SystemExit("[osm] hiçbir kaynaktan indirilemedi")


def run_netconvert(cfg: dict) -> None:
    cmd = [
        sumolib.checkBinary("netconvert"),
        # göreli adlar: ağ dosyasının başlığına yerel klasör yolu yazılmasın
        "--osm-files", osm_file(cfg).name,
        "--output-file", net_file(cfg).name,
        "--keep-edges.by-vclass", "passenger",
        "--remove-edges.isolated",
        "--geometry.remove",
        "--ramps.guess",
        "--roundabouts.guess",
        "--junctions.join",
        "--tls.guess-signals",
        "--tls.discard-simple",
        "--tls.join",
        "--tls.default-type", "static",
        "--output.street-names",
        "--no-turnarounds.except-deadend",
        "--osm.lane-access", "false",
        "--no-warnings",
    ]
    print("[netconvert]", " ".join(cmd[1:]))
    subprocess.run(cmd, check=True, cwd=net_file(cfg).parent)


def list_tls(cfg: dict) -> int:
    net = read_net(net_file(cfg))
    tls_list = net.getTrafficLights()
    print(f"\nAğdaki sinyalize kavşak sayısı: {len(tls_list)}")
    for tls in tls_list:
        edges = incoming_edges(net, tls.getID())
        names = {e.getName() for e in edges if e.getName()}
        lanes = sum(e.getLaneNumber() for e in edges)
        print(f"  - {tls.getID():<40} giriş kolu={len(edges)} şerit={lanes} {sorted(names)}")
    need = cfg["network"].get("min_tls", 3)
    if len(tls_list) < need:
        print(f"\nUYARI: en az {need} sinyalize kavşak gerekli. bbox'ı genişletin.")
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--force", action="store_true", help="OSM verisini yeniden indir")
    parser.add_argument("--list", action="store_true", help="sadece kavşakları listele")
    args = parser.parse_args()
    cfg = load_network_config()
    if not args.list:
        download_osm(cfg, args.force)
        run_netconvert(cfg)
    return list_tls(cfg)


if __name__ == "__main__":
    sys.exit(main())
