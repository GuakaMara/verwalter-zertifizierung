#!/usr/bin/env python3
"""Lädt die Stadtfotos für die Terminkacheln von Wikimedia Commons.

Liest data/stadtbilder.json (Stadt, Dateiname auf Commons, Bildausschnitt),
holt je Bild eine verkleinerte Fassung, schneidet sie auf das Hochformat der
Kachel zu, zeichnet sie leicht weich und speichert sie als WebP unter
assets/staedte/. Urheber und Lizenz landen in data/bildnachweise.json;
daraus erzeugt build_static.py die Seite bildnachweise.html.

Läuft nur von Hand (Workflow "Stadtbilder"), nicht bei jedem Scraper-Lauf.
"""
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from html import unescape
from pathlib import Path

from PIL import Image, ImageEnhance, ImageFilter

ROOT = Path(__file__).resolve().parent.parent
LISTE = ROOT / "data" / "stadtbilder.json"
NACHWEISE = ROOT / "data" / "bildnachweise.json"
ZIEL = ROOT / "assets" / "staedte"
API = "https://commons.wikimedia.org/w/api.php"
UA = "verwalter-zertifizierung.de Stadtbilder/1.0 (https://verwalter-zertifizierung.de; wegtrainer.app@gmail.com)"
BREITE, HOEHE = 216, 400          # dreifache Kachelbreite, hoch genug für aufgeklappte Karten
FREIE_LIZENZ = re.compile(r"^(CC0|CC BY|Public domain|FAL|Attribution|PD)", re.I)


def hole(url, versuche=4):
    for n in range(versuche):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            if n == versuche - 1:
                raise
            time.sleep(3 * (n + 1))
            print(f"   neuer Versuch ({e})")


def text(html):
    t = re.sub(r"<[^>]+>", " ", html or "")
    t = unescape(t)
    t = re.sub(r"\s+", " ", t).strip()
    m = re.search(r"No machine-readable author provided\.\s*(.+?)\s+assumed", t)
    if m:
        t = m.group(1)
    t = re.sub(r"~commonswiki$", "", t)
    return t[:90]


def info(datei):
    q = urllib.parse.urlencode({
        "action": "query", "format": "json", "titles": "File:" + datei,
        "prop": "imageinfo", "iiprop": "url|size|extmetadata", "iiurlheight": 900,
        "iiextmetadatafilter": "Artist|LicenseShortName|LicenseUrl|Credit",
    })
    j = json.loads(hole(f"{API}?{q}"))
    seite = next(iter(j["query"]["pages"].values()))
    if "imageinfo" not in seite:
        raise RuntimeError("Datei nicht gefunden")
    return seite["imageinfo"][0]


def zuschnitt(bild, fx, fy):
    w, h = bild.size
    ziel = BREITE / HOEHE
    if w / h > ziel:                      # zu breit: senkrechten Streifen um fx ausschneiden
        nw = round(h * ziel)
        x0 = min(max(round(w * fx - nw / 2), 0), w - nw)
        box = (x0, 0, x0 + nw, h)
    else:                                 # zu hoch: Ausschnitt um fy
        nh = round(w / ziel)
        y0 = min(max(round(h * fy - nh / 2), 0), h - nh)
        box = (0, y0, w, y0 + nh)
    bild = bild.crop(box).resize((BREITE, HOEHE), Image.LANCZOS)
    bild = bild.filter(ImageFilter.GaussianBlur(2.2))
    return ImageEnhance.Color(bild).enhance(0.9)


def main():
    liste = json.loads(LISTE.read_text(encoding="utf-8"))
    ZIEL.mkdir(parents=True, exist_ok=True)
    alt = {}
    if NACHWEISE.exists():
        alt = {n["slug"]: n for n in json.loads(NACHWEISE.read_text(encoding="utf-8"))}
    nachweise, fehler = [], []
    for e in liste:
        slug, datei = e["slug"], e["datei"]
        ziel = ZIEL / f"{slug}.webp"
        vorher = alt.get(slug)
        if vorher and vorher.get("datei") == datei and vorher.get("fx") == e["fx"] and vorher.get("fy") == e["fy"] and ziel.exists():
            nachweise.append(vorher)
            continue
        try:
            i = info(datei)
            meta = i.get("extmetadata", {})
            lizenz = text(meta.get("LicenseShortName", {}).get("value", ""))
            if not FREIE_LIZENZ.match(lizenz):
                raise RuntimeError(f"Lizenz nicht frei verwendbar: {lizenz!r}")
            bild = Image.open(io.BytesIO(hole(i.get("thumburl") or i["url"]))).convert("RGB")
            zuschnitt(bild, e["fx"], e["fy"]).save(ziel, "WEBP", quality=64, method=6)
            nachweise.append({
                "city": e["city"], "slug": slug, "motiv": e["motiv"], "datei": datei,
                "fx": e["fx"], "fy": e["fy"],
                "urheber": e.get("urheber") or text(meta.get("Artist", {}).get("value", "")) or "unbekannt",
                "lizenz": lizenz, "lizenz_url": meta.get("LicenseUrl", {}).get("value", ""),
                "quelle": i.get("descriptionurl", ""),
            })
            print(f"ok   {e['city']}: {ziel.stat().st_size} Bytes, {lizenz}")
            time.sleep(1.0)
        except Exception as ex:  # noqa: BLE001
            fehler.append(f"{e['city']}: {ex}")
            print(f"FEHLER {e['city']}: {ex}")
            if vorher and ziel.exists():
                nachweise.append(vorher)
    nachweise.sort(key=lambda n: n["city"])
    NACHWEISE.write_text(json.dumps(nachweise, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{len(nachweise)} von {len(liste)} Bildern vorhanden, {len(fehler)} Fehler")
    for f in fehler:
        print("  ", f)
    return 0


if __name__ == "__main__":
    sys.exit(main())
