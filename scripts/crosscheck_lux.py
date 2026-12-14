#!/usr/bin/env python3
"""
Gegenprobe über das Lux-Portal (zweite, unabhängige Quelle).

Viele Kammern veröffentlichen ihre Termine auf der eigenen Webseite UND bieten
die Anmeldung im Lux-Portal an. Für diese Kammern (Registry-Feld "lux_check")
holt dieses Script die Portal-Termine und legt sie in data/lux_crosscheck.json ab.
Der Wächter vergleicht sie danach mit den gescrapten Webseiten-Terminen.

Schlägt hier etwas fehl, läuft der Scraper normal weiter: die Gegenprobe ist
eine Zusatzsicherung und darf nichts blockieren.
"""
import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scraper import parser_c  # noqa: E402

REGISTRY = ROOT / "data" / "ihk_registry_de.json"
OUT = ROOT / "data" / "lux_crosscheck.json"
LUX = "https://eoa2.bildung1.gfi.ihk.de/kammer/{slug}/anmeldung/weg"


def main():
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    targets = [(r["id"], r["lux_check"]) for r in registry if r.get("lux_check")]
    result = {"timestamp": datetime.now().isoformat(), "ok": False, "chambers": {}}

    if not targets:
        print("ℹ️  Keine Kammern mit lux_check")
    elif not parser_c.is_available():
        print("⚠️  Playwright nicht verfügbar, Gegenprobe übersprungen")
    else:
        try:
            from playwright.sync_api import sync_playwright
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                context = browser.new_context(locale="de-DE")
                for cid, slug in targets:
                    try:
                        payloads = parser_c._fetch_lux_api(context, LUX.format(slug=slug), verbose=False)
                        events = parser_c._events_from_lux_api(payloads, verbose=False)
                        result["chambers"][cid] = [
                            {"schriftlich": e.schriftlich, "muendlich": e.muendlich,
                             "anmeldeschluss": e.anmeldeschluss, "status": e.status,
                             "evidence": e.evidence}
                            for e in events
                        ]
                        print(f"   🔌 {cid}: {len(events)} Portal-Termin(e)")
                    except Exception as e:
                        print(f"   ⚠️  {cid}: {str(e)[:100]}")
                browser.close()
            result["ok"] = True
        except Exception as e:
            print(f"⚠️  Gegenprobe fehlgeschlagen: {str(e)[:150]}")

    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    sys.exit(0)


if __name__ == "__main__":
    main()
