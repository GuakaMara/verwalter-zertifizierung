#!/usr/bin/env python3
"""
Prüfungsgebühren aus dem Anmeldeportal der IHKs (Lux/ELVIS).

Viele Kammern wickeln die Anmeldung über dasselbe Portal ab. Dort ist die Gebühr
der Vollprüfung als Zahl hinterlegt, also genau der Betrag, den ein Prüfling bei
der Buchung sieht. Das ist verlässlicher als Beträge aus dem Fließtext der
Kammer-Webseiten zu lesen (dort stehen auch Rücktrittsgebühren, Lehrgangspreise
und gelegentlich veraltete Angaben).

Ergebnis: data/portal_fees.json. Eine Kammer wird nur überschrieben, wenn der
Abruf für sie geklappt hat; sonst bleibt der letzte bekannte Stand mit seinem
Datum stehen. Schlägt alles fehl, läuft der Scraper normal weiter.
"""

import json
import re
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

REGISTRY = ROOT / "data" / "ihk_registry_de.json"
OUT = ROOT / "data" / "portal_fees.json"
PORTAL = "https://eoa2.bildung1.gfi.ihk.de/kammer/{slug}/anmeldung/weg"

# Wiederholungs- und reine Mündlich-Varianten sind keine Vollprüfung
REPEAT = re.compile(r"wiederhol|wdh|(^|[_\s])m(\s|$)|m[üu]ndl", re.IGNORECASE)

_JS = """
async (slugs) => {
  // Jede Anfrage bricht nach 8 Sekunden ab, der ganze Abruf nach 2 Minuten: ein hängendes Portal darf den Lauf nicht aufhalten.
  const J = async (u) => { const c = new AbortController(); const t = setTimeout(() => c.abort(), 8000);
    try { const r = await fetch(u, {signal: c.signal}); if (!r.ok) return null; return await r.json(); } catch (e) { return null; } finally { clearTimeout(t); } };
  const out = {};
  const ende = Date.now() + 120000;
  for (const slug of slugs) {
    if (Date.now() > ende) { out[slug] = null; continue; }
    const base = `/fb/api/Elvis/${slug}`;
    const ps = await J(`${base}/Pruefungen`);
    if (!Array.isArray(ps)) { out[slug] = null; continue; }
    const hit = ps.filter(p => /(^|[^a-z])weg([^a-z]|$)/i.test((p.slug || '') + ' ' + (p.kuerzel || ''))
      || /zertifiziert\\w*\\s+(wohnungs|wohnimmobilien|weg-?)?verwalter|26\\s?a/i.test(p.name || ''));
    const vars = [];
    let ok = hit.length > 0;
    for (const p of hit) {
      const vs = await J(`${base}/Pruefung/${p.id}/Varianten`);
      if (!Array.isArray(vs)) { ok = false; continue; }
      for (const v of vs) vars.push({kuerzel: v.kuerzel || '', name: v.name || '', gebuehr: v.gebuehr, anzeigen: !!v.gebuehrAnzeigen});
    }
    out[slug] = ok ? vars : null;
  }
  return out;
}
"""


def portal_slug(entry):
    """Portal-Kennung einer Kammer aus der Registry, oder None."""
    if entry.get("portal_slug"):
        return entry["portal_slug"]
    if entry.get("lux_check"):
        return entry["lux_check"]
    m = re.search(r"/kammer/([^/]+)/", entry.get("lux_url") or "")
    return m.group(1) if m else None


def pick_full_exam(variants):
    """Wählt aus den Portal-Varianten die Vollprüfung (schriftlich + mündlich).

    Gibt {"fee", "shown", "variant", "kuerzel"} zurück oder None.
    "shown" sagt, ob das Portal den Betrag bei der Buchung anzeigt.
    """
    cands = []
    for v in variants or []:
        fee = v.get("gebuehr")
        if isinstance(fee, bool) or not isinstance(fee, (int, float)):
            continue
        if not 50 <= fee <= 1000:
            continue
        if REPEAT.search(f'{v.get("name", "")} {v.get("kuerzel", "")}'):
            continue
        cands.append(v)
    if not cands:
        return None
    vp = [v for v in cands if v.get("kuerzel", "").upper() == "WEG_VP"]
    best = vp[0] if vp else max(cands, key=lambda v: v["gebuehr"])
    fee = best["gebuehr"]
    if float(fee).is_integer():
        fee = int(fee)
    shown = any(v.get("anzeigen") and v["gebuehr"] == best["gebuehr"] for v in cands)
    return {"fee": fee, "shown": bool(shown), "variant": best.get("name", ""), "kuerzel": best.get("kuerzel", "")}


def merge(existing, fetched_by_id, today):
    """Legt frische Portal-Daten über den bisherigen Stand.

    fetched_by_id: {kammer_id: (slug, varianten oder None)}
    Kammern ohne verwertbares Ergebnis behalten ihren alten Eintrag.
    """
    chambers = dict((existing or {}).get("chambers") or {})
    updated, kept = [], []
    for cid, (slug, variants) in fetched_by_id.items():
        pick = pick_full_exam(variants) if variants else None
        if pick:
            chambers[cid] = {"slug": slug, **pick, "fetched": today}
            updated.append(cid)
        elif cid in chambers:
            kept.append(cid)
    return chambers, updated, kept


def main():
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    targets = [(r["id"], portal_slug(r)) for r in registry if portal_slug(r)]
    try:
        existing = json.loads(OUT.read_text(encoding="utf-8")) if OUT.exists() else {}
    except Exception:
        existing = {}

    fetched = {}
    if not targets:
        print("ℹ️  Keine Kammern mit Portal-Kennung")
    else:
        try:
            from playwright.sync_api import sync_playwright
            with sync_playwright() as p:
                browser = p.chromium.launch(headless=True)
                context = browser.new_context(locale="de-DE")
                page = context.new_page()
                page.set_default_timeout(30000)
                page.goto(PORTAL.format(slug=targets[0][1]), wait_until="domcontentloaded", timeout=30000)
                raw = page.evaluate(_JS, [slug for _, slug in targets]) or {}
                browser.close()
            fetched = {cid: (slug, raw.get(slug)) for cid, slug in targets}
        except Exception as e:
            print(f"⚠️  Portal-Gebühren konnten nicht abgerufen werden: {str(e)[:150]}")

    chambers, updated, kept = merge(existing, fetched, date.today().strftime("%d.%m.%Y"))
    for cid in updated:
        c = chambers[cid]
        print(f"   💶 {cid}: {c['fee']} € ({c['variant']}{'' if c['shown'] else ', im Portal nicht angezeigt'})")
    if kept:
        print(f"   ↩️  Letzter bekannter Stand behalten: {', '.join(sorted(kept))}")

    if updated or not OUT.exists():
        result = {"timestamp": datetime.now().isoformat(timespec="seconds"), "chambers": dict(sorted(chambers.items()))}
        OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"✅ {len(updated)} Kammer(n) aktualisiert, {len(chambers)} insgesamt")
    else:
        print("ℹ️  Nichts aktualisiert, Datei bleibt unverändert")
    sys.exit(0)


if __name__ == "__main__":
    main()
