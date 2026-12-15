#!/usr/bin/env python3
"""
Build Script — Scraper-Daten ins JS-Bundle schreiben
=====================================================

Liest data/ihk_exam_dates.json und aktualisiert das G1-Array
im JS-Bundle (assets/index-EXWOLlBA.js).

Das G1-Array enthält alle Prüfungstermine im Format:
  {schr:"DD.MM.YYYY",mdl:"DD.MM.YYYY"|null,frist:"DD.MM.YYYY"|null,
   ihk:"Name",city:"Stadt",state:"Bundesland",fee:250,lat:49.48,lon:8.46}

Zusätzlich werden refers_to-IHKs aufgelöst: wenn IHK Darmstadt auf
IHK Frankfurt verweist, bekommt Darmstadt die Frankfurt-Termine mit
eigenen Koordinaten. Verweisketten (A → B → C) werden bis zu der Kammer
verfolgt, die tatsächlich prüft.

Gebühren: Es wird nie ein Betrag geraten. Quelle ist das Anmeldeportal
(data/portal_fees.json) oder ein von Hand geprüfter Betrag in der Registry
("fee_verified"). Passt nichts davon, bleibt die Gebühr leer (fee:null).
Das Ergebnis steht zur Kontrolle in data/fee_status.json.
"""

import json
import re
import sys
from datetime import datetime, date
from pathlib import Path

ROOT = Path(__file__).parent.parent

# ─── Display-Name-Mapping ────────────────────────────────────────────
# m3 im Bundle nutzt Kurznamen. Diese Zuordnung muss 1:1 zu m3 passen.
# Registry-ID → Bundle-Anzeigename
DISPLAY_NAMES = {
    "ihk-rhein-neckar": "IHK Rhein-Neckar",
    "ihk-reutlingen": "IHK Reutlingen",
    "ihk-stuttgart": "IHK Region Stuttgart",
    "ihk-karlsruhe": "IHK Karlsruhe",
    "ihk-konstanz": "IHK Hochrhein-Bodensee",
    "ihk-heilbronn": "IHK Heilbronn-Franken",
    "ihk-freiburg": "IHK Südlicher Oberrhein",
    "ihk-pforzheim": "IHK Nordschwarzwald",
    "ihk-vs": "IHK Schwarzwald-Baar-Heuberg",
    "ihk-bodensee": "IHK Bodensee-Oberschwaben",
    "ihk-ulm": "IHK Ulm",
    "ihk-ostwuerttemberg": "IHK Ostwürttemberg",
    "ihk-muenchen": "IHK München",
    "ihk-nuernberg": "IHK Nürnberg",
    "ihk-augsburg": "IHK Augsburg",
    "ihk-bayreuth": "IHK Oberfranken",
    "ihk-regensburg": "IHK Regensburg",
    "ihk-passau": "IHK Niederbayern",
    "ihk-coburg": "IHK Coburg",
    "ihk-wuerzburg": "IHK Würzburg-Schweinfurt",
    "ihk-aschaffenburg": "IHK Aschaffenburg",
    "ihk-berlin": "IHK Berlin",
    "ihk-potsdam": "IHK Potsdam",
    "ihk-cottbus": "IHK Cottbus",
    "ihk-frankfurt-oder": "IHK Ostbrandenburg",
    "ihk-bremen": "HK Bremen",
    "ihk-hamburg": "HK Hamburg",
    "ihk-frankfurt": "IHK Frankfurt",
    "ihk-darmstadt": "IHK Darmstadt",
    "ihk-kassel": "IHK Kassel-Marburg",
    "ihk-giessen": "IHK Gießen-Friedberg",
    "ihk-wiesbaden": "IHK Wiesbaden",
    "ihk-hanau": "IHK Hanau-Gelnhausen",
    "ihk-fulda": "IHK Fulda",
    "ihk-offenbach": "IHK Offenbach",
    "ihk-dillenburg": "IHK Lahn-Dill",
    "ihk-limburg": "IHK Limburg",
    "ihk-rostock": "IHK Rostock",
    "ihk-schwerin": "IHK Schwerin",
    "ihk-neubrandenburg": "IHK Neubrandenburg",
    "ihk-hannover": "IHK Hannover",
    "ihk-braunschweig": "IHK Braunschweig",
    "ihk-oldenburg": "IHK Oldenburg",
    "ihk-osnabrueck": "IHK Osnabrück",
    "ihk-lueneburg": "IHK Lüneburg-Wolfsburg",
    "ihk-stade": "IHK Stade",
    "ihk-emden": "IHK Emden",
    "ihk-koeln": "IHK Köln",
    "ihk-duesseldorf": "IHK Düsseldorf",
    "ihk-dortmund": "IHK Dortmund",
    "ihk-essen": "IHK Essen",
    "ihk-muenster": "IHK Nord Westfalen",
    "ihk-bielefeld": "IHK Bielefeld",
    "ihk-aachen": "IHK Aachen",
    "ihk-bonn": "IHK Bonn/Rhein-Sieg",
    "ihk-wuppertal": "IHK Wuppertal",
    "ihk-duisburg": "IHK Duisburg",
    "ihk-krefeld": "IHK Mittlerer Niederrhein",
    "ihk-hagen": "SIHK zu Hagen",
    "ihk-bochum": "IHK Bochum",
    "ihk-arnsberg": "IHK Arnsberg",
    "ihk-siegen": "IHK Siegen",
    "ihk-detmold": "IHK Detmold",
    "ihk-koblenz": "IHK Koblenz",
    "ihk-mainz": "IHK Rheinhessen",
    "ihk-ludwigshafen": "IHK Pfalz",
    "ihk-trier": "IHK Trier",
    "ihk-saarbruecken": "IHK Saarland",
    "ihk-dresden": "IHK Dresden",
    "ihk-leipzig": "IHK Leipzig",
    "ihk-chemnitz": "IHK Chemnitz",
    "ihk-magdeburg": "IHK Magdeburg",
    "ihk-halle": "IHK Halle-Dessau",
    "ihk-kiel": "IHK Kiel",
    "ihk-luebeck": "IHK Lübeck",
    "ihk-flensburg": "IHK Flensburg",
    "ihk-erfurt": "IHK Erfurt",
    "ihk-gera": "IHK Gera",
    "ihk-suhl": "IHK Südthüringen",
}


def parse_amount(text):
    """Liest einen Euro-Betrag aus einem Scraper-String ("285,00 €", "332.00 €", "1.850 €")."""
    t = re.sub(r"[^0-9.,]", "", str(text or ""))
    if not t or not t[0].isdigit():
        return None
    if re.fullmatch(r"\d{1,3}(\.\d{3})+(,\d{1,2})?", t):      # 1.850 oder 1.850,00
        t = t.replace(".", "").replace(",", ".")
    elif "," in t and "." in t:                                # 1.234,5 → Punkt = Tausender
        t = t.replace(".", "").replace(",", ".")
    elif "," in t:                                             # 285,00
        t = t.replace(",", ".")
    # sonst: 332.00 oder 224 (Punkt = Dezimaltrenner)
    try:
        return float(t)
    except ValueError:
        return None


def fee_candidates(fees_list):
    """Alle Beträge, die der Scraper auf der Kammerseite gefunden hat."""
    out = set()
    for f in fees_list or []:
        v = parse_amount(f)
        if v is not None:
            out.add(round(v, 2))
    return out


def tidy_amount(v):
    """293.0 → 293, 369.5 bleibt 369.5."""
    return int(v) if float(v).is_integer() else round(float(v), 2)


def resolve_fee(reg_entry, scraped_fees, portal):
    """Gebühr der Gesamtprüfung für eine prüfende Kammer.

    Reihenfolge:
      1. Betrag, den das Anmeldeportal dem Prüfling bei der Buchung anzeigt.
      2. Von Hand geprüfter Betrag aus der Registry. Zeigt die Kammerseite inzwischen
         Beträge, unter denen unserer nicht mehr vorkommt, gilt er als überholt.
      3. Im Portal hinterlegter, aber dort nicht angezeigter Betrag, sofern ihm
         nichts auf der Kammerseite widerspricht.
    Gibt (betrag oder None, quelle, hinweis) zurück.
    """
    cands = fee_candidates(scraped_fees)
    p = portal or {}
    p_fee = p.get("fee") if isinstance(p.get("fee"), (int, float)) and 50 <= p.get("fee") <= 1000 else None

    if p_fee is not None and p.get("shown"):
        return tidy_amount(p_fee), "portal", f"Anmeldeportal, abgerufen {p.get('fetched', '?')}"

    ver = reg_entry.get("fee_verified") or {}
    v_fee = ver.get("amount") if isinstance(ver.get("amount"), (int, float)) else None
    note = ""
    if v_fee is not None:
        if cands and round(float(v_fee), 2) not in cands:
            note = f"geprüfter Betrag {v_fee} € steht nicht mehr auf der Kammerseite ({sorted(cands)})"
        else:
            return tidy_amount(v_fee), "geprueft", f"{ver.get('source', '')} (geprüft {ver.get('checked', '?')})"

    if p_fee is not None and (not cands or round(float(p_fee), 2) in cands):
        return tidy_amount(p_fee), "portal_verborgen", f"Anmeldeportal (dort nicht angezeigt), abgerufen {p.get('fetched', '?')}"

    return None, "unbekannt", note or "keine verlässliche Quelle"


def resolve_referral(ihk_id, reg_by_id, has_dates, max_depth=5):
    """Folgt refers_to bis zu der Kammer, die tatsächlich Termine hat. None, wenn die Kette ins Leere läuft."""
    seen = {ihk_id}
    cur = reg_by_id.get(ihk_id, {})
    for _ in range(max_depth):
        if cur.get("availability") != "refers_to":
            return None
        nxt = cur.get("refers_to")
        if not nxt or nxt in seen or nxt not in reg_by_id:
            return None
        if nxt in has_dates:
            return nxt
        seen.add(nxt)
        cur = reg_by_id[nxt]
    return None


def load_portal_fees():
    f = ROOT / "data" / "portal_fees.json"
    try:
        return (json.loads(f.read_text(encoding="utf-8")).get("chambers") or {}) if f.exists() else {}
    except Exception:
        return {}


def is_future(date_str):
    """Check if DD.MM.YYYY is today or in the future."""
    try:
        d = datetime.strptime(date_str, "%d.%m.%Y").date()
        return d >= date.today()
    except (ValueError, TypeError):
        return False


def build_entries(exam_data, registry, portal_fees=None, fee_log=None):
    """Build G1-compatible entries from scraper data.

    portal_fees: Inhalt von data/portal_fees.json ("chambers"); None = Datei laden.
    fee_log:     optionales dict, das je Kammer Betrag, Quelle und Hinweis aufnimmt.
    """
    if portal_fees is None:
        portal_fees = load_portal_fees()
    # Index registry by ID
    reg_by_id = {r["id"]: r for r in registry}

    # Index exam data by ID
    data_by_id = {}
    for d in exam_data:
        ihk_id = d.get("id") or d.get("ihk_id")
        if ihk_id:
            data_by_id[ihk_id] = d

    entries = []

    # Step 1: Build entries for IHKs with actual data
    for d in exam_data:
        ihk_id = d.get("id") or d.get("ihk_id")
        if not ihk_id:
            continue

        events = d.get("exam_events", [])
        if not events:
            continue

        reg_entry = reg_by_id.get(ihk_id, {})
        display_name = DISPLAY_NAMES.get(ihk_id, d.get("name", ihk_id))
        state = reg_entry.get("state", "")
        city = d.get("city") or reg_entry.get("city", "")
        lat = d.get("lat") or reg_entry.get("lat", 0)
        lon = d.get("lon") or reg_entry.get("lon", 0)

        # Gebühr: Portal oder geprüfter Registry-Wert, nie ein geratener Betrag
        fee, fee_src, fee_note = resolve_fee(reg_entry, d.get("fees"), portal_fees.get(ihk_id))
        if fee_log is not None:
            fee_log[ihk_id] = {"fee": fee, "source": fee_src, "note": fee_note}

        for event in events:
            schr = event.get("schriftlich")
            mdl = event.get("muendlich")
            frist = event.get("anmeldeschluss")

            # Nur mündlicher Termin bekannt (z.B. Wiederholer): keine Vollprüfung
            if not schr and mdl:
                continue

            # Fallback: wenn schriftlich fehlt, erstes Datum nehmen
            if not schr and event.get("dates"):
                schr = event["dates"][0]
                # Zweites Datum als mündlich wenn vorhanden
                if not mdl and len(event["dates"]) > 1:
                    mdl = event["dates"][1]

            # Skip if still no date
            if not schr:
                continue

            # Skip past events
            check_date = schr or mdl
            if check_date and not is_future(check_date):
                continue

            # Skip ausgebucht
            if event.get("status") == "ausgebucht":
                continue

            entries.append({
                "schr": schr,
                "mdl": mdl,
                "frist": frist,
                "ihk": display_name,
                "city": city,
                "state": state,
                "fee": fee,
                "lat": round(lat, 4),
                "lon": round(lon, 4),
                "_ihk_id": ihk_id,  # internal, not in output
            })

    # Step 2: Duplicate entries for refers_to IHKs.
    # Verweisketten werden bis zur tatsächlich prüfenden Kammer verfolgt, unabhängig
    # von der Reihenfolge in der Registry.
    own_entries = list(entries)
    has_dates = {e["_ihk_id"] for e in own_entries}
    for reg_entry in registry:
        if reg_entry.get("availability") != "refers_to":
            continue

        refers_to = resolve_referral(reg_entry["id"], reg_by_id, has_dates)
        if not refers_to:
            continue

        # Find source IHK's entries
        source_entries = [e for e in own_entries if e["_ihk_id"] == refers_to]
        if not source_entries:
            continue

        ref_id = reg_entry["id"]
        ref_name = DISPLAY_NAMES.get(ref_id, reg_entry.get("name", ref_id))
        ref_city = reg_entry.get("city", "")
        ref_state = reg_entry.get("state", "")
        ref_lat = reg_entry.get("lat", 0)
        ref_lon = reg_entry.get("lon", 0)

        for src in source_entries:
            entries.append({
                "schr": src["schr"],
                "mdl": src["mdl"],
                "frist": src["frist"],
                "ihk": ref_name,
                "city": ref_city,
                "state": ref_state,
                "fee": src["fee"],
                "lat": round(ref_lat, 4),
                "lon": round(ref_lon, 4),
                "via": src["ihk"],  # Prüfung findet bei dieser Kammer statt
                "_ihk_id": ref_id,
            })

    # Deduplicate: same (schr, ihk) = same entry
    seen = set()
    unique = []
    for e in entries:
        key = (e["schr"], e["ihk"])
        if key not in seen:
            seen.add(key)
            unique.append(e)
    
    if len(entries) != len(unique):
        print(f"   🧹 {len(entries) - len(unique)} Duplikate entfernt")
    entries = unique

    # Sort by date
    def sort_key(e):
        try:
            return datetime.strptime(e["schr"] or "31.12.2099", "%d.%m.%Y")
        except ValueError:
            return datetime(2099, 12, 31)

    entries.sort(key=sort_key)
    return entries


def entry_to_js(e):
    """Convert entry dict to JS object literal string."""
    def val(v):
        if v is None:
            return "null"
        if isinstance(v, str):
            return f'"{v}"'
        if isinstance(v, float):
            # Remove trailing zeros
            s = f"{v:.4f}".rstrip("0").rstrip(".")
            return s
        return str(v)

    return (
        f'{{schr:{val(e["schr"])},'
        f'mdl:{val(e["mdl"])},'
        f'frist:{val(e["frist"])},'
        f'ihk:{val(e["ihk"])},'
        f'city:{val(e["city"])},'
        f'state:{val(e["state"])},'
        f'fee:{val(e["fee"])},'
        f'lat:{val(e["lat"])},'
        f'lon:{val(e["lon"])}'
        + (f',via:{val(e["via"])}' if e.get("via") else "")
        + (f',id:{val(e["_ihk_id"])}' if e.get("_ihk_id") else "")   # für den Link zur Kammerseite
        + "}"
    )


def update_m3(js, registry):
    """Update m3 object to include all IHKs with display names."""
    # Find existing m3
    m3_start = js.index("m3={")
    depth = 0
    for i in range(m3_start + 3, len(js)):
        if js[i] == "{":
            depth += 1
        elif js[i] == "}":
            depth -= 1
            if depth == 0:
                m3_end = i + 1
                break

    old_m3 = js[m3_start:m3_end]

    # Parse existing m3 entries to keep URLs
    existing = {}
    for match in re.finditer(r'"([^"]+)":\{url:"([^"]+)"\}', old_m3):
        existing[match.group(1)] = match.group(2)

    # Add any new IHKs from registry
    for r in registry:
        display_name = DISPLAY_NAMES.get(r["id"])
        if display_name and display_name not in existing:
            # Try to derive homepage URL from exam URL
            url = r.get("url", "")
            if url:
                # Extract base domain
                match = re.match(r'(https?://[^/]+)', url)
                if match:
                    existing[display_name] = match.group(1)

    # Rebuild m3
    parts = []
    for name in sorted(existing.keys()):
        parts.append(f'"{name}":{{url:"{existing[name]}"}}')
    new_m3 = "m3={" + ",".join(parts) + "}"

    return js[:m3_start] + new_m3 + js[m3_end:]


def main():
    print("🔨 Build: Scraper-Daten → JS-Bundle")
    print("=" * 50)

    # Load data
    exam_file = ROOT / "data" / "ihk_exam_dates.json"
    registry_file = ROOT / "data" / "ihk_registry_de.json"
    bundle_file = ROOT / "assets" / "index-EXWOLlBA.js"

    if not exam_file.exists():
        print("❌ data/ihk_exam_dates.json nicht gefunden")
        sys.exit(1)

    if not bundle_file.exists():
        print("❌ assets/index-EXWOLlBA.js nicht gefunden")
        sys.exit(1)

    exam_data = json.loads(exam_file.read_text(encoding="utf-8"))
    registry = json.loads(registry_file.read_text(encoding="utf-8")) if registry_file.exists() else []

    print(f"   📄 {len(exam_data)} IHKs in Scraper-Daten")
    print(f"   📄 {len(registry)} IHKs in Registry")

    # Build entries
    fee_log = {}
    entries = build_entries(exam_data, registry, fee_log=fee_log)

    # Kontrolle der Gebühren: je prüfender Kammer Betrag, Quelle und Hinweis
    with_dates = {e["_ihk_id"] for e in entries if not e.get("via")}
    status = {k: v for k, v in sorted(fee_log.items()) if k in with_dates}
    missing = [k for k, v in status.items() if v["fee"] is None]
    (ROOT / "data" / "fee_status.json").write_text(
        json.dumps({"ohne_gebuehr": missing, "kammern": status}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8")
    print(f"   💶 Gebühren: {len(status) - len(missing)} von {len(status)} Kammern mit Betrag")
    for k in missing:
        print(f"   ⚠️  {k}: Gebühr wird nicht angezeigt ({status[k]['note']})")

    # Stats
    ihk_names = set(e["ihk"] for e in entries)
    print(f"   📊 {len(entries)} Termine von {len(ihk_names)} IHKs")

    # Convert to JS
    js_entries = ",".join(entry_to_js(e) for e in entries)
    new_g1 = f"G1=[{js_entries}]"

    # Read bundle
    js = bundle_file.read_text(encoding="utf-8")

    # Find and replace G1 array
    g1_start = js.index("G1=[")
    depth = 0
    for i in range(g1_start + 3, len(js)):
        if js[i] == "[":
            depth += 1
        elif js[i] == "]":
            depth -= 1
            if depth == 0:
                g1_end = i + 1
                break

    old_count = len(re.findall(r'\{schr:', js[g1_start:g1_end]))
    print(f"   🔄 Ersetze G1: {old_count} → {len(entries)} Einträge")

    js = js[:g1_start] + new_g1 + js[g1_end:]

    # Update m3 (add new IHKs if needed)
    js = update_m3(js, registry)

    # Write bundle
    bundle_file.write_text(js, encoding="utf-8")

    print(f"   ✅ Bundle aktualisiert: {bundle_file}")
    print(f"   📊 Website zeigt jetzt: \"Alle {len(entries)} Prüfungstermine von {len(ihk_names)} IHKs\"")


if __name__ == "__main__":
    main()
