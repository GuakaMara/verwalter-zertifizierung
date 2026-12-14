#!/usr/bin/env python3
"""
Wächter (Plausibilitätsprüfung) für die Scraper-Daten.

Läuft NACH dem Scraper und VOR dem Bundle-Build. Vergleicht die frisch
gescrapten Daten mit dem zuletzt veröffentlichten Stand (git HEAD) und lässt
verdächtige Änderungen nicht online gehen.

Zwei Ebenen:

1. Einzeltermine (werden sofort korrigiert):
   - schriftliche Prüfung an einem Sonntag            → Termin entfernt
   - mündlich vor schriftlich oder > 28 Tage danach   → mündlicher Termin entfernt
   - Anmeldeschluss nach der Prüfung oder > 90 Tage
     davor                                            → Anmeldeschluss entfernt
   - Termin ohne klar erkannten schriftlichen Tag in
     einer Kammer, die sonst saubere Termine hat      → Termin entfernt
   - doppelte schriftliche Termine                    → einer bleibt

2. Kammer-Ebene (Kammer wird "angehalten" = alter Stand bleibt online):
   - TOTALAUSFALL  alle künftigen Termine weg         → hält 1 Lauf, dann akzeptiert
   - SCHWUND       ≥3 und ≥60 % der Termine weg       → hält 1 Lauf, dann akzeptiert
   - VERLEGUNG     1 Termin um wenige Tage verrückt   → hält 1 Lauf, dann akzeptiert
   - VERSCHIEBUNG  ≥2 Termine um wenige Tage verrückt → hält bis zur Freigabe
   - FLUT          ≥10 neue oder >14 Termine          → hält bis zur Freigabe
   - ABWEICHUNG    Lux-Portal (zweite Quelle) nennt
                   einen Termin wenige Tage neben dem
                   der Webseite                       → hält bis zur Freigabe
     Nennt das Portal einen Termin, den die Webseite gar nicht hat, wird er
     ergänzt und gemeldet.

3. Gesamtbremse (Lauf bricht ab, nichts wird veröffentlicht):
   - Zahl der Termine oder der Kammern mit Terminen bricht stark ein

Freigabe einer angehaltenen Kammer: Eintrag in data/guard_approvals.json
    { "ihk-xyz": "<Fingerabdruck aus dem Bericht>" }

Umgebungsvariable GUARD_MODE:
    aktiv   (Standard) anhalten + korrigieren
    bericht nur berichten, nichts anhalten (für Entwicklung)
"""

import hashlib
import json
import os
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

DATA = ROOT / "data"
EXAM_FILE = DATA / "ihk_exam_dates.json"
STATE_FILE = DATA / "guard_state.json"
APPROVALS_FILE = DATA / "guard_approvals.json"
REPORT_FILE = DATA / "guard_report.json"
CROSSCHECK_FILE = DATA / "lux_crosscheck.json"
HISTORY_FILE = DATA / "guard_history.json"

SCRAPED = ("online", "online_js", "pdf", "manual")

# Schwellen
MAX_MDL_DAYS_AFTER = 28
MAX_FRIST_DAYS_BEFORE = 90
SHIFT_WINDOW_DAYS = 10
FLOOD_ADDED = 10
FLOOD_TOTAL = 14
SHRINK_MIN = 3
SHRINK_SHARE = 0.6
GLOBAL_EVENT_DROP = 0.4     # mehr als 40 % der Termine weg → Abbruch
GLOBAL_CHAMBER_DROP = 0.3   # mehr als 30 % der Kammern ohne Termine → Abbruch
GLOBAL_MIN_BASE = 20        # Gesamtbremse erst ab dieser Größe
GLOBAL_MAX_HOLDS = 8        # so viele Kammern gleichzeitig auffällig → Abbruch


def _d(s):
    try:
        return datetime.strptime(s, "%d.%m.%Y").date()
    except Exception:
        return None


def _load_previous():
    """Zuletzt veröffentlichter Stand aus git, sonst die Backup-Datei."""
    try:
        out = subprocess.run(
            ["git", "show", "HEAD:data/ihk_exam_dates.json"],
            cwd=ROOT, capture_output=True, text=True, check=True,
        ).stdout
        return json.loads(out)
    except Exception:
        backup = DATA / "ihk_exam_dates.backup.json"
        if backup.exists():
            return json.loads(backup.read_text(encoding="utf-8"))
    return []


def _load_json(path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _schr(event):
    """Schriftlicher Termin eines Events, so wie ihn auch der Build verwendet."""
    s = event.get("schriftlich")
    if s:
        return s
    if event.get("muendlich"):
        return None
    dates = event.get("dates") or []
    return dates[0] if dates else None


def future_dates(entry, today):
    """Menge der künftigen schriftlichen Termine einer Kammer."""
    out = set()
    for e in entry.get("exam_events", []) or []:
        d = _d(_schr(e) or "")
        if d and d >= today:
            out.add(d)
    return out


def fingerprint(entry, today):
    rows = sorted(
        (str(_schr(e)), str(e.get("muendlich")), str(e.get("anmeldeschluss")))
        for e in entry.get("exam_events", []) or []
        if (_d(_schr(e) or "") or date.min) >= today
    )
    return hashlib.sha1(json.dumps(rows).encode()).hexdigest()[:10]


def check_events(entry, today, fixes):
    """Ebene 1: Einzeltermine prüfen und korrigieren."""
    name = entry.get("name", entry.get("id"))
    kept, seen = [], {}
    events = entry.get("exam_events", []) or []
    has_clean = any(
        e.get("schriftlich") and (_d(e["schriftlich"]) or date.min) >= today for e in events
    )
    for e in events:
        s_txt = _schr(e)
        s = _d(s_txt or "")
        if not s or s < today:
            kept.append(e)
            continue

        if has_clean and not e.get("schriftlich"):
            fixes.append(f"{name}: unklarer Eintrag {s_txt} neben sauberen Terminen → entfernt")
            continue

        if s.weekday() == 6:
            fixes.append(f"{name}: Termin {s_txt} fällt auf einen Sonntag → entfernt")
            continue

        m = _d(e.get("muendlich") or "")
        if m and (m < s or (m - s).days > MAX_MDL_DAYS_AFTER):
            fixes.append(f"{name}: mündlich {e['muendlich']} passt nicht zu schriftlich {s_txt} → mündlich entfernt")
            e["muendlich"] = None
            if e.get("type") == "combined":
                e["type"] = "exam_date"

        f = _d(e.get("anmeldeschluss") or "")
        if f and (f > s or (s - f).days > MAX_FRIST_DAYS_BEFORE):
            fixes.append(f"{name}: Anmeldeschluss {e['anmeldeschluss']} passt nicht zu Termin {s_txt} → entfernt")
            e["anmeldeschluss"] = None

        if s in seen:
            other = seen[s]
            score = lambda ev: sum(1 for k in ("muendlich", "anmeldeschluss") if ev.get(k))
            if score(e) > score(other):
                kept[kept.index(other)] = e
                seen[s] = e
            fixes.append(f"{name}: Termin {s_txt} doppelt → zusammengeführt")
            continue

        seen[s] = e
        kept.append(e)
    entry["exam_events"] = kept


def classify(old_f, new_f):
    """Ebene 2: Regel bestimmen, die eine Kammer anhält (oder None)."""
    removed = old_f - new_f
    added = new_f - old_f

    if len(added) >= FLOOD_ADDED or len(new_f) > FLOOD_TOTAL:
        return "FLUT", f"{len(added)} neue Termine auf einmal, {len(new_f)} insgesamt", False

    shifts = 0
    used = set()
    for r in sorted(removed):
        for a in sorted(added):
            if a not in used and abs((a - r).days) <= SHIFT_WINDOW_DAYS:
                shifts += 1
                used.add(a)
                break
    if shifts >= 2:
        return "VERSCHIEBUNG", f"{shifts} Termine um wenige Tage verschoben", False
    if shifts == 1:
        return "VERLEGUNG", "ein Termin um wenige Tage verschoben", True

    if old_f and not new_f:
        return "TOTALAUSFALL", f"alle {len(old_f)} künftigen Termine verschwunden", True

    if len(removed) >= SHRINK_MIN and len(removed) >= SHRINK_SHARE * len(old_f) and not added:
        return "SCHWUND", f"{len(removed)} von {len(old_f)} Terminen verschwunden", True

    return None


def crosscheck(entry, portal_events, today, hints):
    """
    Gegenprobe mit dem Lux-Portal. Gibt ein Verdict zurück, wenn Portal und
    Webseite sich widersprechen, und ergänzt Portal-Termine, die der Webseite fehlen.
    """
    name = entry.get("name", entry.get("id"))
    new_f = future_dates(entry, today)
    portal = {}
    for pe in portal_events or []:
        d = _d(pe.get("schriftlich") or "")
        if d and d >= today:
            portal[d] = pe
    conflicts = []
    for d, pe in sorted(portal.items()):
        if d in new_f:
            continue
        near = [n for n in new_f if n not in portal and 0 < abs((n - d).days) <= SHIFT_WINDOW_DAYS]
        if near:
            conflicts.append(f"Portal {d.strftime('%d.%m.%Y')} / Webseite {near[0].strftime('%d.%m.%Y')}")
        else:
            entry.setdefault("exam_events", []).append({
                "dates": [x for x in (pe.get("schriftlich"), pe.get("muendlich"), pe.get("anmeldeschluss")) if x],
                "type": "combined" if pe.get("muendlich") else "exam_date",
                "schriftlich": pe.get("schriftlich"), "muendlich": pe.get("muendlich"),
                "anmeldeschluss": pe.get("anmeldeschluss"), "status": pe.get("status", "unknown"),
                "source": "lux_crosscheck", "evidence": pe.get("evidence", ""),
            })
            hints.append(f"{name}: Termin {d.strftime('%d.%m.%Y')} steht nur im Anmeldeportal, nicht auf der Webseite → ergänzt")
    if conflicts:
        return "ABWEICHUNG", "Anmeldeportal und Webseite widersprechen sich: " + "; ".join(conflicts), False
    return None


def evaluate(old_list, new_data, state, approvals, today, mode="aktiv", portal=None):
    """Kernlogik: gibt (new_data, report, new_state, approvals) zurück."""
    old_by_id = {x["id"]: x for x in old_list}
    approvals = dict(approvals)

    fixes, holds, released, infos, hints = [], [], [], [], []
    new_state = {}

    old_total = sum(len(future_dates(x, today)) for x in old_by_id.values())
    old_chambers = sum(1 for x in old_by_id.values() if future_dates(x, today))
    # Rohwerte des neuen Laufs (vor dem Anhalten) für die Gesamtbremse
    raw_total = sum(len(future_dates(x, today)) for x in new_data)
    raw_chambers = sum(1 for x in new_data if future_dates(x, today))

    for i, entry in enumerate(new_data):
        if entry.get("availability") not in SCRAPED and entry.get("status") != "manual":
            continue
        cid = entry["id"]
        name = entry.get("name", cid)

        raw_f = future_dates(entry, today)          # vor den Einzelkorrekturen
        own_fixes = []
        check_events(entry, today, own_fixes)

        old = old_by_id.get(cid)
        if not old:
            fixes.extend(own_fixes)
            continue
        old_f = future_dates(old, today)
        new_f = future_dates(entry, today)
        if len(raw_f - old_f) >= FLOOD_ADDED or len(raw_f) > FLOOD_TOTAL:
            verdict = ("FLUT", f"{len(raw_f - old_f)} neue Termine auf einmal, {len(raw_f)} insgesamt", False)
        else:
            verdict = classify(old_f, new_f)
            fixes.extend(own_fixes)

        if portal and cid in portal:
            cc = crosscheck(entry, portal[cid], today, hints)
            new_f = future_dates(entry, today)
            if cc and not verdict:
                verdict = cc

        if not verdict and not old_f and new_f:
            hints.append(
                f"{name}: hat wieder Termine ("
                + ", ".join(d.strftime("%d.%m.%Y") for d in sorted(new_f)) + "). Bitte einmal gegenprüfen."
            )

        if not verdict:
            removed, added = old_f - new_f, new_f - old_f
            if removed or added:
                infos.append(
                    f"{name}: +{len(added)} / −{len(removed)} Termine"
                    + (" (" + ", ".join(d.strftime("%d.%m.%Y") for d in sorted(added)) + " neu)" if added else "")
                )
            continue

        rule, reason, auto_release = verdict
        fp = fingerprint(entry, today)

        if approvals.get(cid) == fp:
            released.append(f"{name}: {rule} manuell freigegeben ({reason})")
            continue

        prev = state.get(cid, {})
        count = prev.get("count", 0) + 1 if prev.get("fingerprint") == fp else 1
        if auto_release and count >= 2:
            released.append(f"{name}: {rule} im zweiten Lauf bestätigt, übernommen ({reason})")
            continue

        holds.append({
            "id": cid, "name": name, "rule": rule, "reason": reason,
            "fingerprint": fp, "count": count,
            "auto_release": auto_release,
            "old": sorted(d.strftime("%d.%m.%Y") for d in old_f),
            "new": sorted(d.strftime("%d.%m.%Y") for d in new_f),
        })
        new_state[cid] = {
            "fingerprint": fp, "rule": rule, "count": count,
            "first_seen": prev.get("first_seen", today.isoformat()) if prev.get("fingerprint") == fp else today.isoformat(),
        }
        if mode == "aktiv":
            kept = dict(old)
            kept["guard_hold"] = {"rule": rule, "reason": reason, "since": new_state[cid]["first_seen"]}
            new_data[i] = kept

    # ── Ebene 3: Gesamtbremse ──
    new_total = sum(len(future_dates(x, today)) for x in new_data)
    new_chambers = sum(1 for x in new_data if future_dates(x, today))
    abort = None
    if old_total >= GLOBAL_MIN_BASE:
        if raw_total < old_total * (1 - GLOBAL_EVENT_DROP):
            abort = f"Termine brechen ein: {old_total} → {raw_total}"
        elif raw_chambers < old_chambers * (1 - GLOBAL_CHAMBER_DROP):
            abort = f"Kammern mit Terminen brechen ein: {old_chambers} → {raw_chambers}"
        elif len(holds) >= GLOBAL_MAX_HOLDS:
            abort = f"{len(holds)} Kammern gleichzeitig auffällig, das deutet auf einen Fehler im Scraper oder Netz"

    report = {
        "timestamp": datetime.now().isoformat(),
        "_old_total": old_total, "_new_total": new_total,
        "_old_chambers": old_chambers, "_new_chambers": new_chambers,
        "mode": mode,
        "totals": {"termine_alt": old_total, "termine_neu": new_total,
                   "kammern_alt": old_chambers, "kammern_neu": new_chambers},
        "abbruch": abort,
        "angehalten": holds,
        "freigegeben": released,
        "korrigiert": fixes,
        "hinweise": hints,
        "aenderungen": infos,
    }
    return new_data, report, new_state, approvals


def main():
    mode = os.environ.get("GUARD_MODE", "aktiv").strip().lower() or "aktiv"
    today = date.today()

    new_data = json.loads(EXAM_FILE.read_text(encoding="utf-8"))
    state = _load_json(STATE_FILE, {})
    approvals = _load_json(APPROVALS_FILE, {})

    # Gegenprobe nur verwenden, wenn sie aus diesem Lauf stammt
    portal = None
    cc = _load_json(CROSSCHECK_FILE, {})
    try:
        fresh = (datetime.now() - datetime.fromisoformat(cc.get("timestamp"))).total_seconds() < 6 * 3600
    except Exception:
        fresh = False
    if cc.get("ok") and fresh:
        portal = cc.get("chambers") or {}

    new_data, report, new_state, approvals = evaluate(_load_previous(), new_data, state, approvals, today, mode, portal)
    report["gegenprobe"] = f"{len(portal)} Kammern" if portal is not None else "nicht verfügbar"
    old_total, new_total = report.pop("_old_total"), report.pop("_new_total")
    old_chambers, new_chambers = report.pop("_old_chambers"), report.pop("_new_chambers")
    abort, holds, released = report["abbruch"], report["angehalten"], report["freigegeben"]
    fixes, infos, hints = report["korrigiert"], report["aenderungen"], report["hinweise"]

    # ── Ausgabe ──
    lines = ["🛡️  WÄCHTER — Plausibilitätsprüfung",
             f"   Termine: {old_total} → {new_total}   Kammern: {old_chambers} → {new_chambers}   Modus: {mode}"
             f"   Gegenprobe Portal: {report['gegenprobe']}"]
    if abort:
        lines.append(f"   ⛔ ABBRUCH: {abort}")
    for h in holds:
        hint = "wird im nächsten Lauf übernommen, wenn es so bleibt" if h["auto_release"] else "braucht Freigabe"
        lines.append(f"   ✋ ANGEHALTEN {h['name']} [{h['rule']}] {h['reason']} — {hint}")
        lines.append(f"        alt: {', '.join(h['old']) or '—'}")
        lines.append(f"        neu: {', '.join(h['new']) or '—'}")
        lines.append(f"        Freigabe: \"{h['id']}\": \"{h['fingerprint']}\"")
    for r in released:
        lines.append(f"   ✅ {r}")
    for f in fixes:
        lines.append(f"   🔧 {f}")
    for h in hints:
        lines.append(f"   👀 {h}")
    for inf in infos:
        lines.append(f"   ℹ️  {inf}")
    if not (abort or holds or fixes or infos or released):
        lines.append("   ✅ Keine Auffälligkeiten")
    print("\n".join(lines))

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write("```\n" + "\n".join(lines) + "\n```\n")

    # ── Email nur bei ernsten Fällen und nur bei automatischen Läufen ──
    # Ernst = Lauf abgebrochen ODER Kammer angehalten, die sich nicht von selbst
    # auflöst. Alles andere steht im Bericht (data/guard_history.json).
    serious = [h for h in holds if not h["auto_release"] and h["count"] == 1]
    is_scheduled = os.environ.get("GITHUB_EVENT_NAME", "") == "schedule"
    if is_scheduled and (abort or serious):
        parts = []
        if abort:
            parts.append(f"⛔ Scraper-Lauf abgebrochen, nichts veröffentlicht: {abort}")
        for h in serious:
            parts.append(
                f"✋ {h['name']} angehalten ({h['rule']}): {h['reason']}\n"
                f"   online bleibt: {', '.join(h['old']) or '—'}\n"
                f"   neu gelesen:   {', '.join(h['new']) or '—'}")
        parts.append("Die Webseite zeigt weiter den letzten geprüften Stand. "
                     "Zum Klären einfach im Claude-Chat des Projekts nachfragen.")
        try:
            from scraper.alert import send_alert_email
            send_alert_email([{"message": "\n\n".join(parts)}])
        except Exception as e:
            print(f"   ⚠️  Alert-Email nicht möglich: {e}")
    elif abort or holds or fixes or hints:
        print("   ✉️  Keine Email (nur bei ernsten Fällen in automatischen Läufen)")

    # ── Verlauf für spätere Nachfragen ──
    history = _load_json(HISTORY_FILE, [])
    history.append({
        "zeit": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "anlass": os.environ.get("GITHUB_EVENT_NAME", "lokal"),
        "termine": new_total, "kammern": new_chambers,
        "abbruch": abort,
        "angehalten": [f"{h['name']} [{h['rule']}] {h['reason']}" for h in holds],
        "freigegeben": released, "korrigiert": fixes, "hinweise": hints,
        "aenderungen": infos,
    })
    HISTORY_FILE.write_text(json.dumps(history[-60:], ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    REPORT_FILE.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if abort and mode == "aktiv":
        # Nichts schreiben: der Workflow bricht ab, der alte Stand bleibt online.
        sys.exit(1)

    if mode == "aktiv":
        EXAM_FILE.write_text(json.dumps(new_data, ensure_ascii=False, indent=2), encoding="utf-8")
        STATE_FILE.write_text(json.dumps(new_state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        APPROVALS_FILE.write_text(json.dumps(approvals, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    sys.exit(0)


if __name__ == "__main__":
    main()
