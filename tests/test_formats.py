#!/usr/bin/env python3
"""
Selbsttest der Parser: jedes bekannte Kammerformat mit Original-HTML-Ausschnitt
(Stand 14.12.2026, gegen die echten Seiten geprüft) und dem erwarteten Ergebnis.

Läuft im Workflow VOR dem Scraper. Schlägt ein Test fehl, wird nichts gescrapt
und nichts veröffentlicht. So kann eine Code-Änderung kein Format unbemerkt
kaputt machen.

Aufruf: python3 tests/test_formats.py
"""
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from scraper import parser_a, parser_c  # noqa: E402
import guard  # noqa: E402

# Die Beispiele stammen aus 2026/2027: gültige Jahre für den Test festnageln.
YEARS = {"2026", "2027"}
parser_a.VALID_YEARS = YEARS
parser_c.VALID_YEARS = YEARS

FAILED = []


def check(name, got, expected):
    if got != expected:
        FAILED.append(name)
        print(f"❌ {name}\n   erwartet: {expected}\n   erhalten: {got}")
    else:
        print(f"✅ {name}")


def rows(html):
    r = parser_a.parse("<html><body>" + html + "</body></html>", "test")
    return [(e.schriftlich, e.muendlich, e.anmeldeschluss) for e in r.exam_events]


def date_rows(html):
    r = parser_a.parse("<html><body>" + html + "</body></html>", "test")
    return [tuple(e.dates) for e in r.exam_events]


# ───────────────────────── Tabellen ─────────────────────────

check("Rhein-Neckar: Standardtabelle mit Monatsnamen", rows(
    "<table><tr><th>Schriftlicher Prüfungsteil</th><th>Mündlicher Prüfungsteil</th><th>Anmeldefrist</th><th>Status</th></tr>"
    "<tr><td>9. März 2027</td><td>12. März 2027</td><td>12. Februar 2027</td><td>Anmeldung möglich</td></tr></table>"),
    [("09.03.2027", "12.03.2027", "12.02.2027")])

check("Frankfurt: Standardtabelle numerisch", rows(
    "<table><tr><th>Schriftliche Prüfung</th><th>Mündliche Prüfung</th><th>Anmeldeschluss</th></tr>"
    "<tr><td>10.02.2027</td><td>23.02.2027</td><td>10.01.2027</td></tr></table>"),
    [("10.02.2027", "23.02.2027", "10.01.2027")])

check("Schwerin: Kopfzeile in td, 'praktische Prüfung' = mündlich", rows(
    "<table><tr><td>schriftliche Prüfung</td><td>praktische Prüfung</td><td>Anmeldefrist</td></tr>"
    "<tr><td>22.04.2027</td><td>23.04.2027</td><td>11.03.2027</td></tr></table>"),
    [("22.04.2027", "23.04.2027", "11.03.2027")])

MUC = ('<h2>Prüfungstermine</h2><table role="grid"><thead><tr><th>Termin</th><th>Anmeldeschluss</th><th>Bemerkung</th></tr></thead><tbody>'
       '<tr><td><p>20.01.2027</p></td><td><p>21.12.2026</p></td><td><p>mündl. Prüfung voraussichtlich 26.01.2027</p></td></tr>'
       '<tr><td><p>10.03.2027</p></td><td><p>08.02.2027</p></td><td><p>mündl. Prüfung voraussichtlich 16.03.2027</p></td></tr>'
       '<tr><td><p>14.04.2027</p></td><td><p>15.03.2027</p></td><td><p>mündl. Prüfung voraussichtlich 20.04.2027</p></td></tr>'
       '<tr><td><p></p></td><td><p></p></td><td><p></p></td></tr></tbody></table>')
check("München: Termin | Anmeldeschluss | Bemerkung mit mündlich", rows(MUC),
      [("20.01.2027", "26.01.2027", "21.12.2026"), ("10.03.2027", "16.03.2027", "08.02.2027"), ("14.04.2027", "20.04.2027", "15.03.2027")])

check("Berlin: beide Termine in einer Zelle, Leerzeichen im Datum", rows(
    "<table><tr><th>Datum</th><th>Anmeldeschluss</th></tr>"
    "<tr><td>Schriftlich 28 .01.2027 Mündlich 10 .02./11.02.2027</td><td>14.01.2027</td></tr>"
    "<tr><td>Schriftlich 27. 05.2027 Mündlich 09 .06./10.06.2027</td><td>06.05.2027</td></tr></table>"),
    [("28.01.2027", "10.02.2027", "14.01.2027"), ("27.05.2027", "09.06.2027", "06.05.2027")])

check("Hanau: Datum mit (mündlich …) in Klammern", rows(
    "<table><tr><th>Tag</th><th>Datum</th><th>Ort</th><th>Status</th></tr>"
    "<tr><td>Montag</td><td>01. März 2027 (mündlich 09.03.2027)</td><td>IHK Hanau</td><td>Anmeldung</td></tr></table>"),
    [("01.03.2027", "09.03.2027", None)])

check("Hochrhein-Bodensee: Anmeldeschluss in der Terminzelle, mündlicher Bereich", rows(
    "<h2>Prüfungstermine</h2><table><tr><th>Schriftliche Prüfung</th><th>Mündliche Prüfung</th></tr>"
    "<tr><td>23. Februar 2027,<br>(Anmeldeschluss: 2. Februar 2027)</td><td>mündliche Prüfung: 2.03./4.03.2027</td></tr></table>"),
    [("23.02.2027", "02.03.2027", "02.02.2027")])

check("Mittlerer Niederrhein: 'TT.MM. oder TT.MM.JJJJ' = erster Tag", rows(
    "<table><tr><th>Monat</th><th>Schriftlicher Prüfungstermin</th><th>Mündlicher Prüfungstermin</th></tr>"
    "<tr><td>Februar 2027</td><td>01.02.2027</td><td>15.02. oder 16.02.2027</td></tr></table>"),
    [("01.02.2027", "15.02.2027", None)])

check("Hagen: Spalte 'Anmeldung möglich ab' ist kein Termin", rows(
    "<p>Anmeldung zur Prüfung ab 16.12.2026 möglich</p>"
    "<table><tr><th>Schriftlicher Teil</th><th>Mündlicher Teil</th><th>Anmeldung möglich ab</th></tr>"
    "<tr><td>16.02.2027</td><td>22.02.2027</td><td>16.12.2026</td></tr>"
    "<tr><td>12.10.2027</td><td>14.10.2027</td><td>12.07.2027</td></tr>"
    "<tr><td>09.11.2027</td><td>16.11.2027</td><td>09.08.2027</td></tr></table>"),
    [("16.02.2027", "22.02.2027", None), ("12.10.2027", "14.10.2027", None), ("09.11.2027", "16.11.2027", None)])

check("Düsseldorf: reine Wiederholer-Zeile wird übersprungen", rows(
    "<h2>Prüfungstermine</h2><p>Termine der Prüfung:</p>"
    '<table><tr class="tr--header"><th><div><strong>Schriftlicher</strong></div><div><strong>Prüfungsteil</strong></div></th>'
    "<th><strong>Mündlicher Prüfungsteil</strong><br><strong>(voraussichtlich)</strong></th>"
    "<th><strong>Anmeldung ab</strong><br><strong>(10.00 Uhr)</strong></th><th><strong>Anmeldeschluss bis</strong></th></tr>"
    "<tr><td> </td><td>28.01.2027 (Wiederholer)</td><td>14.12.2026</td><td>04.01.2027</td></tr>"
    "<tr><td><strong>22.02.2027</strong></td><td>25.02.2027</td><td>29.11.2026</td><td>05.02.2027</td></tr></table>"),
    [("22.02.2027", "25.02.2027", "05.02.2027")])

check("Ostwestfalen: Anmeldebeginn und Anmeldeschluss getrennt", rows(
    "<table><tr><th>Schriftlicher Teil</th><th>Mündlicher Teil</th><th>Anmeldebeginn</th><th>Anmeldeschluss</th></tr>"
    "<tr><td>16.12.2026</td><td>18.12.2026</td><td>23.09.2026</td><td>01.12.2026</td></tr></table>"),
    [("16.12.2026", "18.12.2026", "01.12.2026")])

check("Nord Westfalen: mündlich nur als Kalenderwoche", rows(
    "<table><tr><th>Schriftliche Prüfung</th><th>Anmeldeschluss</th><th>Mündliche Prüfung (voraussichtlich)</th><th>Prüfungsort</th></tr>"
    "<tr><td>11. Januar 2027</td><td>11. Dezember 2026</td><td>3./4. KW</td><td>Münster</td></tr></table>"),
    [("11.01.2027", None, "11.12.2026")])

check("Pfalz: Zwischenzeile '2 0 2 7'", rows(
    "<table><tr><th>schriftliche Prüfung</th><th>mündliche Prüfung</th></tr><tr><td>2 0 2 7</td><td></td></tr>"
    "<tr><td>Dienstag, 19. Januar 2027</td><td>Mittwoch, 20. Januar 2027</td></tr></table>"),
    [("19.01.2027", "20.01.2027", None)])

check("Kiel: 'T1. / T2. Monat JJJJ | Anmeldeschluss'", rows(
    "<h2>Termine</h2><table><thead><tr><th>2026 / 2027</th><th>Anmeldeschluss</th></tr></thead><tbody>"
    "<tr><td>4. / 11. Februar 2027</td><td>14. Januar 2027</td></tr>"
    "<tr><td>9. / 18. Juni 2027</td><td>19. Mai 2027</td></tr></tbody></table>"),
    [("04.02.2027", "11.02.2027", "14.01.2027"), ("09.06.2027", "18.06.2027", "19.05.2027")])

check("Gießen: Lehrgangszeiträume sind keine Prüfungstermine", rows(
    "<h2>Vorbereitung</h2><table><tr><td>16.02.2027 - 19.03.2027</td><td>Anmeldung möglich</td><td>https://x</td></tr>"
    "<tr><td>06.04.2027 - 04.05.2027</td><td>Anmeldung möglich</td><td>https://x</td></tr></table>"
    "<h2>Prüfungstermine</h2><table><tr><th>schriftliche Prüfung</th><th>mündliche Prüfung</th><th>Status</th></tr>"
    "<tr><td>Di, 02.03.2027 Flutgraben 4, Gießen</td><td>Di, 09.03.2027 Flutgraben 4, Gießen</td><td>wenige Plätze verfügbar</td></tr>"
    "<tr><td>Di, 04.05.2027 Flutgraben 4, Gießen</td><td>Di, 11.05.2027 Flutgraben 4, Gießen</td><td>verfügbar</td></tr></table><p>Stand: 03.12.2026</p>"),
    [("02.03.2027", "09.03.2027", None), ("04.05.2027", "11.05.2027", None)])

# ───────────────────────── Textzeilen und Listen ─────────────────────────

check("Karlsruhe: Zeilen 'Datum – schriftliche/mündliche Prüfung', zerrissenes Datum", rows(
    "<h2><strong>Termine zur Prüfung</strong></h2><div class=\"text\"><span>Für das Jahr <strong>2027</strong> sind folgende Prüfungstermine vorgesehen:</span></div>"
    "<div><span>23.02.2027 – schriftliche/mündliche Prüfung</span><br><span><strong>Anmeldung möglich</strong></span>"
    "<br><span>11.08.2027 – schriftliche/mündliche Prüfung</span><br><span><strong>Anmeldung ab 07.06.2027 möglich</strong></span>"
    "<br>27<span>.10.2027 – schriftliche/mündliche Prüfung</span><br><span><strong>Anmeldung ab 09.08.2027 möglich</strong></span></div>"),
    [("23.02.2027", "23.02.2027", None), ("11.08.2027", "11.08.2027", None), ("27.10.2027", "27.10.2027", None)])

check("Braunschweig: 'TT. Monat und TT. Monat JJJJ (schriftliche und mündliche Prüfung)'", rows(
    "<h3>Prüfungstermine: </h3><ul><li><span>27. Januar und 03. Februar 2027 (schriftliche und mündliche Prüfung)</span></li>"
    "<li><span>03. Februar 2027 (mündliche Wiederholungsprüfung)</span></li>"
    "<li><span>07. Dezember und 14. Dezember 2027 (schriftliche und mündliche Prüfung)</span></li>"
    "<li><span>14. Dezember 2027 (mündliche Wiederholungsprüfung)</span></li></ul>"),
    [("27.01.2027", "03.02.2027", None), ("07.12.2027", "14.12.2027", None)])

check("Coburg: 'Datum (schriftlich …) und Datum (mündliche Prüfung)'", rows(
    '<table><tbody><tr><td>Vollprüfung – schriftlicher und praktischer Teil</td><td>395,00 €</td></tr></tbody></table>'
    '<div class="text"><strong>Prüfungstermine und Online-Anmeldung</strong></div>'
    '<div class="text">\n17.02.2027 (schriftlich/PC-Prüfung) und 18.02.2027 (mündliche Prüfung)\n</div>'
    '<div class="text">\n14.10.2027 (schriftlich/PC-Prüfung) und 15.10.2027 (mündliche Prüfung)\n<br>\n</div>'
    '<div class="text"><strong>Anmeldeschluss ist jeweils 30 Kalendertage vor dem Prüfungstermin.</strong></div>'),
    [("17.02.2027", "18.02.2027", None), ("14.10.2027", "15.10.2027", None)])

check("Rostock: Veranstaltungsliste, ein Datum pro Eintrag", date_rows(
    "<div><h3>Prüfung zum zertifizierten WEG-Verwalter Januar 2027</h3><p>26. Januar 2027</p>"
    "<h3>Prüfung zum zertifizierten WEG-Verwalter April 2027</h3><p>29. April 2027</p></div>"),
    [("26.01.2027",), ("29.04.2027",)])

# ───────────────────────── Lux-Portal (JSON) ─────────────────────────


def lux(*items):
    payload = [[{"durchfuehrungen": [
        {"datum": d, "anmeldefrist": f, "anmeldungMoeglich": True, "freiePlaetze": p,
         "pooltermin": pool, "zusatzinfoOnlineanmeldung": info}
        for d, f, p, pool, info in items]}]]
    return [(e.schriftlich, e.muendlich, e.anmeldeschluss, e.status)
            for e in parser_c._events_from_lux_api(payload, False)]


check("Lux Hannover: mündlich im Zusatztext, Frist in deutscher Zeit", lux(
    ("2027-01-15", "2026-12-26T22:59:59Z", 2, False, "Die mündliche Prüfung findet am 21.01.2027 statt")),
    [("15.01.2027", "21.01.2027", "26.12.2026", "anmeldung_moeglich")])
check("Lux Magdeburg: mündlich ohne Jahr, Pool-Termin 2099 ignoriert", lux(
    ("2099-01-01", "2098-12-18T22:59:59Z", 10, False, "Pool - Termin"),
    ("2027-02-03", "2027-01-06T22:59:59Z", 9, False, "mündlich 17.02.")),
    [("03.02.2027", "17.02.2027", "06.01.2027", "anmeldung_moeglich")])
check("Lux Düsseldorf: mündlich mit Monatsnamen", lux(
    ("2027-02-22", "2027-02-05T22:59:59Z", 3, False, "(mündlicher Termin 25. Februar 2027)")),
    [("22.02.2027", "25.02.2027", "05.02.2027", "anmeldung_moeglich")])
check("Lux Leipzig/Regensburg: mündlich am gleichen Tag", lux(
    ("2027-03-11", "2027-02-18T22:59:59Z", 11, False, "die mündliche Prüfung findet am gleichen Tag statt"),
    ("2027-05-05", "2027-04-24T21:59:59Z", 5, False, "Mündliche Prüfung voraussichtlich am gleichen Tag")),
    [("11.03.2027", "11.03.2027", "18.02.2027", "anmeldung_moeglich"), ("05.05.2027", "05.05.2027", "24.04.2027", "anmeldung_moeglich")])
check("Lux Freiburg: Ortsangaben im Zusatztext", lux(
    ("2027-02-02", "2027-01-18T22:59:59Z", 16, False, "schriftlich in Offenburg | mündlich 03.02.2027 in Freiburg")),
    [("02.02.2027", "03.02.2027", "18.01.2027", "anmeldung_moeglich")])
check("Lux: ausgebucht bei 0 freien Plätzen, doppelte Einträge zusammengeführt", lux(
    ("2027-04-26", "2027-04-05T21:59:59Z", 0, False, None),
    ("2027-04-26", "2027-04-05T21:59:59Z", 21, False, None)),
    [("26.04.2027", None, "05.04.2027", "ausgebucht")])

# ───────────────────────── Wächter ─────────────────────────

D = lambda *xs: {date(2027, m, d) for m, d in xs}
rule = lambda old, new: (guard.classify(old, new) or (None,))[0]
check("Wächter: unverändert", rule(D((1, 15), (3, 10)), D((1, 15), (3, 10))), None)
check("Wächter: ein neuer Termin ist normal", rule(D((1, 15)), D((1, 15), (3, 10))), None)
check("Wächter: ein Termin fällt weg ist normal", rule(D((1, 15), (3, 10), (5, 5)), D((3, 10), (5, 5))), None)
check("Wächter: alle Termine weg", rule(D((1, 15), (3, 10)), set()), "TOTALAUSFALL")
check("Wächter: zwei Termine um eine Woche verschoben", rule(D((1, 27), (3, 31)), D((2, 3), (4, 7))), "VERSCHIEBUNG")
check("Wächter: ein Termin verschoben", rule(D((1, 26), (4, 14)), D((1, 20), (4, 14))), "VERLEGUNG")
check("Wächter: zu viele neue Termine", rule(set(), {date(2027, 1, d) for d in range(1, 13)}), "FLUT")
check("Wächter: starker Schwund", rule(D((1, 15), (3, 10), (5, 5), (7, 7)), D((7, 7))), "SCHWUND")

# Gegenprobe Portal ↔ Webseite
def cc(web, portal_dates):
    entry = {"id": "x", "name": "X", "exam_events": [{"schriftlich": d, "dates": [d]} for d in web]}
    hints = []
    v = guard.crosscheck(entry, [{"schriftlich": d} for d in portal_dates], date(2026, 12, 15), hints)
    return (v[0] if v else None, sorted(e["schriftlich"] for e in entry["exam_events"]))

check("Gegenprobe: Portal bestätigt Webseite", cc(["27.01.2027", "31.03.2027"], ["31.03.2027"]),
      (None, ["27.01.2027", "31.03.2027"]))
check("Gegenprobe: Webseite eine Woche daneben", cc(["03.02.2027", "07.04.2027"], ["31.03.2027"])[0], "ABWEICHUNG")
check("Gegenprobe: Portal-Termin fehlt auf der Webseite, wird ergänzt", cc(["27.01.2027"], ["02.06.2027"]),
      (None, ["02.06.2027", "27.01.2027"]))

print()
if FAILED:
    print(f"⛔ {len(FAILED)} Test(s) fehlgeschlagen: {', '.join(FAILED)}")
    sys.exit(1)
print("✅ Alle Format-Tests bestanden")
