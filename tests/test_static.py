#!/usr/bin/env python3
"""
Prüft die erzeugten Seiten (scripts/build_static.py): Der Generator läuft in ein
leeres Verzeichnis, danach wird das Ergebnis untersucht. Schlägt etwas fehl, ist
der Rückgabewert 1.

Aufruf: python3 tests/test_static.py
"""
import json
import re
import shutil
import sys
import tempfile
import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import build_static as bs  # noqa: E402

FAILED = []


def check(name, ok, detail=""):
    if ok:
        print(f"✅ {name}")
    else:
        FAILED.append(name)
        print(f"❌ {name}{(': ' + str(detail)[:300]) if detail else ''}")


def ohne_skripte(html):
    return re.sub(r"<script\b.*?</script>", "", html, flags=re.DOTALL)


tmp = Path(tempfile.mkdtemp(prefix="static-test-"))
try:
    # Ausgangslage: eine Startseite ohne Vorab-Ansicht
    index_src = (ROOT / "index.html").read_text(encoding="utf-8")
    if bs.START in index_src:
        a, b = index_src.index(bs.START), index_src.index(bs.END) + len(bs.END)
        index_src = index_src[:a] + index_src[b:]
    (tmp / "index.html").write_text(index_src, encoding="utf-8")
    for f in ("pruefung.html", "app.html", "pruefungsfragen.html", "impressum.html", "datenschutz.html", "nutzungsbedingungen.html", "support.html"):
        if (ROOT / f).exists():
            shutil.copy(ROOT / f, tmp / f)

    heute = date.today()
    bs.main(ziel=tmp, heute=heute)
    erster_lauf = {p.relative_to(tmp).as_posix(): p.read_bytes() for p in tmp.rglob("*") if p.is_file()}
    bs.main(ziel=tmp, heute=heute)
    zweiter_lauf = {p.relative_to(tmp).as_posix(): p.read_bytes() for p in tmp.rglob("*") if p.is_file()}
    check("Zweiter Lauf ändert nichts (keine künstlichen Änderungen in Git)", erster_lauf == zweiter_lauf,
          [k for k in erster_lauf if erster_lauf[k] != zweiter_lauf.get(k)])

    daten = bs.lade(heute)
    kammern = daten["kammern"]

    # ── Startseite ──
    index = (tmp / "index.html").read_text(encoding="utf-8")
    check("Startseite: genau ein Vorab-Block in <div id=\"root\">", index.count(bs.START) == 1 and index.count(bs.END) == 1
          and '<div id="root">' + bs.START in index and bs.END + "</div>" in index)
    block = index[index.index(bs.START):index.index(bs.END)]
    n_karten = len(re.findall(r'<time datetime="\d{4}-\d{2}-\d{2}">', block))
    gruppen = bs.gruppiere(daten["kommend"])
    check("Startseite: Termine stehen ohne JavaScript im HTML", n_karten == min(10, len(gruppen)), n_karten)
    # Jede Prüfung nur einmal: Kammern, die auf eine andere verweisen, hängen an deren Karte
    schluessel = [(g["schr"], g.get("via") or g["ihk"]) for g in gruppen]
    check("Terminliste: jede Prüfung erscheint genau einmal", len(schluessel) == len(set(schluessel))
          and set(schluessel) == {(e["schr"], e.get("via") or e["ihk"]) for e in daten["kommend"]},
          f"{len(schluessel)} Karten, {len(set(schluessel))} Prüfungen")
    check("Terminliste: kein Eintrag geht beim Zusammenfassen verloren",
          sum(1 + len(g["auch"]) for g in gruppen) == len(daten["kommend"]),
          f'{sum(1 + len(g["auch"]) for g in gruppen)} von {len(daten["kommend"])}')
    check("Terminliste: nach Datum sortiert, verweisende Kammern alphabetisch",
          [g["_d"] for g in gruppen] == sorted(g["_d"] for g in gruppen)
          and all([a["ihk"] for a in g["auch"]] == sorted(a["ihk"] for a in g["auch"]) for g in gruppen))
    kopfzeilen = re.findall(r'<time datetime="(\d{4}-\d{2}-\d{2})">[^<]*</time></div><div[^>]*><a href="/termine/([a-z0-9-]+)\.html"', block)
    check("Startseite: keine Prüfung doppelt in der Vorab-Ansicht", len(kopfzeilen) == n_karten and len(set(kopfzeilen)) == len(kopfzeilen), kopfzeilen[:4])
    mit_auch = [g for g in gruppen[:10] if g["auch"]]
    check("Startseite: verweisende Kammern stehen auf der Karte der prüfenden Kammer",
          block.count("Auch Prüfungsort für: ") == len(mit_auch)
          and all(f'href="/termine/{a["_ihk_id"]}.html"' in block for g in mit_auch for a in g["auch"]))
    check("Startseite: die App wird im Text genannt", "Prüfungstrainer-App" in block and "WEG Verwalter Prüfungstrainer" in block)
    check("Startseite: Links zu Kammerseiten und Übersicht", 'href="/termine/"' in block and 'href="/termine/ihk-' in block)
    check("Startseite: Bereiche, auf die das Seitenlayout zugreift", all(x in block for x in ('id="termine"', 'class="app-box"', "<nav ", "<header ", "<footer ")))
    check("Startseite: Teilfreigabe, keine Frist, kein mündlicher Termin, keine Gebühr im Vorab-Block",
          not re.search(r"Frist|Mündlich|\d[ \u00a0]?€", block), re.findall(r".{20}(?:Frist|Mündlich|\d[ \u00a0]?€).{10}", block)[:2])

    # ── Kammerseiten ──
    seiten = sorted((tmp / "termine").glob("ihk-*.html"))
    check("Eine Seite je Kammer", len(seiten) == len(kammern), f"{len(seiten)} Seiten, {len(kammern)} Kammern")
    probleme = {"h1": [], "canonical": [], "strich": [], "roh": [], "datum": [], "json": [], "links": [], "leer": []}
    alle_ziele = {"/", "/termine/"} | {f"/termine/{p.name}" for p in seiten} | {"/" + f.name for f in tmp.glob("*.html")}
    for p in seiten + [tmp / "termine" / "index.html"]:
        h = p.read_text(encoding="utf-8")
        name = p.name
        if h.count("<h1") != 1:
            probleme["h1"].append(name)
        ziel = "/termine/" if name == "index.html" else f"/termine/{name}"
        if f'<link rel="canonical" href="{bs.SITE}{ziel}">' not in h:
            probleme["canonical"].append(name)
        if re.search(r"[–—]", h):
            probleme["strich"].append(name)
        if re.search(r"\bNone\b|\{[a-z_]+\}|\bnan\b", ohne_skripte(h)):
            probleme["roh"].append(name)
        # Teilfreigabe: numerische Daten (mündlich, Frist) nur im JSON, nicht im lesbaren Text
        text = ohne_skripte(h)
        reste = [x for x in re.findall(r"\d{2}\.\d{2}\.\d{4}", text) if x != daten["stand"]]
        if reste or re.search(r"\d[ \u00a0]?€", text):
            probleme["datum"].append(f"{name}: {reste[:2]}")
        for m in re.finditer(r'<script type="application/(?:ld\+)?json"[^>]*>(.*?)</script>', h, re.DOTALL):
            try:
                json.loads(m.group(1))
            except ValueError:
                probleme["json"].append(name)
        for href in re.findall(r'href="(/[^"#?]*)', h):
            # Seiten aus diesem Lauf oder vorhandene Dateien (Stylesheet, Schriften, Icons)
            if href not in alle_ziele and not (ROOT / href.lstrip("/")).is_file():
                probleme["links"].append(f"{name}: {href}")
        if "<time datetime=" not in h:
            probleme["leer"].append(name)
    check("Jede Seite hat genau eine Hauptüberschrift", not probleme["h1"], probleme["h1"])
    check("Jede Seite nennt ihre eigene Adresse als canonical", not probleme["canonical"], probleme["canonical"])
    check("Keine Gedankenstriche im Text", not probleme["strich"], probleme["strich"][:5])
    check("Keine rohen Platzhalter (None, {name})", not probleme["roh"], probleme["roh"][:5])
    check("Teilfreigabe: mündlicher Termin, Frist und Gebühr stehen nur in den Daten für JavaScript", not probleme["datum"], probleme["datum"][:5])
    check("Eingebettetes JSON ist gültig", not probleme["json"], probleme["json"][:5])
    check("Alle internen Links führen zu vorhandenen Seiten", not probleme["links"], sorted(set(probleme["links"]))[:8])
    check("Jede Seite nennt mindestens einen Termin (eigen oder in der Nähe)", not probleme["leer"], probleme["leer"][:8])

    # Stichproben je Variante
    def seite(kid):
        return (tmp / "termine" / f"{kid}.html").read_text(encoding="utf-8")

    mit = next((k for k in kammern.values() if len(k["termine"]) > 1), None)
    if mit:
        h = seite(mit["id"])
        check(f"Kammer mit Terminen ({mit['id']}): nächster Termin, Tabelle, Anmeldelink",
              'class="naechster-datum"' in h and 'id="tt"' in h and h.count("<tr><td>") == len(mit["termine"]) - 1
              and ("Zur Anmeldung bei der" in h or not mit["url"]))
        td = json.loads(re.search(r'<script type="application/json" id="td">(.*?)</script>', h, re.DOTALL).group(1))
        check(f"Kammer mit Terminen ({mit['id']}): Details für alle Termine, Gebühr mit Quelle",
              len(td["t"]) == len(mit["termine"]) and td["o"] == 1 and (bool(td["g"]) == (mit["fee"] is not None)) and (bool(td["gq"]) == bool(td["g"])), td)
    verweis = next((k for k in kammern.values() if k["ziel"]), None)
    if verweis:
        h = seite(verweis["id"])
        z = kammern[verweis["ziel"]]
        check(f"Verweisende Kammer ({verweis['id']}): nennt die prüfende Kammer und Termine in der Nähe",
              "prüft nicht selbst" in h and z["pfad"] in h and "Nächster Termin in der Nähe" in h)
    ohne = next((k for k in kammern.values() if not k["termine"] and not k["ziel"] and k["avail"] == "not_offered"), None)
    if ohne:
        h = seite(ohne["id"])
        check(f"Kammer ohne Prüfung ({ohne['id']}): sagt das klar und nennt Alternativen",
              "nicht angeboten" in h and "Prüfende Kammern in der Nähe" in h)

    # ── Ratgeber und Prüfungsfragen ──
    for datei, pfad in (("pruefung.html", "/pruefung.html"), ("pruefungsfragen.html", "/pruefungsfragen.html")):
        f = tmp / datei
        if not f.exists():
            check(f"{datei} ist vorhanden", False)
            continue
        h = f.read_text(encoding="utf-8")
        fehler = []
        if h.count("<h1") != 1:
            fehler.append("nicht genau eine Hauptüberschrift")
        if f'<link rel="canonical" href="{bs.SITE}{pfad}">' not in h:
            fehler.append("canonical fehlt")
        if re.search(r"[–—]", h):
            fehler.append("Gedankenstrich im Text")
        if re.search(r"\bNone\b|\{[a-z_]+\}", ohne_skripte(h)):
            fehler.append("roher Platzhalter")
        for m in re.finditer(r'<script type="application/(?:ld\+)?json"[^>]*>(.*?)</script>', h, re.DOTALL):
            try:
                json.loads(m.group(1))
            except ValueError:
                fehler.append("ungültiges JSON")
        for href in re.findall(r'href="(/[^"#?]*)', h):
            if href not in alle_ziele and not (ROOT / href.lstrip("/")).is_file():
                fehler.append(f"toter Link {href}")
        check(f"{datei}: Aufbau, Text und Links in Ordnung", not fehler, fehler[:5])
    rg = (tmp / "pruefung.html").read_text(encoding="utf-8")
    check("Ratgeber: eigene Abschnitte für Kosten, mündliche Prüfung und Pflicht",
          all(f'id="{x}"' in rg for x in ("kosten", "muendlich", "pflicht", "befreiung", "ablauf", "anmeldung")))
    z = bs.seite_ratgeber.zahlen(daten, bs)
    if z["fees"]:
        check("Ratgeber: Gebührenspanne stammt aus den aktuellen Daten",
              bs.eur(z["fees"]["min"][0]) in rg and bs.eur(z["fees"]["max"][0]) in rg)
    fr = (tmp / "pruefungsfragen.html").read_text(encoding="utf-8") if (tmp / "pruefungsfragen.html").exists() else ""
    fragen = json.loads((ROOT / "data" / "pruefungsfragen.json").read_text(encoding="utf-8"))["fragen"]
    check("Prüfungsfragen: jede Frage mit Antworten und aufklappbarer Lösung",
          fr.count('<article class="frage"') == len(fragen) and fr.count('<details class="loesung">') == len(fragen)
          and fr.count('class="antwort"') == sum(len(f["antworten"]) for f in fragen))

    # ── Übersicht ──
    hub = (tmp / "termine" / "index.html").read_text(encoding="utf-8")
    check("Übersicht: alle Kammern verlinkt", all(f'href="{k["pfad"]}"' in hub for k in kammern.values()))
    n_eigene = sum(len(k["termine"]) for k in kammern.values())
    chrono = hub[hub.index('id="alle-termine"'):]
    check("Übersicht: alle eigenen Termine in der Liste nach Datum", chrono.count("<li><time") == n_eigene, f"{chrono.count('<li><time')} von {n_eigene}")

    # ── Sitemap ──
    sm = ET.parse(tmp / "sitemap.xml").getroot()
    ns = {"s": "http://www.sitemaps.org/schemas/sitemap/0.9"}
    locs = [u.find("s:loc", ns).text for u in sm.findall("s:url", ns)]
    check("Sitemap: Startseite, Übersicht und alle Kammerseiten", bs.SITE + "/" in locs and bs.SITE + "/termine/" in locs
          and all(bs.SITE + k["pfad"] in locs for k in kammern.values()) and len(locs) == len(set(locs)))
    check("Sitemap: jede Adresse mit lastmod im ISO-Format",
          all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", u.find("s:lastmod", ns).text or "") for u in sm.findall("s:url", ns)))

    # lastmod bleibt stehen, solange sich der Inhalt nicht ändert
    meta1 = json.loads((tmp / "data" / "static_meta.json").read_text(encoding="utf-8"))
    alt = {k: {"hash": v["hash"], "lastmod": "2020-01-01"} for k, v in meta1.items()}
    (tmp / "data" / "static_meta.json").write_text(json.dumps(alt), encoding="utf-8")
    bs.main(ziel=tmp, heute=heute)
    meta2 = json.loads((tmp / "data" / "static_meta.json").read_text(encoding="utf-8"))
    check("Sitemap: lastmod ändert sich nur mit dem Inhalt", all(v["lastmod"] == "2020-01-01" for v in meta2.values()),
          [k for k, v in meta2.items() if v["lastmod"] != "2020-01-01"][:5])

    # ── Startseite: Barrierefreiheit und Schriften (Lighthouse-Bericht vom 24.12.2026) ──
    bundle = (ROOT / "assets" / "index-EXWOLlBA.js").read_text(encoding="utf-8")
    start = (tmp / "index.html").read_text(encoding="utf-8")
    check("Startseite: keine Schriften von Google", all("fonts.googleapis" not in t and "fonts.gstatic" not in t for t in (start, bundle)))
    check("Startseite: Schriften lokal und vorab geladen", start.count('rel="preload" href="/assets/fonts/') == 4
          and all((ROOT / "assets" / "fonts" / f).exists() for f in re.findall(r'href="/assets/fonts/([^"]+)"', start)))
    check("Startseite: Auswahlfelder beschriftet (App und Vorab-Ansicht)",
          '"aria-label":"Bundesland"' in bundle and '"aria-label":"Sortierung"' in bundle
          and 'aria-label="Bundesland"' in start and 'aria-label="Sortierung"' in start)
    check("Startseite: Hauptbereich ausgezeichnet (App und Vorab-Ansicht)", 'id:"termine",role:"main"' in bundle and '<section id="termine" role="main"' in start)
    vorab = start[start.find("<!--STATISCH:ANFANG"):start.find("<!--STATISCH:ENDE-->")]
    hell = re.sub(r"<header\b.*?</header>", "", vorab, flags=re.DOTALL)   # im dunklen Kopf ist das helle Grau richtig
    blass = [m for m in re.findall(r'<(?:span|div|a|p)\b[^>]*color:(#94a3b8|#3b82f6)[^>]*>[^<]{2,}', hell)]
    check("Startseite: kein blasser Text auf hellem Grund in der Vorab-Ansicht", not blass, blass[:5])
    check("Startseite: App startet erst nach dem ersten Bild der Vorab-Ansicht", 'type:"largest-contentful-paint",buffered:!0' in bundle and 'd3.createRoot(' in bundle)

    # ── Terminliste der App: eine Karte je Prüfung ──
    check("App: Liste fasst Einträge je Prüfung zusammen", 'auch:(e.m?e.a:e.a.slice(1))' in bundle and '"Auch Prüfungsort für: "' in bundle
          and "S.auch.some(x=>x.state===q)" in bundle)

    def eintrag(schr, ihk, via=None):
        t, m, j = schr.split(".")
        return {"schr": schr, "ihk": ihk, "via": via, "_d": date(int(j), int(m), int(t)), "_ihk_id": ihk.lower().replace(" ", "-")}
    probe = bs.gruppiere([
        eintrag("02.03.2027", "IHK B", via="IHK A"),      # Verweis steht vor der prüfenden Kammer
        eintrag("02.03.2027", "IHK A"),
        eintrag("02.03.2027", "IHK A"),                   # zweiter eigener Termin am selben Tag
        eintrag("01.03.2027", "IHK D", via="IHK C"),      # prüfende Kammer fehlt in den Daten
        eintrag("01.03.2027", "IHK E", via="IHK C"),
    ])
    check("Gruppierung: Sonderfälle (Verweis zuerst, doppelter Termin, fehlende Hauptkammer)",
          [(g["schr"], g["ihk"], [a["ihk"] for a in g["auch"]]) for g in probe]
          == [("01.03.2027", "IHK D", ["IHK E"]), ("02.03.2027", "IHK A", ["IHK B"]), ("02.03.2027", "IHK A", [])],
          [(g["schr"], g["ihk"], [a["ihk"] for a in g["auch"]]) for g in probe])

    # ── Alle Seiten: keine fremden Server, Unterseiten barrierefrei ──
    alle_html = sorted(ROOT.glob("*.html")) + sorted((ROOT / "termine").glob("*.html"))
    fremd = [f.name for f in alle_html if re.search(r"fonts\.googleapis|fonts\.gstatic|<link[^>]+rel=\"preconnect\"", f.read_text(encoding="utf-8"))]
    check("Keine Seite lädt Schriften von Google", not fremd, fremd)
    app = (ROOT / "app.html").read_text(encoding="utf-8")
    check("App-Seite: Schriften lokal eingebunden", app.count("@font-face") == 4 and app.count('rel="preload" href="/assets/fonts/') >= 2
          and "--leise:#5f6e85" in app)
    recht = {}
    for f in ("impressum.html", "datenschutz.html", "nutzungsbedingungen.html", "support.html"):
        t = (ROOT / f).read_text(encoding="utf-8")
        if not (t.count("<main>") == 1 and t.count("</main>") == 1 and t.index("</main>") < t.index("<footer>")
                and 'name="description"' in t and f'rel="canonical" href="{bs.SITE}/{f}"' in t and "#94a3b8" not in t):
            recht[f] = "Hauptbereich, Beschreibung, canonical oder Kontrast fehlt"
    check("Rechtsseiten: Hauptbereich, Beschreibung, canonical, lesbarer Fuß", not recht, recht)
    ds = (ROOT / "datenschutz.html").read_text(encoding="utf-8")
    check("Datenschutzerklärung passt zu den lokalen Schriften", "Google Fonts" not in ds and "3.3 Schriftarten" in ds)
    css = (ROOT / "assets" / "seite.css").read_text(encoding="utf-8")
    check("Unterseiten: Links im Fließtext sind unterstrichen", "main p a:not(.knopf)" in css and "text-decoration:underline" in css)
    kopf = bs.kopf_html("t", "b", "/x.html")
    check("Unterseiten: alle vier Schriftschnitte vorab geladen (kein Springen beim Nachladen)", kopf.count('rel="preload" href="/assets/fonts/') == 4)

    # ── Hilfsfunktionen ──
    check("Betrag: ganze Euro ohne Nachkommastellen", bs.eur(400) == "400\u00a0€" and bs.eur(369.5) == "369,50\u00a0€" and bs.eur(None) == "")
    check("Entfernung: auf 5 km gerundet", bs.km_text(33.4) == "rund 35 km" and bs.km_text(6.2) == "rund 6 km")
    a = {"lat": 48.1351, "lon": 11.582}
    b = {"lat": 48.3705, "lon": 10.8978}
    check("Entfernung München–Augsburg plausibel", 50 < bs.km(a, b) < 62, bs.km(a, b))
finally:
    shutil.rmtree(tmp, ignore_errors=True)

print()
if FAILED:
    print(f"⛔ {len(FAILED)} Test(s) fehlgeschlagen: {', '.join(FAILED)}")
    sys.exit(1)
print("✅ Alle Tests der statischen Seiten bestanden")
