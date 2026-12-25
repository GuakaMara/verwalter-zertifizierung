#!/usr/bin/env python3
"""
Statische Seiten aus den Scraper-Daten
======================================

Erzeugt aus data/ihk_exam_dates.json, der Registry und dem Bundle:

  index.html           Vorab-Ansicht der Startseite innerhalb von <div id="root">
                       (zwischen den Markern STATISCH:ANFANG und STATISCH:ENDE).
                       Suchmaschinen und KI-Suchdienste, die kein JavaScript
                       ausführen, lesen damit echte Termine. Im Browser ersetzt
                       die React-App den Block beim Start durch die volle Ansicht.
  termine/index.html   Übersicht aller Kammern
  termine/<id>.html    eine Seite je Kammer
  pruefung.html        der Ratgeber (Text in scripts/seite_ratgeber.py, Zahlen aus den Daten)
  sitemap.xml          mit lastmod (ändert sich nur, wenn sich der Inhalt ändert)

Bewusste Teilfreigabe: Im HTML stehen Kammer, Ort und schriftlicher Termin.
Mündlicher Termin, Anmeldeschluss und Gebühr werden auf den Kammerseiten per
JavaScript eingeblendet.

Die Vorab-Ansicht bildet Navigation, Kopf, Terminkarten, App-Bereich und Fuß der
React-App nach. Wer dort etwas ändert (assets/index-EXWOLlBA.js), muss es hier
nachziehen, sonst springt die Seite beim Start der App sichtbar um.

Braucht nur die Python-Standardbibliothek und läuft deshalb auch im News-Workflow.
"""

import hashlib
import html
import json
import math
import re
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import build_bundle as bb  # noqa: E402
import seite_ratgeber  # noqa: E402

SITE = "https://verwalter-zertifizierung.de"
APP_STORE = "https://apps.apple.com/app/id6759011975"
CSS_V = "1"   # hochzählen, wenn sich assets/seite.css zusammen mit dem Markup ändert

START = "<!--STATISCH:ANFANG (automatisch erzeugt von scripts/build_static.py, nicht von Hand ändern)-->"
END = "<!--STATISCH:ENDE-->"

WT_KURZ = ["Mo", "Di", "Mi", "Do", "Fr", "Sa", "So"]
WT = ["Montag", "Dienstag", "Mittwoch", "Donnerstag", "Freitag", "Samstag", "Sonntag"]
MON_KURZ = ["Jan", "Feb", "Mär", "Apr", "Mai", "Jun", "Jul", "Aug", "Sep", "Okt", "Nov", "Dez"]
MON = ["Januar", "Februar", "März", "April", "Mai", "Juni", "Juli", "August", "September", "Oktober", "November", "Dezember"]

# Farbverläufe der Bundesländer, wie in der App (b3 im Bundle)
LAND_FARBE = {
    "Baden-Württemberg": "linear-gradient(135deg,#1e4d2b,#2d7a4b)", "Bayern": "linear-gradient(135deg,#1c4e80,#48a0c8)",
    "Berlin": "linear-gradient(135deg,#b91c1c,#ef4444)", "Brandenburg": "linear-gradient(135deg,#b91c1c,#dc2626)",
    "Bremen": "linear-gradient(135deg,#dc2626,#f87171)", "Hamburg": "linear-gradient(135deg,#0f4c81,#1d7ec2)",
    "Hessen": "linear-gradient(135deg,#1e3a5f,#3b82f6)", "Mecklenburg-Vorpommern": "linear-gradient(135deg,#1d4ed8,#60a5fa)",
    "Niedersachsen": "linear-gradient(135deg,#b91c1c,#fbbf24)", "Nordrhein-Westfalen": "linear-gradient(135deg,#166534,#dc2626)",
    "Rheinland-Pfalz": "linear-gradient(135deg,#1e293b,#dc2626)", "Saarland": "linear-gradient(135deg,#1e293b,#3b82f6)",
    "Sachsen": "linear-gradient(135deg,#166534,#e5e7eb)", "Schleswig-Holstein": "linear-gradient(135deg,#1d4ed8,#ef4444)",
    "Thüringen": "linear-gradient(135deg,#1e293b,#dc2626)",
}
LAND_FARBE_STANDARD = "linear-gradient(135deg,#334155,#64748b)"

# Stadtfotos der Terminkacheln: acht gedeckte Farbtöne, je Stadt fest zugeordnet
# (data/stadtbilder.json). Das Foto liegt weichgezeichnet unter einem Farbschleier.
KACHEL_FARBEN = [(30, 96, 70), (146, 68, 46), (28, 78, 128), (20, 104, 116),
                 (92, 58, 128), (128, 44, 62), (58, 74, 96), (134, 98, 40)]
BUNDLE = "assets/index-EXWOLlBA.js"


def lade_stadtbilder(ziel=None):
    """Stadt -> (slug, Farbnummer), nur für Fotos, die es als Datei gibt."""
    basis = Path(ziel) if ziel else ROOT
    try:
        liste = json.loads((ROOT / "data" / "stadtbilder.json").read_text(encoding="utf-8"))
    except Exception:
        return {}
    return {e["city"]: (e["slug"], e["farbe"] % len(KACHEL_FARBEN)) for e in liste
            if (basis / "assets" / "staedte" / f"{e['slug']}.webp").exists()
            or (ROOT / "assets" / "staedte" / f"{e['slug']}.webp").exists()}


STADTBILDER = lade_stadtbilder()


def kachel_hintergrund(city, state):
    """CSS-Wert für background der Kachel; muss zu Kh() im Bundle passen."""
    if city not in STADTBILDER:
        return LAND_FARBE.get(state, LAND_FARBE_STANDARD)
    slug, nr = STADTBILDER[city]
    r, g, b = KACHEL_FARBEN[nr]
    dr, dg, db = (round(x * 0.62) for x in (r, g, b))
    return (f"linear-gradient(180deg,rgba({r},{g},{b},.44) 0%,rgba({r},{g},{b},.54) 45%,rgba({dr},{dg},{db},.88) 100%),"
            f"url(/assets/staedte/{slug}.webp) center/cover no-repeat,rgb({dr},{dg},{db})")


def kachel_js():
    """Dieselbe Zuordnung als JavaScript für das Bundle (steht direkt vor function z3)."""
    daten = json.dumps({c: [sl, nr] for c, (sl, nr) in sorted(STADTBILDER.items())}, ensure_ascii=False, separators=(",", ":"))
    farben = json.dumps([list(f) for f in KACHEL_FARBEN], separators=(",", ":"))
    return ("const SB=" + daten + ",SF=" + farben + ";function Kh(c){const e=SB[c];if(!e)return null;"
            "const f=SF[e[1]],r=f[0],g=f[1],b=f[2],k=x=>Math.round(x*.62),p=r+\",\"+g+\",\"+b,q=k(r)+\",\"+k(g)+\",\"+k(b);"
            "return\"linear-gradient(180deg,rgba(\"+p+\",.44) 0%,rgba(\"+p+\",.54) 45%,rgba(\"+q+\",.88) 100%),"
            "url(/assets/staedte/\"+e[0]+\".webp) center/cover no-repeat,rgb(\"+q+\")\"}")


def setze_kacheln_bundle(ziel):
    """Trägt Zuordnung und Farben ins Bundle ein. Ändert nur etwas, wenn sich die Liste geändert hat."""
    pfad = Path(ziel) / BUNDLE
    if not pfad.exists():
        return False
    js = pfad.read_text(encoding="utf-8")
    neu = kachel_js()
    alt = re.search(r"const SB=\{.*?\}function z3\(", js, re.S)
    if alt:
        js2 = js[:alt.start()] + neu + "function z3(" + js[alt.end():]
    else:
        js2 = js.replace("function z3(", neu + "function z3(", 1)
    alt_q = 'const q=b3[j]||"linear-gradient(135deg,#334155,#64748b)";'
    neu_q = 'const q=Kh(H)||b3[j]||"linear-gradient(135deg,#334155,#64748b)";'
    if alt_q in js2:
        js2 = js2.replace(alt_q, neu_q, 1)
    if neu_q not in js2:
        raise RuntimeError("Bundle: Kachel-Funktion z3 nicht gefunden")
    return schreibe(pfad, js2)

# Offizielle Namen, wo die Registry den Kurznamen führt
NAME_KORREKTUR = {"ihk-stade": "IHK Elbe-Weser"}
# Ortsangabe in Klammern, wo die Stadt schon Klammern enthält
ORT_KURZ = {"Frankfurt (Oder)": "Frankfurt/Oder", "Halle (Saale)": "Halle"}

# lastmod für Seiten, die es schon vor dieser Datei gab
LASTMOD_START = {
    "/impressum.html": "2026-03-01", "/datenschutz.html": "2026-03-01",
    "/nutzungsbedingungen.html": "2026-03-01", "/support.html": "2026-03-01",
}
# Feste Seiten in der Sitemap: (Pfad, Datei, Priorität)
FESTE_SEITEN = [
    ("/pruefung.html", "pruefung.html", "0.8"),
    ("/pruefungsfragen.html", "pruefungsfragen.html", "0.8"),
    ("/app.html", "app.html", "0.7"),
    ("/impressum.html", "impressum.html", "0.2"),
    ("/datenschutz.html", "datenschutz.html", "0.2"),
    ("/nutzungsbedingungen.html", "nutzungsbedingungen.html", "0.2"),
    ("/support.html", "support.html", "0.2"),
]


def esc(s):
    return html.escape(str(s), quote=True)


def d(s):
    """'DD.MM.YYYY' → date oder None."""
    try:
        return datetime.strptime(s, "%d.%m.%Y").date()
    except (ValueError, TypeError):
        return None


def kurz(x):       # wie Q1 in der App: "Mi, 20. Jan 2027"
    return f"{WT_KURZ[x.weekday()]}, {x.day}. {MON_KURZ[x.month - 1]} {x.year}"


def lang(x):       # "Mittwoch, 20. Januar 2027"
    return f"{WT[x.weekday()]}, {x.day}. {MON[x.month - 1]} {x.year}"


def mittel(x):     # "20. Januar 2027"
    return f"{x.day}. {MON[x.month - 1]} {x.year}"


def zeit(x, text):
    return f'<time datetime="{x.isoformat()}">{esc(text)}</time>'


def eur(v):
    if v is None:
        return ""
    # geschütztes Leerzeichen, damit Betrag und Eurozeichen nicht getrennt umbrechen
    return f"{int(v)}\u00a0€" if float(v).is_integer() else f"{v:.2f}\u00a0€".replace(".", ",")


def km(a, b):
    """Luftlinie zwischen zwei Kammersitzen in Kilometern."""
    la1, lo1, la2, lo2 = map(math.radians, (a["lat"], a["lon"], b["lat"], b["lon"]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def km_text(v):
    v = int(round(v / 5.0) * 5) if v >= 20 else max(1, int(round(v)))
    return f"rund {v} km"


def anker(land):
    return (land.lower().replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss").replace(" ", "-"))


# ───────────────────────── Daten ─────────────────────────

def lade(heute=None):
    heute = heute or date.today()
    registry = json.loads((ROOT / "data" / "ihk_registry_de.json").read_text(encoding="utf-8"))
    exam = json.loads((ROOT / "data" / "ihk_exam_dates.json").read_text(encoding="utf-8"))
    fee_log = {}
    eintraege = bb.build_entries(exam, registry, fee_log=fee_log)
    for e in eintraege:
        e["_d"] = d(e["schr"])
    kommend = [e for e in eintraege if e["_d"] and e["_d"] > heute]   # wie die App: heute zählt nicht mehr
    reg = {r["id"]: r for r in registry}

    eigene = {}
    for e in kommend:
        if not e.get("via"):
            eigene.setdefault(e["_ihk_id"], []).append(e)
    mit_terminen = set(eigene)

    kammern = {}
    for r in registry:
        kid = r["id"]
        short = bb.DISPLAY_NAMES.get(kid, r["name"])
        name = NAME_KORREKTUR.get(kid, r["name"])
        kurzname = name if short.startswith("HK ") else short          # für Fließtext: "Handelskammer Hamburg"
        ort = ORT_KURZ.get(r["city"], r["city"])
        erstes_wort = re.split(r"[ \-/(]", ort)[0]
        titel = kurzname if erstes_wort.lower() in kurzname.lower() else f"{kurzname} ({ort})"
        ziel = None
        if r.get("availability") == "refers_to":
            ziel = bb.resolve_referral(kid, reg, mit_terminen)
        fee = (fee_log.get(kid) or {})
        kammern[kid] = {
            "id": kid, "short": short, "name": name, "kurz": kurzname, "titel": titel,
            "city": r["city"], "state": r["state"], "lat": r["lat"], "lon": r["lon"],
            "avail": r.get("availability", "online"), "url": r.get("url") or "",
            "termine": eigene.get(kid, []), "ziel": ziel,
            "fee": fee.get("fee"), "fee_src": fee.get("source"), "fee_note": fee.get("note", ""),
            "pfad": f"/termine/{kid}.html",
        }
    try:
        stand = json.loads((ROOT / "data" / "meta.json").read_text(encoding="utf-8")).get("last_update") or ""
    except Exception:
        stand = ""
    return {"kammern": kammern, "eintraege": eintraege, "kommend": kommend, "stand": stand, "heute": heute}


def naechste_kammern(k, kammern, n=4):
    """Die n nächstgelegenen Kammern mit kommenden Terminen."""
    kand = [o for o in kammern.values() if o["termine"] and o["id"] != k["id"]]
    kand.sort(key=lambda o: km(k, o))
    return [(o, km(k, o)) for o in kand[:n]]


def lade_news(n=5):
    """Die neuesten Artikel aus dem Bundle (const gu=[…]). Leere Liste, wenn das Format nicht passt."""
    try:
        js = (ROOT / "assets" / "index-EXWOLlBA.js").read_text(encoding="utf-8")
        m = re.search(r"const gu=\[(.*?)\];", js, re.DOTALL)
        s = r'"((?:[^"\\]|\\.)*)"'
        pat = re.compile(r"\{date:" + s + ",title:" + s + ",summary:" + s + ",tag:" + s + r',color:"([^"]*)",bg:"([^"]*)"(?:,image:"([^"]*)")?')
        out = []
        for dt, title, summary, tag, color, bg, image in pat.findall(m.group(1))[:n]:
            un = lambda x: json.loads('"' + x.replace("\\`", "`").replace("\\$", "$") + '"')
            if not re.fullmatch(r"#[0-9a-fA-F]{3,8}", color) or not re.fullmatch(r"#[0-9a-fA-F]{3,8}", bg):
                continue
            if image and not re.fullmatch(r"[\w./\-]+", image):
                image = ""
            out.append({"date": un(dt), "title": un(title), "summary": un(summary), "tag": un(tag), "color": color, "bg": bg, "image": image})
        return out
    except Exception as e:
        print(f"   ⚠️  News für die Vorab-Ansicht nicht lesbar: {str(e)[:100]}")
        return []


# ───────────────────────── Bausteine der Unterseiten ─────────────────────────

def kopf_html(titel, beschreibung, pfad, extra=""):
    return f"""<!DOCTYPE html>
<html lang="de">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{esc(titel)}</title>
<meta name="description" content="{esc(beschreibung)}">
<link rel="canonical" href="{SITE}{pfad}">
<meta name="robots" content="index, follow">
<meta property="og:title" content="{esc(titel)}">
<meta property="og:description" content="{esc(beschreibung)}">
<meta property="og:type" content="website">
<meta property="og:url" content="{SITE}{pfad}">
<meta property="og:locale" content="de_DE">
<link rel="icon" href="/favicon.ico" sizes="48x48">
<link rel="icon" type="image/png" sizes="192x192" href="/assets/favicon-192.png">
<link rel="apple-touch-icon" href="/assets/apple-touch-icon.png">
<link rel="preload" href="/assets/fonts/source-sans-3-400.woff2" as="font" type="font/woff2" crossorigin>
<link rel="preload" href="/assets/fonts/playfair-display-700.woff2" as="font" type="font/woff2" crossorigin>
<link rel="preload" href="/assets/fonts/source-sans-3-700.woff2" as="font" type="font/woff2" crossorigin>
<link rel="preload" href="/assets/fonts/source-sans-3-600.woff2" as="font" type="font/woff2" crossorigin>
<link rel="stylesheet" href="/assets/seite.css?v={CSS_V}">
{extra}</head>
<body>
"""


def nav_html(aktiv="termine"):
    def a(key, href, voll, kurz_, extra=""):
        cls = "nav-btn" + (" active" if key == aktiv else "") + extra
        return f'<a class="{cls}" href="{href}"><span class="nav-label-full">{voll}</span><span class="nav-label-short">{kurz_}</span></a>'
    return ('<nav><div class="nav-inner"><a href="/" class="nav-logo">verwalter-zertifizierung.de</a><div class="nav-links">'
            + a("news", "/#news", "Aktuelles", "News")
            + a("termine", "/#termine", "Prüfungstermine", "Termine")
            + a("ratgeber", "/pruefung.html", "Ratgeber", "Ratgeber")
            + a("app", "/app.html", "Prüfungstrainer", "App", " nav-app")
            + "</div></div></nav>\n")


def fuss_html():
    return f"""<footer>
<div class="footer-grid">
<div class="footer-col"><div class="footer-col-title">verwalter-zertifizierung.de</div><p>Alle IHK-Prüfungstermine für die Zertifizierung zum WEG-Verwalter nach § 26a WEG. Keine offizielle IHK-Seite.</p></div>
<div class="footer-col"><div class="footer-col-title">Inhalte</div><a href="/termine/">Termine nach IHK</a><a href="/pruefung.html">Prüfungsratgeber</a><a href="/pruefungsfragen.html">Kostenlose Prüfungsfragen</a><a href="/app.html">Prüfungstrainer-App</a></div>
<div class="footer-col"><div class="footer-col-title">Rechtliches</div><a href="/impressum.html">Impressum</a><a href="/datenschutz.html">Datenschutz</a><a href="/nutzungsbedingungen.html">Nutzungsbedingungen</a><a href="/bildnachweise.html">Bildnachweise</a><a href="/support.html">Support</a></div>
<div class="footer-col"><div class="footer-col-title">App</div><a href="{APP_STORE}" rel="noopener">iOS: Im App Store</a><span>Android: in Planung</span></div>
</div>
<div class="footer-bottom"><span>© 2026 Krähenweg Ventures · Heidelberg · <a href="/nutzungsbedingungen.html">Datenbankschutz gem. §§ 87a ff. UrhG</a></span><span>Alle Angaben ohne Gewähr.</span></div>
</footer>
</body>
</html>
"""


def app_html():
    return f"""<section class="app" aria-labelledby="app-titel">
<div class="app-kopf"><img src="/assets/app/icon-192.webp" alt="" width="56" height="56" loading="lazy"><div><div class="app-label">Zur Vorbereitung</div><h2 id="app-titel">WEG Verwalter Prüfungstrainer</h2></div></div>
<p>Die App für iPhone und iPad enthält über 850 Übungsfragen im Format der IHK-Prüfung, eine Simulation mit 50 Fragen in 90 Minuten und zu jeder Antwort eine Erklärung. 10 Fragen täglich sind kostenlos.</p>
<div class="aktionen"><a class="knopf hell" href="/app.html">App ansehen</a><a href="/pruefungsfragen.html">20 Prüfungsfragen gleich hier testen</a><a href="{APP_STORE}" rel="noopener">Im App Store laden</a></div>
</section>
"""


def pruefung_kurz_html():
    return """<section class="karte">
<h2>Die Prüfung in Kürze</h2>
<dl class="kurz">
<div><dt>Schriftlicher Teil</dt><dd>90 Minuten, 50 Fragen zum Ankreuzen aus vier Themenbereichen</dd></div>
<div><dt>Mündlicher Teil</dt><dd>Prüfungsgespräch, mindestens 15 Minuten je Person, bis zu fünf Prüflinge gemeinsam</dd></div>
<div><dt>Bestanden</dt><dd>mit mindestens 50 Prozent der Punkte in jedem Themenbereich und im mündlichen Teil</dd></div>
<div><dt>Wiederholung</dt><dd>beliebig oft möglich</dd></div>
</dl>
<p>Die Prüfung kann bei jeder IHK abgelegt werden, die sie anbietet. Der Wohnort oder Firmensitz spielt keine Rolle. <a href="/pruefung.html">Ablauf, Themen und Kosten im Ratgeber</a></p>
</section>
"""


def krume_json(k_titel):
    items = [("Startseite", SITE + "/"), ("Prüfungstermine nach IHK", SITE + "/termine/")]
    el = [{"@type": "ListItem", "position": i + 1, "name": n, "item": u} for i, (n, u) in enumerate(items)]
    if k_titel:
        el.append({"@type": "ListItem", "position": len(el) + 1, "name": k_titel})
    return ('<script type="application/ld+json">'
            + json.dumps({"@context": "https://schema.org", "@type": "BreadcrumbList", "itemListElement": el}, ensure_ascii=False)
            + "</script>\n")


DETAIL_JS = """<script>
(function(){try{
var d=JSON.parse(document.getElementById("td").textContent);
function el(n,t,c){var e=document.createElement(n);if(t)e.textContent=t;if(c)e.className=c;return e}
function tage(s){var p=s.split(".");return Math.ceil((new Date(+p[2],+p[1]-1,+p[0])-new Date())/864e5)}
function zeile(f,l,w,c){var x=el("div",null,c);x.appendChild(el("dt",l));x.appendChild(el("dd",w));f.appendChild(x)}
var f=document.getElementById("fakten"),t=d.t[0]||{};
if(f){
if(t.m)zeile(f,"Mündliche Prüfung",t.m);
if(t.f){var n=tage(t.f);zeile(f,"Anmeldeschluss",t.f+(n<0?" (abgelaufen)":n<1?" (heute)":n<=14?" (noch "+n+(n===1?" Tag)":" Tage)"):""),n>=0&&n<=14?"knapp":"")}
if(d.g)zeile(f,"Gebühr für die Gesamtprüfung",d.g);
if(f.children.length)f.hidden=false}
var tb=document.getElementById("tt");
if(tb){var hr=tb.tHead.rows[0];hr.appendChild(el("th","Mündliche Prüfung"));hr.appendChild(el("th","Anmeldeschluss"));
[].forEach.call(tb.tBodies[0].rows,function(r,i){var x=d.t[i+d.o]||{};[["Mündlich",x.m],["Anmeldeschluss",x.f]].forEach(function(c){var td=el("td",c[1]||"siehe IHK");td.setAttribute("data-l",c[0]);r.appendChild(td)})})}
var q=document.getElementById("gq");if(q&&d.gq){q.textContent=d.gq;q.hidden=false}
}catch(e){}})();
</script>
"""


def detail_daten(termine, k_gebuehr, offset):
    """JSON für die per JavaScript eingeblendeten Angaben."""
    t = [{"m": e.get("mdl") or "", "f": e.get("frist") or ""} for e in termine]
    g = eur(k_gebuehr["fee"]) if k_gebuehr and k_gebuehr.get("fee") is not None else ""
    gq = ""
    if g:
        src = k_gebuehr.get("fee_src")
        note = k_gebuehr.get("fee_note", "")
        m = re.search(r"(\d{2}\.\d{2}\.\d{4})", note)
        wann = m.group(1) if m else ""
        if src in ("portal", "portal_verborgen"):
            gq = f"Gebühr laut Anmeldeportal der Kammer, abgerufen am {wann}." if wann else "Gebühr laut Anmeldeportal der Kammer."
        else:
            gq = f"Gebühr laut Kammer, geprüft am {wann}." if wann else "Gebühr laut Kammer."
    payload = json.dumps({"t": t, "o": offset, "g": g, "gq": gq}, ensure_ascii=False).replace("</", "<\\/")
    return f'<script type="application/json" id="td">{payload}</script>\n'


def termin_tabelle(termine, ort_spalte=None):
    """Tabelle mit den schriftlichen Terminen. Weitere Spalten ergänzt das JavaScript."""
    rows = []
    for e in termine:
        zusatz = f"<small>{esc(ort_spalte)}</small>" if ort_spalte else ""
        rows.append(f'<tr><td>{zeit(e["_d"], lang(e["_d"]))}{zusatz}</td></tr>')
    return ('<table class="termine" id="tt"><thead><tr><th>Schriftliche Prüfung</th></tr></thead><tbody>\n'
            + "\n".join(rows) + "\n</tbody></table>\n")


def reihen_html(nah):
    li = []
    for o, dist in nah:
        e = o["termine"][0]
        li.append(f'<li><span><a href="{o["pfad"]}">{esc(o["titel"])}</a><span class="neben">{esc(o["city"])}, {km_text(dist)} Luftlinie</span></span>'
                  f'<span class="wann">nächster Termin <b>{zeit(e["_d"], mittel(e["_d"]))}</b></span></li>')
    return '<ul class="reihen">\n' + "\n".join(li) + "\n</ul>\n"


def nachbarn_html(k, kammern, ueberschrift, n=4):
    nah = naechste_kammern(k, kammern, n=n)
    if not nah:
        return ""
    return (f'<section class="karte">\n<h2>{esc(ueberschrift)}</h2>\n' + reihen_html(nah)
            + '<p class="leise" style="margin-top:14px"><a href="/termine/">Alle Kammern und Termine ansehen</a></p>\n</section>\n')


def umgebung(k, kammern, n=5):
    """Prüfende Kammern in der Nähe. Die hinterlegte Zielkammer ist immer dabei."""
    nah = naechste_kammern(k, kammern, n=n)
    if k["ziel"] and all(o["id"] != k["ziel"] for o, _ in nah):
        z = kammern[k["ziel"]]
        nah = sorted(nah[:n - 1] + [(z, km(k, z))], key=lambda x: x[1])
    return nah


def bester_termin(nah, heute):
    """Frühester Termin in der Nähe, dessen Anmeldeschluss noch nicht vorbei ist: (datum, km, kammer, termin)."""
    # "In der Nähe" heißt bis rund 100 km. Liegt keine Kammer so nah, zählt nur die nächstgelegene.
    nahe = [(o, dist) for o, dist in nah if dist <= 100] or nah[:1]
    kand = []
    for o, dist in nahe:
        for e in o["termine"]:
            frist = d(e.get("frist"))
            if frist is None or frist >= heute:
                kand.append((e["_d"], dist, o, e))
                break
    if not kand:
        kand = [(o["termine"][0]["_d"], dist, o, o["termine"][0]) for o, dist in nahe]
    return min(kand, key=lambda x: (x[0], x[1]))


# ───────────────────────── Kammerseite ─────────────────────────

def kammer_seite(k, daten):
    kammern, stand = daten["kammern"], daten["stand"]
    kn = k["kurz"]
    offiziell = f" Offiziell heißt die Kammer {esc(k['name'])}." if k["name"] != kn else ""
    stand_satz = f"Stand der Daten: {esc(stand)}. " if stand else ""
    ohne_gewaehr = f'<p class="leise">{stand_satz}Alle Angaben ohne Gewähr. Verbindlich sind die Angaben der Kammer.</p>\n'
    noscript = '<noscript><p class="leise">Mündlicher Termin, Anmeldeschluss und Prüfungsgebühr werden mit JavaScript eingeblendet.</p></noscript>\n'

    def ihk_knopf(text):
        return f'<a class="knopf" href="{esc(k["url"])}" rel="noopener">{text}</a>'
    teile, skripte = [], ""

    if k["termine"]:
        t = k["termine"]
        erster = t[0]["_d"]
        jahre = sorted({e["_d"].year for e in t})
        jahr_text = str(jahre[0]) if len(jahre) == 1 else f"{jahre[0]}/{str(jahre[-1])[2:]}"
        titel = f"{k['titel']}: Prüfungstermine Zertifizierter Verwalter {jahr_text}"
        n = len(t)
        anzahl = "ein Termin" if n == 1 else f"{n} Termine"
        beschr = (f"Nächster Prüfungstermin der {kn} zum Zertifizierten Verwalter nach § 26a WEG: {mittel(erster)}. "
                  f"{'Der Termin' if n == 1 else f'Alle {n} Termine'} mit Anmeldeschluss und Prüfungsgebühr.")
        untertitel = f"Sachkundeprüfung zum Zertifizierten Verwalter nach § 26a WEG. Prüfungsort {esc(k['city'])}."
        inhalt = (f'<section class="karte">\n<h2>Termine der {esc(kn)}</h2>\n'
                  f'<div class="naechster"><div class="naechster-label">Nächster Termin, schriftliche Prüfung</div>'
                  f'<div class="naechster-datum">{zeit(erster, lang(erster))}</div>'
                  f'<div class="naechster-ort">{esc(kn)}, {esc(k["city"])}</div>'
                  f'<dl class="fakten" id="fakten" hidden></dl></div>\n')
        if n > 1:
            inhalt += f"<h3>Weitere Termine</h3>\n" + termin_tabelle(t[1:])
        inhalt += (f"<p>Die {esc(kn)} hat derzeit {anzahl} für die Prüfung zum Zertifizierten Verwalter veröffentlicht. "
                   f"Zur Prüfung gehören ein schriftlicher und ein mündlicher Teil.{offiziell}</p>\n")
        inhalt += noscript
        if k["url"]:
            inhalt += '<div class="aktionen">' + ihk_knopf(f"Zur Anmeldung bei der {esc(kn)}") + "</div>\n"
        inhalt += f'<p class="leise" id="gq" hidden></p>\n' + ohne_gewaehr + "</section>\n"
        teile.append(inhalt)
        skripte = detail_daten(t, k, 1) + DETAIL_JS

    else:
        # Kammer ohne eigene Termine: zeigen, wo und wann in der Nähe geprüft wird
        nah = umgebung(k, kammern)
        ziel = kammern[k["ziel"]] if k["ziel"] else None
        if k["avail"] in ("online", "online_js", "pdf"):
            titel = f"{k['titel']}: Prüfung Zertifizierter Verwalter, aktuell keine Termine"
            h2 = "Aktuell keine Termine"
            kern = (f"Die {esc(kn)} bietet die Prüfung zum Zertifizierten Verwalter an, hat aktuell aber keine kommenden Termine veröffentlicht.{offiziell} "
                    "Wir sehen zweimal im Monat auf der Seite der Kammer nach. Neue Termine erscheinen dann hier.")
            beschr = f"Die {kn} hat aktuell keine kommenden Prüfungstermine zum Zertifizierten Verwalter veröffentlicht."
            untertitel = "Aktuell sind keine kommenden Termine veröffentlicht. Unten stehen die nächsten Termine in der Nähe."
            link_text = f"Zur Prüfungsseite der {esc(kn)}"
        elif ziel:
            titel = f"{k['titel']}: Zertifizierter Verwalter, Prüfungstermine in der Nähe"
            h2 = f"Die {esc(kn)} prüft nicht selbst"
            kern = (f"Die {esc(kn)} führt die Prüfung zum Zertifizierten Verwalter nicht selbst durch.{offiziell} "
                    f'Als prüfende Kammer ist hier die <a href="{ziel["pfad"]}">{esc(ziel["kurz"])}</a> in {esc(ziel["city"])} hinterlegt. '
                    "Ablegen kannst du die Prüfung aber bei jeder IHK, die sie anbietet.")
            beschr = f"Die {kn} führt die Prüfung zum Zertifizierten Verwalter nicht selbst durch."
            untertitel = f"Die {esc(kn)} prüft nicht selbst. Unten stehen die nächsten Termine in der Nähe."
            link_text = f"Hinweise der {esc(kn)}"
        elif k["avail"] in ("not_offered", "refers_to"):
            titel = f"{k['titel']}: Zertifizierter Verwalter, Prüfungstermine in der Nähe"
            h2 = f"Keine Prüfung bei der {esc(kn)}"
            kern = (f"Bei der {esc(kn)} wird die Prüfung zum Zertifizierten Verwalter nach unserem Stand nicht angeboten.{offiziell} "
                    "Ablegen kannst du sie bei jeder IHK, die sie anbietet. Der Wohnort oder Firmensitz spielt dafür keine Rolle.")
            beschr = f"Bei der {kn} wird die Prüfung zum Zertifizierten Verwalter nicht angeboten."
            untertitel = f"Die {esc(kn)} prüft nach unserem Stand nicht selbst. Unten stehen die nächsten Termine in der Nähe."
            link_text = f"Zur Website der {esc(kn)}"
        else:   # on_request
            titel = f"{k['titel']}: Prüfung Zertifizierter Verwalter, keine veröffentlichten Termine"
            h2 = "Keine veröffentlichten Termine"
            kern = (f"Für die {esc(kn)} liegen uns keine veröffentlichten Prüfungstermine vor.{offiziell} "
                    "Ob und wann die Kammer prüft, erfährst du direkt bei ihr. Ablegen kannst du die Prüfung bei jeder IHK, die sie anbietet.")
            beschr = f"Für die {kn} sind keine Prüfungstermine zum Zertifizierten Verwalter veröffentlicht."
            untertitel = "Für diese Kammer sind keine Termine veröffentlicht. Unten stehen die nächsten Termine in der Nähe."
            link_text = f"Zur Seite der {esc(kn)}"

        inhalt = f'<section class="karte">\n<h2>{h2}</h2>\n<p>{kern}</p>\n'
        aktionen = ""
        if nah:
            _, dist, o, e = bester_termin(nah, daten["heute"])
            beschr += f" Nächster Termin in der Nähe: {mittel(e['_d'])} bei der {o['kurz']} in {o['city']}, {km_text(dist)} entfernt."
            inhalt += (f'<div class="naechster"><div class="naechster-label">Nächster Termin in der Nähe, schriftliche Prüfung</div>'
                       f'<div class="naechster-datum">{zeit(e["_d"], lang(e["_d"]))}</div>'
                       f'<div class="naechster-ort"><a href="{o["pfad"]}">{esc(o["titel"])}</a>, {km_text(dist)} Luftlinie von {esc(k["city"])}</div>'
                       f'<dl class="fakten" id="fakten" hidden></dl></div>\n')
            inhalt += "<h3>Prüfende Kammern in der Nähe</h3>\n" + reihen_html(nah) + noscript
            aktionen += f'<a class="knopf" href="{o["pfad"]}">Alle Termine der {esc(o["kurz"])}</a>'
            skripte = detail_daten([e], o, 0) + DETAIL_JS
        if k["url"]:
            aktionen += f'<a href="{esc(k["url"])}" rel="noopener">{link_text}</a>'
        aktionen += '<a href="/termine/">Alle Kammern ansehen</a>'
        inhalt += f'<div class="aktionen">{aktionen}</div>\n<p class="leise" id="gq" hidden></p>\n' + ohne_gewaehr + "</section>\n"
        teile.append(inhalt)

    if k["termine"]:
        teile.append(nachbarn_html(k, kammern, "Weitere Kammern in der Nähe"))
    teile.append(pruefung_kurz_html())
    teile.append(app_html())

    krume = (f'<div class="krume"><a href="/">Startseite</a><b aria-hidden="true">/</b><a href="/termine/">Termine nach IHK</a>'
             f'<b aria-hidden="true">/</b><a href="/termine/#{anker(k["state"])}">{esc(k["state"])}</a></div>')
    return (kopf_html(titel, beschr, k["pfad"], krume_json(k["titel"]))
            + nav_html()
            + f'<header class="kopf"><div class="kopf-inner">{krume}<h1>Prüfungstermine<span>{esc(k["titel"])}</span></h1><p>{untertitel}</p></div></header>\n'
            + "<main>\n" + "".join(teile) + "</main>\n"
            + skripte + fuss_html())


# ───────────────────────── Übersicht ─────────────────────────

def status_text(k, kammern):
    if k["termine"]:
        e = k["termine"][0]
        n = len(k["termine"])
        mehr = "" if n == 1 else f", {n} Termine"
        return f'nächster Termin <b>{zeit(e["_d"], mittel(e["_d"]))}</b>{mehr}'
    if k["ziel"]:
        z = kammern[k["ziel"]]
        return f'prüft nicht selbst, Termine bei der <a href="{z["pfad"]}">{esc(z["kurz"])}</a>'
    if k["avail"] in ("online", "online_js", "pdf"):
        return "aktuell keine Termine veröffentlicht"
    if k["avail"] == "on_request":
        return "keine Termine veröffentlicht"
    return "bietet die Prüfung nicht an"


def uebersicht_seite(daten):
    kammern, stand = daten["kammern"], daten["stand"]
    alle = sorted(kammern.values(), key=lambda k: (k["state"], re.sub(r"^(S?IHK|Handelskammer)( zu| für)? ", "", k["titel"]).lower()))
    laender = sorted({k["state"] for k in alle})
    pruefend = [k for k in alle if k["termine"]]
    eigene = sorted((e for k in pruefend for e in k["termine"]), key=lambda e: (e["_d"], e["ihk"]))
    n_t, n_k = len(eigene), len(pruefend)

    titel = "Prüfungstermine Zertifizierter Verwalter: alle IHKs im Überblick"
    beschr = (f"{n_t} kommende Prüfungstermine zum Zertifizierten Verwalter nach § 26a WEG bei {n_k} Kammern. "
              f"Alle {len(alle)} IHKs nach Bundesland: wer prüft, wann der nächste Termin ist und wohin die übrigen verweisen.")
    stand_satz = f" Stand der Daten: {esc(stand)}." if stand else ""

    teile = ['<div class="sprung" aria-label="Bundesländer">'
             + "".join(f'<a href="#{anker(l)}">{esc(l)}</a>' for l in laender)
             + '<a href="#alle-termine">Alle Termine nach Datum</a></div>\n']
    for land in laender:
        li = []
        for k in (x for x in alle if x["state"] == land):
            li.append(f'<li><span><a href="{k["pfad"]}">{esc(k["titel"])}</a></span><span class="wann">{status_text(k, kammern)}</span></li>')
        teile.append(f'<section class="karte" id="{anker(land)}">\n<h2>{esc(land)}</h2>\n<ul class="reihen">\n' + "\n".join(li) + "\n</ul>\n</section>\n")

    monate = {}
    for e in eigene:
        monate.setdefault((e["_d"].year, e["_d"].month), []).append(e)
    chrono = ""
    for (jahr, mon), es in sorted(monate.items()):
        chrono += f"<h3>{MON[mon - 1]} {jahr}</h3>\n<ul class=\"chrono\">\n"
        for e in es:
            k = kammern[e["_ihk_id"]]
            tag = f"{WT_KURZ[e['_d'].weekday()]}, {e['_d'].day:02d}.{e['_d'].month:02d}."
            chrono += f'<li>{zeit(e["_d"], tag)} <a href="{k["pfad"]}">{esc(k["titel"])}</a></li>\n'
        chrono += "</ul>\n"
    teile.append(f'<section class="karte" id="alle-termine">\n<h2>Alle Termine nach Datum</h2>\n'
                 f"<p>Schriftliche Prüfungstermine der Kammern, die selbst prüfen. Mündlicher Termin, Anmeldeschluss und Gebühr stehen auf der Seite der jeweiligen Kammer.</p>\n"
                 + chrono + f'<p class="leise">{stand_satz.strip()} Alle Angaben ohne Gewähr. Verbindlich sind die Angaben der Kammern.</p>\n</section>\n')
    teile.append(pruefung_kurz_html())
    teile.append(app_html())

    krume = '<div class="krume"><a href="/">Startseite</a><b aria-hidden="true">/</b>Termine nach IHK</div>'
    untertitel = (f"{n_t} kommende Termine bei {n_k} Kammern. Alle {len(alle)} Industrie- und Handelskammern nach Bundesland: "
                  "wer selbst prüft, wann der nächste Termin ist und wohin die übrigen verweisen.")
    return (kopf_html(titel, beschr, "/termine/", krume_json(None))
            + nav_html()
            + f'<header class="kopf"><div class="kopf-inner">{krume}<h1>Zertifizierter Verwalter<span>Prüfungstermine nach IHK</span></h1><p>{untertitel}</p></div></header>\n'
            + "<main>\n" + "".join(teile) + "</main>\n" + fuss_html())


# ───────────────────────── Vorab-Ansicht der Startseite ─────────────────────────

PIN = ('<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="rgba(255,255,255,0.9)" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">'
       '<path d="M21 10c0 7-9 13-9 13s-9-6-9-13a9 9 0 0 1 18 0z"></path><circle cx="12" cy="10" r="3"></circle></svg>')
PFEIL = ('<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round">'
         '<polyline points="6 9 12 15 18 9"></polyline></svg>')
SERIF = "font-family:'Playfair Display',serif"
BTN = "background:none;border:none;color:#475569;cursor:pointer;border-radius:6px;font-family:inherit;font-weight:500;text-decoration:none"


def gruppiere(kommend):
    """Eine Karte je Prüfung, genau wie die App (dort: qe). Kammern, die auf eine andere Kammer verweisen,
    bekommen keine eigene Karte mehr, sondern stehen auf der Karte der prüfenden Kammer (Schlüssel "auch")."""
    gruppen, nach_schluessel = [], {}

    def neu():
        g = {"m": None, "a": []}
        gruppen.append(g)
        return g

    for e in kommend:
        k = (e["schr"], e.get("via") or e["ihk"])
        g = nach_schluessel.get(k)
        if e.get("via"):
            if g is None:
                g = nach_schluessel[k] = neu()
            g["a"].append(e)
        else:
            if g is None or g["m"] is not None:      # zweiter eigener Termin am selben Tag: eigene Karte
                g = neu()
                nach_schluessel.setdefault(k, g)
            g["m"] = e
    karten = []
    for g in gruppen:
        m = g["m"] or g["a"][0]
        karten.append(dict(m, auch=sorted(g["a"] if g["m"] else g["a"][1:], key=lambda a: a["ihk"])))   # Reihenfolge wie in der App
    karten.sort(key=lambda e: e["_d"])               # stabil, wie die Sortierung der App
    return karten


def start_karte(e):
    farbe = kachel_hintergrund(e["city"], e["state"])
    via = (f'<div style="font-size:12px;color:#b45309;margin-top:2px;font-weight:600">Prüfung findet bei der {esc(e["via"])} statt</div>'
           if e.get("via") else "")
    # Kammern, die für diese Prüfung auf die prüfende Kammer verweisen (in der App: s.auch)
    auch = ""
    if e.get("auch"):
        namen = ", ".join(
            f'<a href="/termine/{a["_ihk_id"]}.html" style="color:inherit;text-decoration:underline;text-decoration-color:#b6c0cf;text-underline-offset:2px;white-space:nowrap">{esc(a["ihk"])}</a>'
            for a in e["auch"])
        auch = f'<div style="font-size:12px;color:#5f6e85;margin-top:6px;line-height:1.45">Auch Prüfungsort für: {namen}</div>'
    return (
        '<div style="background:#fff;border:1px solid #e5e7eb;border-radius:14px;margin-bottom:12px;overflow:hidden"><div style="display:flex">'
        f'<div style="width:72px;min-height:100px;background:{farbe};display:flex;flex-direction:column;align-items:center;justify-content:center;padding:8px 4px;flex-shrink:0">'
        f'<div style="width:36px;height:36px;background:rgba(255,255,255,0.15);border-radius:50%;display:flex;align-items:center;justify-content:center;margin-bottom:4px">{PIN}</div>'
        f'<span style="font-size:10px;color:rgba(255,255,255,0.9);text-align:center;line-height:1.15;font-weight:600">{esc(e["city"])}</span></div>'
        '<div style="flex:1;padding:14px 16px"><div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px"><div>'
        f'<div style="{SERIF};font-size:18px;font-weight:700;color:#0f2b4c">{zeit(e["_d"], kurz(e["_d"]))}</div>'
        f'<div style="font-weight:600;font-size:14px;color:#374151;margin-top:2px"><a href="/termine/{e["_ihk_id"]}.html" style="color:inherit">{esc(e["ihk"])}</a></div>'
        f'<div style="font-size:13px;color:#64748b">{esc(e["city"])}, {esc(e["state"])}</div>{via}</div></div>'
        + auch +
        # Platz für die Zeile mit mündlichem Termin und Frist, die die App nachlädt
        f'<div style="display:flex;margin-top:8px;font-size:13px;color:#94a3b8;align-items:center;min-height:17px"><span style="margin-left:auto">{PFEIL}</span></div>'
        '</div></div></div>')


def start_news(news):
    if not news:
        return ""
    out = ('<section id="news" aria-label="News und Aktuelles" style="background:#fff;border-bottom:1px solid #e5e7eb;scroll-margin-top:60px"><div style="max-width:920px;margin:0 auto;padding:32px 24px">'
           f'<h2 style="{SERIF};font-size:24px;font-weight:700;color:#0f172a;margin-bottom:20px">News &amp; Aktuelles</h2>')
    for a in news:
        bild = (f'<div style="width:100%;height:160px;background-image:url({esc(a["image"])});background-size:cover;background-position:center"></div>'
                if a["image"] else "")
        out += (f'<div style="background:{a["bg"]};border:1px solid {a["color"]}20;border-radius:14px;margin-bottom:12px;overflow:hidden">{bild}'
                '<div style="padding:16px 20px;display:flex;align-items:flex-start;gap:12px"><div style="flex:1">'
                f'<div style="display:flex;align-items:center;gap:8px;margin-bottom:8px"><span style="background:{a["color"]};color:#fff;padding:2px 8px;border-radius:4px;font-size:11px;font-weight:700">{esc(a["tag"])}</span>'
                f'<span style="font-size:12px;color:#5f6e85">{esc(a["date"])}</span></div>'
                f'<div style="{SERIF};font-size:16px;font-weight:700;color:#1e293b;line-height:1.3;margin-bottom:4px">{esc(a["title"])}</div>'
                f'<div style="font-size:14px;color:#475569;line-height:1.55">{esc(a["summary"])}</div></div>'
                f'<div style="color:#94a3b8;margin-top:4px;flex-shrink:0">{PFEIL}</div></div></div>')
    return (out + '<div style="text-align:center;padding-top:4px"><span style="font-size:14px;color:#2563eb;font-weight:500">Alle Artikel anzeigen →</span></div>'
            + "</div></section>")


def start_block(daten, news):
    """Der Inhalt von <div id="root"> ohne JavaScript, im Aufbau der React-App."""
    kommend, eintraege = daten["kommend"], daten["eintraege"]
    n_eigene = sum(1 for e in kommend if not e.get("via"))
    n_bezirke = len({e["ihk"] for e in kommend})          # wie die App: nur Bezirke mit kommendem Termin
    # wie die App: jede Prüfung einmal zählen, auch wenn sie bei mehreren verweisenden Kammern erscheint
    n_pruefungen = len({(e["schr"], e.get("via") or e["ihk"]) for e in kommend})
    laender = sorted({e["state"] for e in eintraege if e["state"]})

    def nav(href, voll, kurz_):
        return (f'<a class="nav-btn" href="{href}" style="{BTN}"><span class="nav-label-full">{voll}</span>'
                f'<span class="nav-label-short">{kurz_}</span></a>')

    karten = []
    for i, e in enumerate(gruppiere(kommend)[:10]):
        if i == 3:
            karten.append('<a href="/app.html" class="app-karte"><span class="app-karte-icon"></span><span class="app-karte-text">'
                          "<strong>Für die Vorbereitung: Prüfungstrainer-App</strong><span>Über 850 Übungsfragen im Prüfungsformat. 10 Fragen täglich kostenlos.</span></span>"
                          '<span class="app-karte-los">Ansehen</span></a>')
        karten.append(start_karte(e))
    wahl = "padding:8px 12px;border:1px solid #d1d5db;border-radius:8px;background:#fff;font-size:14px;font-family:inherit;cursor:pointer"
    fuss_a = "font-size:13px;color:#2563eb;padding:3px 0;line-height:18px"
    fuss_t = "font-weight:700;font-size:14px;color:#1e293b;margin-bottom:8px"
    fuss_sp = "display:flex;flex-direction:column;gap:0"

    return (
        "<div class=\"vorab\" style=\"font-family:'Source Sans 3','Segoe UI',sans-serif;background:#f8f8f6;color:#1e293b;min-height:100vh\">"
        "<style>*{margin:0;padding:0;box-sizing:border-box;}::selection{background:#dbeafe;}a{color:#2563eb;text-decoration:none;}a:hover{text-decoration:underline;}"
        ".nav-logo{display:block;}.nav-label-full{display:inline;}.nav-label-short{display:none;}.nav-btn{padding:6px 14px;font-size:14px;}"
        "@media(max-width:640px){.nav-logo{display:none !important;}}"
        "@media(max-width:400px){.nav-label-full{display:none;}.nav-label-short{display:inline;}.nav-btn{padding:4px 10px;font-size:13px;}}</style>"
        # Navigation
        '<nav style="position:sticky;top:0;z-index:100;background:rgba(255,255,255,0.95);backdrop-filter:blur(12px);border-bottom:1px solid #e5e7eb">'
        '<div style="max-width:920px;margin:0 auto;padding:0 24px;display:flex;align-items:center;height:52px;gap:24px">'
        f'<span class="nav-logo" style="{SERIF};font-weight:700;font-size:16px;color:#0f2b4c;white-space:nowrap">verwalter-zertifizierung.de</span>'
        '<div style="display:flex;gap:4px;margin-left:auto">'
        + nav("#news", "Aktuelles", "News") + nav("#termine", "Prüfungstermine", "Termine")
        + nav("/pruefung.html", "Ratgeber", "Ratgeber") + nav("/app.html", "Prüfungstrainer", "App")
        + "</div></div></nav>"
        # Kopf
        '<header style="background:linear-gradient(135deg,#0c1f38 0%,#142e52 40%,#1a3f6b 100%);position:relative;overflow:hidden">'
        '<div style="position:absolute;inset:0;background:radial-gradient(ellipse at 20% 80%,rgba(59,130,246,0.12) 0%,transparent 50%)"></div>'
        '<div style="position:relative;z-index:1;max-width:920px;margin:0 auto;padding:52px 24px 48px">'
        f'<h1 style="{SERIF};color:#fff;font-size:clamp(30px,5vw,50px);font-weight:700;line-height:1.1;letter-spacing:-0.5px;margin-bottom:16px">IHK-Prüfungstermine für<br>'
        '<span style="color:#fbbf24;font-size:clamp(34px,5.5vw,56px)">Zertifizierte Verwalter</span></h1>'
        f'<p style="color:#94a3b8;font-size:17px;line-height:1.65;max-width:560px;margin-bottom:28px">Alle {n_eigene} Prüfungstermine für {n_bezirke} IHK-Bezirke zur Sachkundeprüfung nach § 26a WEG. Finde den nächsten Termin in deiner Nähe.</p>'
        '<div style="display:flex;gap:8px;max-width:500px;flex-wrap:wrap;position:relative"><div style="flex:1;min-width:200px;position:relative">'
        '<input placeholder="Stadt oder PLZ eingeben" autocomplete="off" aria-label="Stadt oder PLZ" style="width:100%;padding:13px 18px;border:2px solid rgba(255,255,255,0.12);border-radius:12px;background:rgba(255,255,255,0.07);color:#fff;font-size:16px;font-family:inherit;outline:none"></div>'
        '<button style="padding:13px 22px;border:none;border-radius:12px;background:#2563eb;color:#fff;font-size:15px;font-weight:700;cursor:pointer;white-space:nowrap;font-family:inherit">Termine finden</button></div>'
        '<a href="/app.html" class="hero-app-hinweis"><span class="hero-app-icon"></span><span>Zum Üben: <strong>Prüfungstrainer-App</strong> mit über 850 Fragen</span></a>'
        "</div></header>"
        + start_news(news)
        # Termine
        + '<section id="termine" role="main" style="max-width:920px;margin:0 auto;padding:32px 24px;scroll-margin-top:60px">'
        f'<h2 style="{SERIF};font-size:24px;font-weight:700;color:#0f172a;margin-bottom:20px">Prüfungstermine</h2>'
        '<div style="display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:16px">'
        f'<select aria-label="Bundesland" style="{wahl}"><option>Alle Bundesländer</option>' + "".join(f"<option>{esc(l)}</option>" for l in laender) + "</select>"
        f'<select aria-label="Sortierung" style="{wahl}"><option>Nach Datum</option><option>Günstigste zuerst</option></select>'
        f'<span style="font-size:14px;color:#5f6e85;margin-left:auto">{n_pruefungen} Termine</span></div>'
        + "".join(karten)
        + '<a href="/termine/" style="display:block;width:100%;padding:14px;border:1px solid #d1d5db;border-radius:12px;background:#fff;font-size:15px;font-weight:600;color:#475569;text-align:center;margin-top:8px">'
        f"Alle {n_eigene} Termine nach IHK ansehen</a></section>"
        # App
        + '<section class="app-box" aria-label="Prüfungstrainer-App" style="scroll-margin-top:60px"><div class="app-box-inner"><div class="app-box-kopf">'
        '<img src="/assets/app/icon-192.webp" alt="WEG Verwalter Prüfungstrainer" width="56" height="56" style="border-radius:12.32px;flex-shrink:0">'
        '<div><div class="app-box-label">Zur Vorbereitung</div><h3>WEG Verwalter Prüfungstrainer</h3></div></div>'
        "<p>Über 850 Übungsfragen im Format der IHK-Prüfung, eine Simulation mit 50 Fragen in 90 Minuten und zu jeder Antwort eine Erklärung.</p>"
        "<ul><li>10 Fragen täglich kostenlos</li><li>Ohne Login, ohne Werbung, offline nutzbar</li></ul>"
        f'<div class="app-box-aktion"><a href="/app.html" class="app-box-btn">App ansehen</a><a href="{APP_STORE}" target="_blank" rel="noopener" class="app-box-link">Im App Store laden</a></div></div></section>'
        # Fuß
        + '<footer style="max-width:920px;margin:0 auto;padding:32px 24px"><div style="display:flex;justify-content:space-between;gap:40px;flex-wrap:wrap;margin-bottom:24px">'
        f'<div><div style="{fuss_t}">verwalter-zertifizierung.de</div><div style="font-size:13px;color:#5f6e85;line-height:1.6;max-width:280px">Alle IHK-Prüfungstermine für die Zertifizierung zum WEG-Verwalter nach § 26a WEG. Keine offizielle IHK-Seite.</div></div>'
        f'<div><div style="{fuss_t}">Inhalte</div><div style="{fuss_sp}"><a href="/termine/" style="{fuss_a}">Termine nach IHK</a><a href="/pruefung.html" style="{fuss_a}">Prüfungsratgeber</a>'
        f'<a href="/pruefungsfragen.html" style="{fuss_a}">Kostenlose Prüfungsfragen</a><a href="/app.html" style="{fuss_a}">Prüfungstrainer-App</a></div></div>'
        f'<div><div style="{fuss_t}">Rechtliches</div><div style="{fuss_sp}"><a href="/impressum.html" style="{fuss_a}">Impressum</a><a href="/datenschutz.html" style="{fuss_a}">Datenschutz</a>'
        f'<a href="/nutzungsbedingungen.html" style="{fuss_a}">Nutzungsbedingungen</a><a href="/bildnachweise.html" style="{fuss_a}">Bildnachweise</a><a href="/support.html" style="{fuss_a}">Support</a></div></div>'
        f'<div><div style="{fuss_t}">App</div><a href="{APP_STORE}" style="{fuss_a};display:block">iOS: Im App Store</a><span style="font-size:13px;color:#5f6e85;display:block;padding:3px 0;line-height:18px">Android: in Planung</span></div></div>'
        '<div style="border-top:1px solid #e5e7eb;padding-top:16px;display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px;font-size:12px;color:#5f6e85">'
        '<span>© 2026 Krähenweg Ventures · Heidelberg · <a href="/nutzungsbedingungen.html" style="color:#5f6e85">Datenbankschutz gem. §§ 87a ff. UrhG</a></span><span>Alle Angaben ohne Gewähr.</span></div></footer>'
        "</div>")


def setze_start_block(index_html, block):
    """Fügt den Block in <div id="root"> ein bzw. ersetzt den vorhandenen."""
    neu = START + block + END
    if START in index_html and END in index_html:
        a, b = index_html.index(START), index_html.index(END) + len(END)
        return index_html[:a] + neu + index_html[b:]
    leer = '<div id="root"></div>'
    if leer not in index_html:
        raise RuntimeError('index.html: <div id="root"></div> nicht gefunden')
    return index_html.replace(leer, '<div id="root">' + neu + "</div>", 1)


# ───────────────────────── Bildnachweise ─────────────────────────

# Angaben, die Commons nicht sauber als Namen liefert
URHEBER_KORREKTUR = {"Gießen": "Bitchen (Wikimedia Commons)", "Würzburg": "Rainer Lippert", "Stuttgart": "Julian Herzog"}


def bildnachweise_seite():
    try:
        liste = json.loads((ROOT / "data" / "bildnachweise.json").read_text(encoding="utf-8"))
    except Exception:
        liste = []
    zeilen = []
    for n in sorted(liste, key=lambda n: n["city"]):
        urheber = URHEBER_KORREKTUR.get(n["city"]) or n.get("urheber") or "unbekannt"
        urheber = re.sub(r"\s+,", ",", urheber)
        urheber = re.sub(r"\(\s+", "(", re.sub(r"\s+\)", ")", urheber))
        liz = esc(n.get("lizenz") or "")
        if n.get("lizenz_url"):
            liz = f'<a href="{esc(n["lizenz_url"])}" rel="noopener nofollow">{liz}</a>'
        quelle = f'<a href="{esc(n["quelle"])}" rel="noopener nofollow">Commons</a>' if n.get("quelle") else "Wikimedia Commons"
        zeilen.append(f'<tr><td>{esc(n["city"])}</td><td>{esc(n["motiv"])}</td><td>{esc(urheber)}</td><td>{liz}</td><td>{quelle}</td></tr>')
    titel = "Bildnachweise | verwalter-zertifizierung.de"
    beschr = "Urheber und Lizenzen der Stadtfotos auf verwalter-zertifizierung.de."
    kopf = kopf_html(titel, beschr, "/bildnachweise.html").replace('content="index, follow"', 'content="noindex, follow"')
    krume = '<div class="krume"><a href="/">Startseite</a><b aria-hidden="true">/</b>Bildnachweise</div>'
    inhalt = ('<section class="karte"><h2>Stadtfotos der Terminübersicht</h2>'
              '<p>Die Fotos in den Kacheln der Terminübersicht stammen von Wikimedia Commons. '
              'Sie wurden für diese Seite zugeschnitten, verkleinert, weichgezeichnet und farbig überlagert. '
              'Die Fotos stehen unter der jeweils genannten Lizenz; bearbeitete Fassungen von Fotos unter einer '
              'Lizenz mit Weitergabe unter gleichen Bedingungen stehen unter derselben Lizenz.</p>'
              '<div style="overflow-x:auto"><table class="tabelle"><thead><tr><th>Stadt</th><th>Motiv</th><th>Urheber</th><th>Lizenz</th><th>Quelle</th></tr></thead><tbody>'
              + "".join(zeilen) + '</tbody></table></div>'
              '<p class="leise">Ein Hinweis fehlt oder stimmt nicht? Schreib an '
              '<a href="mailto:wegtrainer.app@gmail.com">wegtrainer.app@gmail.com</a>, dann wird es korrigiert.</p></section>\n')
    return (kopf + nav_html("")
            + f'<header class="kopf"><div class="kopf-inner">{krume}<h1>Bildnachweise</h1><p>Urheber und Lizenzen der verwendeten Stadtfotos.</p></div></header>\n'
            + "<main>\n" + inhalt + "</main>\n" + fuss_html())


# ───────────────────────── Schreiben, Sitemap ─────────────────────────

def schreibe(pfad, inhalt):
    pfad.parent.mkdir(parents=True, exist_ok=True)
    if pfad.exists() and pfad.read_text(encoding="utf-8") == inhalt:
        return False
    pfad.write_text(inhalt, encoding="utf-8")
    return True


def sitemap(urls, meta, heute, ziel):
    """urls: [(pfad, datei, priorität)]. lastmod ändert sich nur mit dem Inhalt der Datei."""
    zeilen = ['<?xml version="1.0" encoding="UTF-8"?>', '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
    neu_meta = {}
    for pfad, datei, prio in urls:
        f = ziel / datei
        if not f.exists():
            continue
        h = hashlib.sha1(f.read_bytes()).hexdigest()[:16]
        alt = meta.get(pfad) or {}
        lastmod = alt.get("lastmod") if alt.get("hash") == h else (heute.isoformat() if alt else LASTMOD_START.get(pfad, heute.isoformat()))
        neu_meta[pfad] = {"hash": h, "lastmod": lastmod}
        zeilen.append(f"  <url><loc>{SITE}{pfad}</loc><lastmod>{lastmod}</lastmod><priority>{prio}</priority></url>")
    zeilen.append("</urlset>")
    return "\n".join(zeilen) + "\n", neu_meta


def main(ziel=None, heute=None):
    ziel = Path(ziel) if ziel else ROOT
    print("🧱 Statische Seiten erzeugen")
    daten = lade(heute)
    kammern = daten["kammern"]

    # Startseite
    index = ziel / "index.html"
    block = start_block(daten, lade_news())
    geaendert = schreibe(index, setze_start_block(index.read_text(encoding="utf-8"), block))
    print(f"   {'✏️ ' if geaendert else '＝'} index.html: Vorab-Ansicht mit {min(10, len(daten['kommend']))} Terminen ({len(block) // 1024} KB)")

    # Stadtfotos: Zuordnung ins Bundle, Seite mit Bildnachweisen
    if setze_kacheln_bundle(ziel):
        print(f"   ✏️  Bundle: Stadtfotos für {len(STADTBILDER)} Orte eingetragen")
    geaendert = schreibe(ziel / "bildnachweise.html", bildnachweise_seite())
    print(f"   {'✏️ ' if geaendert else '＝'} bildnachweise.html")

    # Kammerseiten und Übersicht
    n = 0
    aktuell = set()
    for k in kammern.values():
        aktuell.add(f"{k['id']}.html")
        n += schreibe(ziel / "termine" / f"{k['id']}.html", kammer_seite(k, daten))
    n += schreibe(ziel / "termine" / "index.html", uebersicht_seite(daten))
    for alt in (ziel / "termine").glob("ihk-*.html"):
        if alt.name not in aktuell:
            alt.unlink()
            print(f"   🗑️  {alt.name} entfernt (Kammer nicht mehr in der Registry)")
    print(f"   ✏️  termine/: {len(kammern)} Kammerseiten und Übersicht, {n} Datei(en) geändert")

    # Ratgeber: Text aus scripts/seite_ratgeber.py, Zahlen aus den aktuellen Daten
    geaendert = schreibe(ziel / "pruefung.html", seite_ratgeber.seite(daten, sys.modules[__name__]))
    print(f"   {'✏️ ' if geaendert else '＝'} pruefung.html: Ratgeber")

    # Sitemap
    urls = [("/", "index.html", "1.0"), ("/termine/", "termine/index.html", "0.9")]
    urls += [(k["pfad"], f"termine/{k['id']}.html", "0.7" if k["termine"] else "0.5")
             for k in sorted(kammern.values(), key=lambda k: k["id"])]
    urls += FESTE_SEITEN
    meta_datei = ziel / "data" / "static_meta.json"
    try:
        meta = json.loads(meta_datei.read_text(encoding="utf-8")) if meta_datei.exists() else {}
    except Exception:
        meta = {}
    xml, neu_meta = sitemap(urls, meta, daten["heute"], ziel)
    schreibe(ziel / "sitemap.xml", xml)
    schreibe(meta_datei, json.dumps(neu_meta, ensure_ascii=False, indent=1, sort_keys=True) + "\n")
    print(f"   ✏️  sitemap.xml: {len(neu_meta)} Adressen")
    print("✅ Fertig")


if __name__ == "__main__":
    main()
