#!/usr/bin/env python3
"""
Der Ratgeber (pruefung.html): Prüfung, Ablauf, Kosten, mündlicher Teil, Pflicht.

Die Seite wird von scripts/build_static.py bei jedem Lauf neu geschrieben. Der Text
steht hier, die Zahlen zu Gebühren, zum Abstand zwischen schriftlichem und mündlichem
Teil und zum Anmeldeschluss werden aus den aktuellen Scraper-Daten berechnet. So
bleiben sie von selbst aktuell.

Rechtsstand der festen Aussagen: Dezember 2026, geprüft gegen WEG, ZertVerwV und
§ 34c GewO auf gesetze-im-internet.de. Wer hier Rechtliches ändert, prüft es dort nach.
"""
import json
import statistics

FAQ = [
    ("Wie hoch ist die Durchfallquote?",
     "Eine offizielle Zahl gibt es nicht. Weder die IHKs noch die DIHK veröffentlichen für diese Prüfung eine Bestehens- oder Durchfallquote. "
     "Zahlen, die im Netz kursieren, stammen von Kursanbietern und lassen sich nicht nachprüfen. Entscheidend ist die Regel, dass jeder der vier "
     "Themenbereiche für sich bestanden sein muss: Wer einen Bereich vernachlässigt, fällt auch mit vielen Punkten im Rest durch."),
    ("Wie oft darf ich die Prüfung wiederholen?",
     "Beliebig oft (§ 6 Abs. 1 ZertVerwV). Viele Kammern bieten für den mündlichen Teil eine eigene Wiederholungsprüfung zu einer niedrigeren Gebühr an. "
     "Die Einzelheiten regelt die Prüfungsordnung der jeweiligen IHK."),
    ("Muss ich die Prüfung bei meiner eigenen IHK ablegen?",
     "Nein. Die Prüfung kann vor jeder Industrie- und Handelskammer abgelegt werden, die sie anbietet (§ 2 Abs. 1 ZertVerwV). "
     "Wohnort und Firmensitz spielen keine Rolle. Das Zertifikat gilt bundesweit."),
    ("Gibt es Zulassungsvoraussetzungen?",
     "Nein. Für die Prüfung braucht es weder eine bestimmte Ausbildung noch Berufserfahrung oder einen Vorbereitungskurs."),
    ("Brauche ich die Prüfung für die Erlaubnis nach § 34c GewO?",
     "Nein. Die Gewerbeerlaubnis für Wohnimmobilienverwalter setzt Zuverlässigkeit, geordnete Vermögensverhältnisse und eine Berufshaftpflichtversicherung voraus, "
     "aber keine Sachkundeprüfung. Die Zertifizierung betrifft das Verhältnis zu den Wohnungseigentümern: Sie können einen zertifizierten Verwalter verlangen."),
    ("Läuft das Zertifikat irgendwann ab?",
     "Die Prüfungsverordnung sieht kein Ablaufdatum und keine Wiederholungsprüfung vor. Unabhängig davon gilt für Wohnimmobilienverwalter die Weiterbildungspflicht "
     "von 20 Stunden in drei Kalenderjahren nach § 34c Abs. 2a GewO."),
]


def _runde5(v):
    return int(round(v / 5.0) * 5)


def zahlen(daten, bs):
    """Kennzahlen aus den aktuellen Daten. Fehlt die Grundlage, bleibt der jeweilige Wert None."""
    kammern = daten["kammern"]
    pruefend = [k for k in kammern.values() if k["termine"]]
    z = {"n_kammern": len(pruefend), "n_termine": sum(len(k["termine"]) for k in pruefend)}

    fees = sorted((k["fee"], k["kurz"]) for k in pruefend if k["fee"] is not None)
    z["fees"] = None
    if len(fees) >= 12:
        werte = [f for f, _ in fees]
        q = statistics.quantiles(werte, n=4)
        z["fees"] = {"n": len(fees), "min": fees[0], "max": fees[-1], "q1": _runde5(q[0]), "q3": _runde5(q[2]),
                     "guenstig": fees[:3], "teuer": fees[-3:][::-1]}

    gaps, gleich_kammern = [], []
    for k in pruefend:
        eigene = []
        for e in k["termine"]:
            m = bs.d(e.get("mdl"))
            if m and m >= e["_d"]:
                eigene.append((m - e["_d"]).days)
        gaps += eigene
        if eigene and all(g == 0 for g in eigene):
            gleich_kammern.append(k["kurz"])
    z["muendlich"] = None
    if len(gaps) >= 20:
        z["muendlich"] = {"n": len(gaps), "gleich": sum(1 for g in gaps if g == 0), "woche": sum(1 for g in gaps if 1 <= g <= 7),
                          "spaeter": sum(1 for g in gaps if g > 7), "max": max(gaps), "kammern": sorted(gleich_kammern)[:5]}

    fristen = [(e["_d"] - bs.d(e["frist"])).days for k in pruefend for e in k["termine"] if bs.d(e.get("frist")) and bs.d(e["frist"]) < e["_d"]]
    z["frist"] = None
    if len(fristen) >= 20:
        q = statistics.quantiles(fristen, n=4)
        z["frist"] = {"n": len(fristen), "min": min(fristen), "max": max(fristen), "q1": int(round(q[0])), "q3": int(round(q[2])),
                      "median": int(round(statistics.median(fristen)))}
    return z


def seite(daten, bs):
    esc, eur = bs.esc, bs.eur
    z = zahlen(daten, bs)
    stand = daten["stand"]
    stand_klammer = f" (Stand {esc(stand)})" if stand else ""

    def kammer_liste(paare):
        return ", ".join(f"{esc(name)} ({eur(betrag)})" for betrag, name in paare)

    # ── aus den Daten berechnete Absätze ──
    if z["fees"]:
        f = z["fees"]
        kosten_kurz = f"je nach Kammer zwischen {eur(f['min'][0])} und {eur(f['max'][0])}"
        kosten = (f"<p>Die Prüfungsgebühr legt jede IHK in ihrem Gebührentarif selbst fest. Bei den {f['n']} Kammern, die aktuell Termine anbieten, "
                  f"kostet die Gesamtprüfung aus schriftlichem und mündlichem Teil zwischen <strong>{eur(f['min'][0])}</strong> ({esc(f['min'][1])}) und "
                  f"<strong>{eur(f['max'][0])}</strong> ({esc(f['max'][1])}). Die Hälfte der Kammern liegt zwischen {eur(f['q1'])} und {eur(f['q3'])}{stand_klammer}.</p>\n"
                  f"<p>Am günstigsten sind derzeit {kammer_liste(f['guenstig'])}. Am teuersten sind {kammer_liste(f['teuer'])}. "
                  f'Die Gebühr jeder einzelnen Kammer steht bei ihren Terminen in der <a href="/termine/">Übersicht nach IHK</a>. '
                  f'Auf der <a href="/#termine">Startseite</a> lassen sich die Termine nach Gebühr sortieren.</p>\n')
    else:
        kosten_kurz = "je nach Kammer unterschiedlich"
        kosten = ('<p>Die Prüfungsgebühr legt jede IHK in ihrem Gebührentarif selbst fest. Die Gebühr jeder einzelnen Kammer steht bei ihren Terminen in der '
                  '<a href="/termine/">Übersicht nach IHK</a>.</p>\n')

    if z["muendlich"]:
        m = z["muendlich"]
        selber_tag = (f" Am selben Tag prüfen derzeit zum Beispiel {', '.join(esc(x) for x in m['kammern'])}." if m["kammern"] else "")
        muendlich = (f"<p>Wie viel Zeit zwischen den beiden Teilen liegt, hängt von der Kammer ab. Von den {m['n']} aktuell veröffentlichten Terminen mit bekanntem "
                     f"mündlichem Termin finden {m['gleich']} am selben Tag wie die schriftliche Prüfung statt, {m['woche']} innerhalb einer Woche danach und "
                     f"{m['spaeter']} später, höchstens {m['max']} Tage danach{stand_klammer}.{selber_tag}</p>\n")
    else:
        muendlich = "<p>Wie viel Zeit zwischen den beiden Teilen liegt, hängt von der Kammer ab: von wenigen Stunden bis zu einigen Wochen.</p>\n"

    if z["frist"]:
        fr = z["frist"]
        frist = (f"<p>Der Anmeldeschluss liegt bei den aktuell veröffentlichten Terminen zwischen {fr['min']} und {fr['max']} Tagen vor der schriftlichen Prüfung, "
                 f"bei der Hälfte der Termine {fr['q1']} bis {fr['q3']} Tage davor{stand_klammer}. Gut besuchte Termine sind oft schon früher ausgebucht.</p>\n")
        frist_kurz = f"meist {fr['q1']} bis {fr['q3']} Tage vor dem Termin"
    else:
        frist = "<p>Der Anmeldeschluss liegt je nach Kammer meist einige Wochen vor der schriftlichen Prüfung. Gut besuchte Termine sind oft schon früher ausgebucht.</p>\n"
        frist_kurz = "meist einige Wochen vor dem Termin"

    titel = "Zertifizierter Verwalter: Prüfung, Ablauf, Kosten, mündlicher Teil"
    beschr = ("Die IHK-Prüfung zum Zertifizierten Verwalter nach § 26a WEG im Überblick: Ablauf der schriftlichen und der mündlichen Prüfung, Themen, "
              "Kosten je Kammer, Anmeldung, Befreiungen und seit wann die Pflicht gilt.")
    iso = ""
    if stand:
        t = bs.d(stand)
        iso = t.isoformat() if t else ""
    artikel = {"@context": "https://schema.org", "@type": "Article", "headline": titel, "description": beschr,
               "author": {"@type": "Organization", "name": "Krähenweg Ventures"}, "publisher": {"@type": "Organization", "name": "Krähenweg Ventures"},
               "datePublished": "2026-03-01", "mainEntityOfPage": bs.SITE + "/pruefung.html"}
    if iso:
        artikel["dateModified"] = iso
    faq_ld = {"@context": "https://schema.org", "@type": "FAQPage",
              "mainEntity": [{"@type": "Question", "name": q, "acceptedAnswer": {"@type": "Answer", "text": a}} for q, a in FAQ]}
    extra = ('<meta property="article:modified_time" content="' + iso + '">\n' if iso else "") \
        + '<script type="application/ld+json">' + json.dumps(artikel, ensure_ascii=False) + "</script>\n" \
        + '<script type="application/ld+json">' + json.dumps(faq_ld, ensure_ascii=False) + "</script>\n"

    faq_html = "".join(f"<details><summary>{esc(q)}</summary><p>{esc(a)}</p></details>\n" for q, a in FAQ)

    inhalt = f"""<nav class="sprung" aria-label="Inhalt">
<a href="#kurz">In Kürze</a><a href="#pflicht">Pflicht</a><a href="#befreiung">Befreiung</a><a href="#ablauf">Schriftliche Prüfung</a><a href="#muendlich">Mündliche Prüfung</a><a href="#themen">Themen</a><a href="#kosten">Kosten</a><a href="#anmeldung">Anmeldung</a><a href="#vorbereitung">Vorbereitung</a><a href="#unternehmen">Unternehmen</a><a href="#fragen">Häufige Fragen</a>
</nav>

<section class="karte" id="kurz">
<h2>Das Wichtigste in Kürze</h2>
<dl class="kurz">
<div><dt>Was</dt><dd>Sachkundeprüfung vor einer IHK nach § 26a WEG, schriftlich und mündlich</dd></div>
<div><dt>Schriftlicher Teil</dt><dd>50 Fragen in 90 Minuten aus vier Themenbereichen</dd></div>
<div><dt>Mündlicher Teil</dt><dd>Prüfungsgespräch, mindestens 15 Minuten je Person</dd></div>
<div><dt>Bestanden</dt><dd>mit mindestens 50 Prozent in jedem Themenbereich und im mündlichen Teil</dd></div>
<div><dt>Kosten</dt><dd>{kosten_kurz}</dd></div>
<div><dt>Anmeldeschluss</dt><dd>{frist_kurz}</dd></div>
<div><dt>Pflicht</dt><dd>Eigentümer können seit dem 1. Dezember 2023 einen zertifizierten Verwalter verlangen</dd></div>
<div><dt>Voraussetzungen</dt><dd>keine, die Prüfung steht jedem offen</dd></div>
</dl>
<div class="aktionen"><a class="knopf" href="/#termine">Prüfungstermine ansehen</a><a href="/pruefungsfragen.html">20 Prüfungsfragen kostenlos testen</a></div>
</section>

<section class="karte" id="was-ist">
<h2>Was ist ein zertifizierter Verwalter?</h2>
<p>Als zertifizierter Verwalter darf sich bezeichnen, wer vor einer Industrie- und Handelskammer durch eine Prüfung nachgewiesen hat, dass er über die für die Tätigkeit als Verwalter notwendigen rechtlichen, kaufmännischen und technischen Kenntnisse verfügt. So steht es in § 26a Abs. 1 des Wohnungseigentumsgesetzes (WEG), eingeführt mit der WEG-Reform, die am 1. Dezember 2020 in Kraft getreten ist.</p>
<p>Die Einzelheiten regelt die Zertifizierter-Verwalter-Prüfungsverordnung (ZertVerwV) vom 2. Dezember 2021: Prüfungsgegenstände, Ablauf, Bewertung, Befreiungen und die Regeln für Unternehmen.</p>
</section>

<section class="karte" id="pflicht">
<span id="wer-braucht"></span>
<h2>Seit wann gilt die Pflicht, und für wen?</h2>
<p>Eine Berufszulassung ist die Zertifizierung nicht. Sie wirkt über das Wohnungseigentumsrecht: Nach § 19 Abs. 2 Nr. 6 WEG gehört die Bestellung eines zertifizierten Verwalters zur ordnungsmäßigen Verwaltung. Jeder Wohnungseigentümer kann sie also verlangen. Die Vorschrift ist <strong>seit dem 1. Dezember 2023</strong> anwendbar (§ 48 Abs. 4 WEG).</p>
<p>Wer am 1. Dezember 2020 bereits Verwalter einer Gemeinschaft war, galt gegenüber dieser Gemeinschaft noch bis zum 1. Juni 2024 als zertifiziert. Diese Übergangsfrist ist abgelaufen.</p>
<h3>Die Ausnahme für kleine Anlagen</h3>
<p>Ein zertifizierter Verwalter muss nicht bestellt werden, wenn drei Voraussetzungen zusammen vorliegen:</p>
<ul class="punkte">
<li>Es bestehen weniger als neun Sondereigentumsrechte.</li>
<li>Ein Wohnungseigentümer wurde zum Verwalter bestellt.</li>
<li>Weniger als ein Drittel der Wohnungseigentümer verlangt die Bestellung eines zertifizierten Verwalters.</li>
</ul>
<h3>Was passiert ohne Zertifizierung?</h3>
<p>Wird ein Verwalter ohne Zertifizierung bestellt und greift die Ausnahme nicht, entspricht der Bestellungsbeschluss nicht ordnungsmäßiger Verwaltung. Er kann dann angefochten werden, und zwar innerhalb eines Monats nach der Beschlussfassung (§ 45 WEG). Die Erlaubnis nach § 34c der Gewerbeordnung hängt dagegen nicht von der Zertifizierung ab.</p>
</section>

<section class="karte" id="befreiung">
<h2>Wer ist von der Prüfung befreit?</h2>
<p>Nach § 7 ZertVerwV ist einem zertifizierten Verwalter gleichgestellt und darf sich so bezeichnen, wer eine dieser Qualifikationen besitzt:</p>
<ul class="punkte">
<li>die Befähigung zum Richteramt, also beide juristischen Staatsexamen</li>
<li>eine abgeschlossene Berufsausbildung zur Immobilienkauffrau oder zum Immobilienkaufmann oder zur Kauffrau oder zum Kaufmann in der Grundstücks- und Wohnungswirtschaft</li>
<li>einen anerkannten Abschluss als Geprüfte Immobilienfachwirtin oder Geprüfter Immobilienfachwirt</li>
<li>einen Hochschulabschluss mit immobilienwirtschaftlichem Schwerpunkt</li>
</ul>
<p>Eine Bescheinigung der IHK gibt es für die Gleichstellung nicht. Nachweisen lässt sie sich mit dem Abschluss selbst.</p>
</section>

<section class="karte" id="ablauf">
<h2>Die schriftliche Prüfung</h2>
<p>Der schriftliche Teil dauert 90 Minuten und besteht aus 50 Fragen zum Ankreuzen. Bei den meisten Fragen ist eine Antwort richtig, bei einigen sind es mehrere. Geprüft wird in der Regel digital am PC oder Tablet in den Räumen der IHK. Rechnerisch bleiben 108 Sekunden je Frage.</p>
<table class="tabelle"><thead><tr><th>Themenbereich</th><th class="zahl">Fragen</th><th class="zahl">Punkte</th><th class="zahl">Bestanden ab</th></tr></thead><tbody>
<tr><td>Grundlagen der Immobilienwirtschaft</td><td class="zahl">5</td><td class="zahl">8</td><td class="zahl">4 Punkten</td></tr>
<tr><td>Rechtliche Grundlagen</td><td class="zahl">25</td><td class="zahl">40</td><td class="zahl">20 Punkten</td></tr>
<tr><td>Kaufmännische Grundlagen</td><td class="zahl">9</td><td class="zahl">14</td><td class="zahl">7 Punkten</td></tr>
<tr><td>Technische Grundlagen</td><td class="zahl">11</td><td class="zahl">18</td><td class="zahl">9 Punkten</td></tr>
</tbody></table>
<p>Bestanden ist der schriftliche Teil nur, wenn in <strong>jedem</strong> der vier Themenbereiche mindestens 50 Prozent der Punkte erreicht sind (§ 5 Abs. 2 ZertVerwV). Ein starker Bereich gleicht einen schwachen nicht aus. Die rechtlichen Grundlagen machen die Hälfte der Prüfung aus.</p>
<div class="hinweis">Wie die Fragen aussehen, zeigen die <a href="/pruefungsfragen.html">20 kostenlosen Übungsfragen</a> mit Lösungen, verteilt wie in der echten Prüfung.</div>
</section>

<section class="karte" id="muendlich">
<h2>Die mündliche Prüfung</h2>
<p>Zum mündlichen Teil wird nur zugelassen, wer den schriftlichen bestanden hat (§ 3 Abs. 1 ZertVerwV). Er ist ein Prüfungsgespräch vor dem Prüfungsausschuss der IHK.</p>
<dl class="kurz">
<div><dt>Dauer</dt><dd>mindestens 15 Minuten je Prüfling</dd></div>
<div><dt>Form</dt><dd>einzeln oder in der Gruppe, bis zu fünf Prüflinge gleichzeitig</dd></div>
<div><dt>Inhalt</dt><dd>soll sich zumindest auf das Wohnungseigentumsgesetz beziehen</dd></div>
<div><dt>Bestanden</dt><dd>mit mindestens 50 Prozent der erreichbaren Punkte</dd></div>
</dl>
{muendlich}<p>Typische Themen sind die Abschnitte des Wohnungseigentumsgesetzes aus der Prüfungsverordnung: Begründung von Wohnungseigentum, Teilungserklärung und Gemeinschaftsordnung, die Gemeinschaft der Wohnungseigentümer, Eigentümerversammlung und Beschlüsse, Bestellung und Abberufung des Verwalters, seine Rechte und Pflichten und der Verwaltungsbeirat. Anders als im schriftlichen Teil gibt es keine Antworten zur Auswahl: Du erklärst frei.</p>
<p>Wer nur den mündlichen Teil nicht besteht, muss bei vielen Kammern nicht alles wiederholen: Sie bieten eine eigene mündliche Wiederholungsprüfung an. Nach bestandener Prüfung stellt die IHK das Zertifikat aus.</p>
</section>

<section class="karte" id="themen">
<h2>Prüfungsthemen</h2>
<p>Die Prüfungsgegenstände stehen in Anlage 1 der ZertVerwV. In den rechtlichen, kaufmännischen und technischen Grundlagen werden vertiefte Kenntnisse verlangt, in den Grundlagen der Immobilienwirtschaft Grundkenntnisse.</p>
<h3>1. Grundlagen der Immobilienwirtschaft</h3>
<p>Gebäudepläne, Bauzeichnungen und Baubeschreibungen, Versicherungsarten im Immobilienbereich, Umwelt- und Energiethemen.</p>
<h3>2. Rechtliche Grundlagen</h3>
<p>Wohnungseigentumsgesetz mit allen Abschnitten von der Begründung des Wohnungseigentums bis zum Verwaltungsbeirat. Dazu aus dem Bürgerlichen Gesetzbuch allgemeines Vertragsrecht, Mietrecht, Werkvertragsrecht und Grundstücksrecht, außerdem Grundbuchrecht, Zivilprozess- und Zwangsvollstreckungsrecht, das Berufsrecht der Verwalter (Gewerbeordnung, Makler- und Bauträgerverordnung, Rechtsdienstleistungsgesetz) sowie Heizkostenverordnung, Trinkwasserverordnung und Energierecht.</p>
<h3>3. Kaufmännische Grundlagen</h3>
<p>Grundzüge ordnungsgemäßer Buchführung, externes und internes Rechnungswesen, Sonderumlagen und Erhaltungsrücklage, Jahresabrechnung und Wirtschaftsplan, Hausgeld und Mahnwesen.</p>
<h3>4. Technische Grundlagen</h3>
<p>Baustoffe, Haustechnik, Erkennen von Mängeln, Verkehrssicherungspflichten, Erhaltungsplanung, energetische Sanierung und Modernisierung, altersgerechte und barrierefreie Umbauten, Fördermittel und Dokumentation.</p>
</section>

<section class="karte" id="kosten">
<span id="gebuehren"></span>
<h2>Was kostet die Prüfung?</h2>
{kosten}<h3>Weitere Kosten</h3>
<ul class="punkte">
<li><strong>Wiederholung:</strong> Wer nur den mündlichen Teil wiederholt, zahlt weniger als für die Gesamtprüfung, zum Beispiel 205 € bei der IHK Frankfurt, 260 € bei der IHK Hannover und 280 € bei der IHK Berlin (Stand Dezember 2026).</li>
<li><strong>Rücktritt:</strong> Wer nach der Anmeldung zurücktritt, zahlt je nach Kammer eine Stornogebühr. Bei kurzfristiger Absage oder Nichterscheinen wird oft ein großer Teil oder die volle Gebühr fällig.</li>
<li><strong>Vorbereitung:</strong> Lehrgänge kosten deutlich mehr als die Prüfung selbst. Das Online-Training der IHK Berlin etwa kostet 1.850 € (Stand Dezember 2026). Günstiger ist das Lernen im Selbststudium. Der <a href="/app.html">Prüfungstrainer</a> kostet 9,99 € im Monat oder 99,99 € im Jahr, 10 Fragen täglich sind kostenlos.</li>
</ul>
</section>

<section class="karte" id="anmeldung">
<h2>Anmeldung und Fristen</h2>
<p>Angemeldet wird direkt bei der Kammer, bei den meisten online. Du bist nicht an die IHK deines Wohnorts oder Firmensitzes gebunden: Die Prüfung kann vor jeder IHK abgelegt werden, die sie anbietet (§ 2 Abs. 1 ZertVerwV). Zulassungsvoraussetzungen gibt es nicht.</p>
{frist}<p>Nicht jede IHK prüft selbst. Derzeit bieten {z["n_kammern"]} Kammern zusammen {z["n_termine"]} kommende Termine an, die übrigen prüfen nicht selbst{stand_klammer}. Welche Kammer wann prüft, zeigt die <a href="/termine/">Übersicht nach IHK</a>.</p>
<div class="aktionen"><a class="knopf" href="/#termine">Termine in deiner Nähe finden</a><a href="/termine/">Alle Kammern ansehen</a></div>
</section>

<section class="karte" id="vorbereitung">
<span id="tipps"></span>
<h2>Vorbereitung</h2>
<p>Wie lange du brauchst, hängt von deiner Erfahrung ab. Wer seit Jahren Wohnungseigentum verwaltet, kennt die Praxis, muss aber oft die Rechtslage seit der Reform 2020 und die technischen und kaufmännischen Grundlagen auffrischen. Wer neu einsteigt, sollte mehr Zeit für das Wohnungseigentumsgesetz einplanen: Es macht den größten Teil der Prüfung aus und ist Thema im mündlichen Teil.</p>
<ul class="punkte">
<li><strong>Alle vier Bereiche lernen.</strong> Weil jeder Bereich für sich bestanden werden muss, darfst du auch den kleinsten nicht auslassen. Bei fünf Fragen zur Immobilienwirtschaft zählt jede einzelne.</li>
<li><strong>Mit dem Gesetzestext arbeiten.</strong> Viele Fragen lassen sich direkt aus dem WEG beantworten: Fristen, Mehrheiten, Zuständigkeiten.</li>
<li><strong>Unter Zeitdruck üben.</strong> 50 Fragen in 90 Minuten heißt 108 Sekunden je Frage. Beantworte zuerst, was du sicher weißt, und geh danach die offenen Fragen durch.</li>
<li><strong>Für den mündlichen Teil laut erklären.</strong> Nimm dir typische Fälle vor, etwa eine Beschlussanfechtung oder eine Verwalterbestellung, und erkläre sie jemandem Schritt für Schritt.</li>
</ul>
<div class="aktionen"><a class="knopf" href="/pruefungsfragen.html">20 Prüfungsfragen kostenlos testen</a><a href="/app.html">Prüfungstrainer mit über 850 Fragen</a></div>
</section>

<section class="karte" id="unternehmen">
<span id="gmbh"></span>
<h2>Unternehmen als zertifizierter Verwalter</h2>
<p>Juristische Personen wie eine GmbH und Personengesellschaften dürfen sich als zertifizierte Verwalter bezeichnen, wenn die bei ihnen Beschäftigten, die unmittelbar mit Aufgaben der Wohnungseigentumsverwaltung betraut sind, die Prüfung bestanden haben oder nach § 7 ZertVerwV gleichgestellt sind (§ 8 ZertVerwV).</p>
<p>Unmittelbar betraut ist nach den Erläuterungen der IHKs, wer Eigentümerversammlungen leitet oder außerhalb einer Versammlung Entscheidungen als Verwalter trifft. Wer nur untergeordnete Aufgaben übernimmt, etwa im Sekretariat oder als Hausmeister, braucht die Prüfung danach nicht. Dasselbe gilt für Führungskräfte, die nur leiten und selbst keine Verwaltertätigkeit ausüben.</p>
<h3 id="weiterbildung">Weiterbildungspflicht bleibt</h3>
<p>Die Zertifizierung ersetzt nicht die Weiterbildungspflicht aus der Gewerbeordnung. Wohnimmobilienverwalter und ihre unmittelbar mitwirkenden Beschäftigten müssen sich in einem Umfang von 20 Stunden innerhalb von drei Kalenderjahren weiterbilden (§ 34c Abs. 2a GewO).</p>
</section>

<section class="karte fragen-faq" id="fragen">
<h2>Häufige Fragen</h2>
{faq_html}</section>
"""
    krume = '<div class="krume"><a href="/">Startseite</a><b aria-hidden="true">/</b>Ratgeber</div>'
    hinweis = ('<p class="leise" style="margin:4px 4px 24px">Diese Seite ist ein unabhängiges Informationsangebot und keine Rechtsberatung. '
               "Es besteht keine Verbindung zur IHK. Verbindlich sind die Gesetzestexte und die Angaben der jeweiligen Kammer. Rechtsstand: Dezember 2026.</p>\n")
    return (bs.kopf_html(titel, beschr, "/pruefung.html", extra).replace('<meta property="og:type" content="website">', '<meta property="og:type" content="article">')
            + bs.nav_html(aktiv="ratgeber")
            + f'<header class="kopf"><div class="kopf-inner">{krume}<h1>Zertifizierter Verwalter<span>Prüfung, Ablauf und Kosten</span></h1>'
              "<p>Was die IHK-Prüfung nach § 26a WEG verlangt, wie der schriftliche und der mündliche Teil ablaufen, was sie kostet und seit wann die Pflicht gilt.</p></div></header>\n"
            + "<main>\n" + inhalt + bs.app_html() + hinweis + "</main>\n" + bs.fuss_html())
