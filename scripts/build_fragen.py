#!/usr/bin/env python3
"""
Erzeugt pruefungsfragen.html aus data/pruefungsfragen.json.

Die Fragen stehen in der JSON-Datei, damit sie sich ohne HTML-Kenntnisse pflegen
lassen. Nach einer Änderung dort: python3 scripts/build_fragen.py
(Die Seite wird nicht automatisch neu gebaut, ihr Inhalt ändert sich nicht von selbst.)

Jede Frage: bereich, frage, antworten [[Text, richtig?], …], erklaerung,
optional typ "mehrere" für Mehrfachauswahl.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import build_static as bs  # noqa: E402

esc = bs.esc
BST = "ABCDEF"

JS = """<script>
(function(){
var fragen=[].slice.call(document.querySelectorAll(".frage")),gesamt=fragen.length,erledigt=0,richtig=0,stand={};
var bereiche=JSON.parse(document.getElementById("bereiche").textContent);
var leiste=document.getElementById("stand"),zaehler=document.getElementById("zaehler"),erg=document.getElementById("ergebnis-inhalt");
function el(n,t,c){var e=document.createElement(n);if(t)e.textContent=t;if(c)e.className=c;return e}
function zeige(){
  zaehler.textContent=erledigt+" von "+gesamt+" beantwortet, "+richtig+" richtig";
  leiste.hidden=false;
  if(erledigt<gesamt)return;
  erg.textContent="";
  var alle=true,t=el("table",null,"tabelle"),h=t.createTHead().insertRow();
  ["Themenbereich","Richtig","Nötig"].forEach(function(x,i){var th=el("th",x,i?"zahl":"");h.appendChild(th)});
  var b=t.createTBody();
  bereiche.forEach(function(x){var s=stand[x.id]||{n:0,r:0},ok=s.r*2>=s.n,z=b.insertRow();if(!ok)alle=false;
    z.insertCell().textContent=x.name;
    var c=z.insertCell();c.textContent=s.r+" von "+s.n;c.className="zahl "+(ok?"gut":"knapp");
    var m=z.insertCell();m.textContent="mindestens "+Math.ceil(s.n/2);m.className="zahl"});
  erg.appendChild(el("p",richtig+" von "+gesamt+" Fragen richtig.","naechster-datum"));
  erg.appendChild(t);
  erg.appendChild(el("p",alle?"In jedem Themenbereich hast du mindestens die Hälfte richtig. So wäre der schriftliche Teil bestanden. 20 Fragen sind aber nur eine Stichprobe: In der Prüfung sind es 50, und der Stoff ist deutlich breiter."
    :"In mindestens einem Themenbereich liegst du unter der Hälfte. In der Prüfung wäre der schriftliche Teil damit nicht bestanden, auch wenn die Gesamtzahl gut aussieht. Die Erklärungen bei den Fragen zeigen dir, wo du nachlesen solltest."));
  var p=el("p"),k=el("button","Noch einmal von vorn","linkknopf");k.type="button";
  k.onclick=function(){window.scrollTo(0,0);location.reload()};p.appendChild(k);erg.appendChild(p);
}
function marke(b,t){b.appendChild(el("span",t,"marke"))}
function auswerten(f){
  var ok=true;
  [].forEach.call(f.querySelectorAll(".antwort"),function(b){
    var soll=b.getAttribute("data-r")==="1",ist=b.getAttribute("aria-pressed")==="true";
    if(soll!==ist)ok=false;
    if(soll){b.classList.add("richtig");marke(b,ist?"richtig":"wäre richtig")}
    else if(ist){b.classList.add("falsch");marke(b,"falsch")}
    b.disabled=true});
  var p=f.querySelector(".pruefen");if(p)p.hidden=true;
  var u=f.querySelector(".urteil");u.textContent=ok?"Richtig.":"Leider falsch.";u.className="urteil "+(ok?"ok":"nein");
  f.querySelector(".loesung").open=true;
  erledigt++;if(ok)richtig++;
  var br=f.getAttribute("data-bereich");stand[br]=stand[br]||{n:0,r:0};stand[br].n++;if(ok)stand[br].r++;
  zeige();
}
fragen.forEach(function(f){
  var mehrere=f.getAttribute("data-typ")==="mehrere",p=f.querySelector(".pruefen");
  [].forEach.call(f.querySelectorAll(".antwort"),function(b){
    b.setAttribute("aria-pressed","false");
    b.addEventListener("click",function(){
      if(mehrere){b.setAttribute("aria-pressed",b.getAttribute("aria-pressed")==="true"?"false":"true");
        p.disabled=!f.querySelector('.antwort[aria-pressed="true"]')}
      else{b.setAttribute("aria-pressed","true");auswerten(f)}});
  });
  if(p){p.hidden=false;p.addEventListener("click",function(){auswerten(f)})}
});
})();
</script>
"""


def frage_html(nr, f):
    mehrere = f.get("typ") == "mehrere"
    richtige = [(BST[i], a) for i, (a, ok) in enumerate(f["antworten"]) if ok]
    li = "".join(
        f'<li><button type="button" class="antwort" data-r="{1 if ok else 0}"><span class="bst">{BST[i]}</span><span>{esc(a)}</span></button></li>\n'
        for i, (a, ok) in enumerate(f["antworten"]))
    if len(richtige) == 1:
        loesung = f"Richtig ist {richtige[0][0]}: {esc(richtige[0][1])}"
        if not loesung.endswith((".", "?", "!")):
            loesung += "."
    else:
        bst = [b for b, _ in richtige]
        loesung = "Richtig sind " + ", ".join(bst[:-1]) + " und " + bst[-1] + "."
    pruefen = '<button type="button" class="knopf pruefen" disabled hidden>Antwort prüfen</button>\n' if mehrere else ""
    return (f'<article class="frage" id="frage-{nr}" data-bereich="{f["bereich"]}" data-typ="{"mehrere" if mehrere else "eine"}">\n'
            f'<h3><span class="nr">Frage {nr}</span>{esc(f["frage"])}</h3>\n'
            f'<ul class="antworten">\n{li}</ul>\n{pruefen}'
            f'<p class="urteil" aria-live="polite"></p>\n'
            f'<details class="loesung"><summary>Lösung und Erklärung</summary><p><strong>{loesung}</strong> {esc(f["erklaerung"])}</p></details>\n'
            f"</article>\n")


def seite(d):
    fragen, bereiche = d["fragen"], d["bereiche"]
    n = len(fragen)
    titel = f"Prüfungsfragen Zertifizierter Verwalter: {n} Fragen kostenlos üben"
    beschr = (f"{n} Übungsfragen zur IHK-Prüfung Zertifizierter Verwalter nach § 26a WEG, mit Lösungen und Erklärungen. "
              "Verteilt wie in der echten Prüfung, kostenlos und ohne Anmeldung.")
    echt = sum(b["echt"] for b in bereiche)
    zeilen = "".join(
        f'<tr><td>{esc(b["name"])}</td><td class="zahl">{b["echt"]} Fragen</td>'
        f'<td class="zahl">{sum(1 for f in fragen if f["bereich"] == b["id"])} Fragen</td></tr>\n' for b in bereiche)

    teile = [f"""<section class="karte">
<h2>So übst du hier</h2>
<p>Die schriftliche Prüfung nach § 26a WEG besteht aus {echt} Fragen in 90 Minuten, verteilt auf vier Themenbereiche. Diese Seite bildet das Verhältnis mit {n} Fragen nach. Jede Frage hat vier Antworten. Meist ist eine richtig, bei einigen sind es mehrere. Das steht dann dabei.</p>
<table class="tabelle"><thead><tr><th>Themenbereich</th><th class="zahl">In der Prüfung</th><th class="zahl">Hier</th></tr></thead><tbody>
{zeilen}</tbody></table>
<p>Bestanden ist der schriftliche Teil, wenn du in jedem der vier Bereiche mindestens die Hälfte der Punkte erreichst. Ein starker Bereich gleicht einen schwachen also nicht aus.</p>
<p class="leise">Die IHK veröffentlicht ihre Prüfungsfragen nicht. Die Fragen hier sind eigene Übungsfragen im Stil der Prüfung. Bei jeder steht die Vorschrift, aus der sich die Antwort ergibt. Rechtsstand: {esc(d["stand"])}.</p>
<noscript><p class="leise">Ohne JavaScript kannst du die Antworten nicht anklicken. Die Lösungen lassen sich aber unter jeder Frage aufklappen.</p></noscript>
</section>
"""]
    nr = 0
    for b in bereiche:
        eigene = [f for f in fragen if f["bereich"] == b["id"]]
        teile.append(f'<h2 class="bereich-titel" id="{b["id"]}">{esc(b["name"])}</h2>\n'
                     f'<p class="bereich-info">{len(eigene)} Fragen, in der Prüfung sind es {b["echt"]}.</p>\n')
        for f in eigene:
            nr += 1
            teile.append(frage_html(nr, f))

    teile.append(f"""<section class="karte" id="ergebnis">
<h2>Dein Ergebnis</h2>
<div id="ergebnis-inhalt"><p>Beantworte alle {n} Fragen. Danach steht hier, wie du in den vier Themenbereichen abgeschnitten hast.</p></div>
</section>
<section class="app" aria-labelledby="app-titel">
<div class="app-kopf"><img src="/assets/app/icon-192.webp" alt="" width="56" height="56" loading="lazy"><div><div class="app-label">Weiter üben</div><h2 id="app-titel">Über 850 Fragen im Prüfungstrainer</h2></div></div>
<p>Im WEG Verwalter Prüfungstrainer für iPhone und iPad übst du mit über 850 Fragen im selben Format, mit einer Erklärung zu jeder Antwort und einer Prüfungssimulation mit 50 Fragen in 90 Minuten. 10 Fragen täglich sind kostenlos.</p>
<div class="aktionen"><a class="knopf hell" href="/app.html">App ansehen</a><a href="{bs.APP_STORE}" rel="noopener">Im App Store laden</a></div>
</section>
<section class="karte fragen-faq">
<h2>Häufige Fragen</h2>
<details><summary>Sind das Originalfragen der IHK?</summary><p>Nein. Die Prüfungsfragen der IHK sind nicht öffentlich. Die {n} Fragen hier sind eigene Übungsfragen, die sich an den Themen der Prüfungsverordnung und am Format der Prüfung orientieren.</p></details>
<details><summary>Wie viele Fragen hat die echte Prüfung?</summary><p>{echt} Fragen in 90 Minuten: {bereiche[0]["echt"]} zu den Grundlagen der Immobilienwirtschaft, {bereiche[1]["echt"]} zu den rechtlichen, {bereiche[2]["echt"]} zu den kaufmännischen und {bereiche[3]["echt"]} zu den technischen Grundlagen. Danach folgt der mündliche Teil.</p></details>
<details><summary>Reichen {n} Fragen zur Vorbereitung?</summary><p>Nein. Sie zeigen dir, wie die Prüfung fragt und wo du ungefähr stehst. Der Prüfungsstoff ist deutlich breiter. Zum Üben gibt es den <a href="/app.html">Prüfungstrainer</a> mit über 850 Fragen.</p></details>
<details><summary>Was kommt im mündlichen Teil dran?</summary><p>Ein Prüfungsgespräch von mindestens 15 Minuten je Person, mit bis zu fünf Prüflingen gleichzeitig. Es soll sich zumindest auf das Wohnungseigentumsgesetz beziehen (§ 3 Abs. 3 ZertVerwV). Zugelassen wird nur, wer den schriftlichen Teil bestanden hat. <a href="/pruefung.html">Mehr dazu im Ratgeber</a></p></details>
<details><summary>Wo und wann kann ich die Prüfung ablegen?</summary><p>Bei jeder IHK, die sie anbietet. Die kommenden Termine aller Kammern stehen in der <a href="/termine/">Übersicht nach IHK</a>.</p></details>
</section>
""")
    bereiche_json = json.dumps([{"id": b["id"], "name": b["name"]} for b in bereiche], ensure_ascii=False).replace("</", "<\\/")
    krume = '<div class="krume"><a href="/">Startseite</a><b aria-hidden="true">/</b>Prüfungsfragen</div>'
    return (bs.kopf_html(titel, beschr, "/pruefungsfragen.html")
            + bs.nav_html(aktiv="")
            + f'<header class="kopf"><div class="kopf-inner">{krume}<h1>Prüfungsfragen<span>Zertifizierter Verwalter</span></h1>'
              f"<p>{n} Übungsfragen mit Lösung und Erklärung, verteilt wie in der schriftlichen IHK-Prüfung. Kostenlos und ohne Anmeldung.</p></div></header>\n"
            + "<main>\n" + "".join(teile) + "</main>\n"
            + '<div class="stand-leiste" id="stand" hidden><div><span id="zaehler"></span><a href="#ergebnis">Zum Ergebnis</a></div></div>\n'
            + f'<script type="application/json" id="bereiche">{bereiche_json}</script>\n' + JS
            + bs.fuss_html())


def main():
    d = json.loads((ROOT / "data" / "pruefungsfragen.json").read_text(encoding="utf-8"))
    for i, f in enumerate(d["fragen"], 1):
        n_richtig = sum(1 for _, ok in f["antworten"] if ok)
        assert f["bereich"] in {b["id"] for b in d["bereiche"]}, f"Frage {i}: unbekannter Bereich"
        assert n_richtig >= 1, f"Frage {i}: keine richtige Antwort"
        assert (n_richtig > 1) == (f.get("typ") == "mehrere"), f"Frage {i}: typ passt nicht zur Zahl der richtigen Antworten"
    (ROOT / "pruefungsfragen.html").write_text(seite(d), encoding="utf-8")
    print(f"✅ pruefungsfragen.html mit {len(d['fragen'])} Fragen geschrieben")


if __name__ == "__main__":
    main()
