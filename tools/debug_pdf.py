#!/usr/bin/env python3
"""Debug-Hilfe: lädt ein PDF und zeigt, was pdfplumber darin findet.

Aufruf: python3 tools/debug_pdf.py <URL>
Wird vom Workflow "Debug PDF" (manuell) genutzt, verändert keine Daten.
"""
import sys, tempfile, requests, pdfplumber

url = sys.argv[1]
r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
print("HTTP", r.status_code, r.headers.get("Content-Type"), len(r.content), "Bytes")
with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as f:
    f.write(r.content)
    path = f.name
with pdfplumber.open(path) as pdf:
    for i, page in enumerate(pdf.pages):
        text = page.extract_text() or ""
        print(f"\n===== Seite {i+1}: {len(text)} Zeichen Text, {len(page.extract_tables())} Tabellen, {len(page.annots or [])} Annotationen =====")
        print(text[:3000])
        for t in page.extract_tables()[:5]:
            print("TABELLE:", t[:15])
        for a in (page.annots or [])[:80]:
            d = a.get("data") or {}
            vals = {k: d.get(k) for k in ("T", "V", "Opt", "FT", "TU") if d.get(k) is not None}
            if vals:
                print("FELD:", str(vals)[:300])
