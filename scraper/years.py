"""Welche Jahre der Scraper als Prüfungstermine akzeptiert.

Früher war "2026" fest in allen Parsern verdrahtet. Jetzt: laufendes Jahr
plus Folgejahr, automatisch. Vergangene Termine filtert weiterhin der
Validator bzw. build_bundle.py.
"""
from datetime import date

_Y = date.today().year
VALID_YEARS = {str(_Y), str(_Y + 1)}
YEARS_LABEL = f"{_Y}/{_Y + 1}"
