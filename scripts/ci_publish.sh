#!/usr/bin/env bash
# Veröffentlicht das Ergebnis eines automatischen Laufs (Scraper oder News) sicher auf main.
#
# Warum es das gibt: Hat sich main zwischen Checkout und Push geändert (ein anderer Lauf,
# ein manueller Push), lehnt GitHub den Push ab. Früher wäre der ganze Lauf damit gescheitert.
# Hier wird stattdessen der neue Stand geholt und die eigene Änderung sauber daraufgesetzt.
#
#   bash scripts/ci_publish.sh scraper "<Commit-Nachricht>"
#   bash scripts/ci_publish.sh news    "<Commit-Nachricht>"
#
# scraper: eigene Dateien unter data/ auf den neuen Stand legen und das Bundle neu bauen.
#          So bleiben fremde Änderungen im selben Bundle (z. B. neue News) erhalten.
#          Die erzeugten Seiten (Startseite, termine/, Sitemap) werden danach ebenfalls neu gebaut.
# news:    Rebase. Kollidiert er, wird dieser Lauf verworfen; die Artikel stehen dann noch
#          nicht in news_seen.json und werden vom nächsten Lauf erneut gefunden.
set -uo pipefail

MODE="${1:?Modus fehlt (scraper|news)}"
MSG="${2:?Commit-Nachricht fehlt}"
BRANCH="${PUBLISH_BRANCH:-main}"
MAX_TRIES=4

case "$MODE" in
  scraper|news) ;;
  *) echo "Unbekannter Modus: $MODE"; exit 2 ;;
esac

git config user.name "github-actions[bot]"
git config user.email "github-actions[bot]@users.noreply.github.com"

# Erzeugte Seiten (scripts/build_static.py): Startseite, Kammerseiten, Ratgeber, Sitemap
STATIC_PATHS="index.html sitemap.xml termine pruefung.html bildnachweise.html"

stage() {
  if [ "$MODE" = "scraper" ]; then
    git add data/ assets/
  else
    git add assets/
    for f in data/news_seen.json data/news_images_done.json data/static_meta.json data/static_fehler.log; do
      if [ -e "$f" ]; then git add "$f"; fi
    done
  fi
  for f in $STATIC_PATHS; do
    if [ -e "$f" ]; then git add -A "$f"; fi
  done
  return 0
}

# Erzeugte Seiten auf dem aktuellen Stand neu bauen. Ein Fehler hält die Veröffentlichung nicht auf.
rebuild_static() {
  if [ -f scripts/build_static.py ]; then
    python3 scripts/build_static.py || echo "$(date -u +%FT%TZ) build_static nach Abgleich fehlgeschlagen" >> data/static_fehler.log
  fi
  return 0
}

stage
if git diff --cached --quiet; then
  echo "ℹ️  Keine Änderungen — nichts zu committen"
  exit 0
fi
if ! git commit -q -m "$MSG"; then
  echo "❌ Commit fehlgeschlagen"
  exit 1
fi

TRY=1
while [ "$TRY" -le "$MAX_TRIES" ]; do
  if git push origin "HEAD:$BRANCH"; then
    echo "✅ Änderungen gepusht (Versuch $TRY)"
    exit 0
  fi
  echo "⚠️  Push abgelehnt (Versuch $TRY/$MAX_TRIES): main hat sich inzwischen geändert."
  if [ "$TRY" -eq "$MAX_TRIES" ]; then
    break
  fi
  TRY=$((TRY + 1))
  sleep $((TRY * 3))

  if ! git fetch -q origin "$BRANCH"; then
    echo "⚠️  Neuer Stand konnte nicht geholt werden, neuer Versuch."
    continue
  fi

  if [ "$MODE" = "scraper" ]; then
    TMP="$(mktemp -d)"
    git -c core.quotepath=false diff -z --name-only --diff-filter=ACMR HEAD~1 HEAD -- data/ > "$TMP/changed.lst"
    git -c core.quotepath=false diff -z --name-only --diff-filter=D    HEAD~1 HEAD -- data/ > "$TMP/deleted.lst"
    if [ -s "$TMP/changed.lst" ]; then
      tar --null -cf "$TMP/data.tar" -T "$TMP/changed.lst"
    fi
    git reset -q --hard "origin/$BRANCH"
    if [ -f "$TMP/data.tar" ]; then
      tar -xf "$TMP/data.tar"
    fi
    if [ -s "$TMP/deleted.lst" ]; then
      xargs -0 rm -f -- < "$TMP/deleted.lst"
    fi
    if ! python3 scripts/build_bundle.py; then
      echo "❌ Bundle konnte auf dem neuen Stand nicht gebaut werden"
      exit 1
    fi
    rebuild_static
    stage
    if git diff --cached --quiet; then
      echo "ℹ️  Nach dem Abgleich keine Änderungen mehr — fertig"
      exit 0
    fi
    if ! git commit -q -m "$MSG"; then
      echo "❌ Commit fehlgeschlagen"
      exit 1
    fi
  else
    if ! git rebase -q "origin/$BRANCH"; then
      git rebase --abort 2>/dev/null || true
      echo "⚠️  Konflikt mit dem neuen Stand. Dieser News-Lauf wird verworfen, der nächste holt die Artikel nach."
      exit 0
    fi
    # Die erzeugten Seiten gehören zum neuen Stand: neu bauen und in denselben Commit legen
    rebuild_static
    stage
    if ! git diff --cached --quiet; then
      if ! git commit -q --amend --no-edit; then
        echo "❌ Commit fehlgeschlagen"
        exit 1
      fi
    fi
  fi
done

echo "❌ Push nach $MAX_TRIES Versuchen nicht möglich"
exit 1
