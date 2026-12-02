#!/usr/bin/env bash
# Prouve que cron déclenche réellement les sauvegardes, sans attendre la nuit :
#   docker compose exec backup bash /opt/backup/verifier_cron.sh
# Ajoute une sauvegarde partielle à la planification pour la minute suivante, attend qu'elle
# apparaisse dans backup_log.csv (3 minutes au plus), puis remet la planification d'origine.
set -euo pipefail
. "$(dirname "$0")/commun.sh"

remettre_planification() { tr -d '\r' < /opt/backup/crontab | crontab -; }
compter() {
  local n
  n=$(grep -c ',sauvegarde,partielle,' "$JOURNAL_CSV" 2> /dev/null) || true
  echo "${n:-0}"
}

AVANT=$(compter)
# cron relit sa planification au début de chaque minute : on garde au moins 10 s de marge
if [ "$(date +%-S)" -ge 50 ]; then DECALAGE=2; else DECALAGE=1; fi
MINUTE=$(date -d "+$DECALAGE minute" '+%-M')
HEURE=$(date -d "+$DECALAGE minute" '+%-H')

trap remettre_planification EXIT
{ tr -d '\r' < /opt/backup/crontab
  echo "$MINUTE $HEURE * * * bash /opt/backup/sauvegarde.sh partielle >> /proc/1/fd/1 2>&1"
} | crontab -
info "sauvegarde partielle confiée à cron pour $(printf '%02d:%02d' "$HEURE" "$MINUTE") ; attente…"

for _ in $(seq 36); do
  sleep 5
  if [ "$(compter)" -gt "$AVANT" ]; then
    info "OK : cron a lancé la sauvegarde ($(tail -n 1 "$JOURNAL_CSV" | cut -d, -f1,4,7))"
    info "planification d'origine remise en place"
    exit 0
  fi
done
info "ÉCHEC : cron n'a lancé aucune sauvegarde en 3 minutes (voir docker compose logs backup)"
exit 1
