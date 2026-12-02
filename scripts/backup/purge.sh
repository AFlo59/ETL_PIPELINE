#!/usr/bin/env bash
# Rétention des sauvegardes, appliquée chaque nuit par cron, ou à la main :
#   docker compose exec backup bash /opt/backup/purge.sh [--simulation]
# Les complètes sont gardées RETENTION_COMPLETE_JOURS jours (14), les partielles
# RETENTION_PARTIELLE_JOURS jours (7). Les RETENTION_MINIMUM (3) plus récentes de chaque type
# sont toujours gardées, même anciennes : si les sauvegardes s'arrêtent, la purge n'efface pas
# les dernières bonnes copies.
# --simulation : affiche ce qui serait supprimé, sans rien supprimer ni journaliser.
set -euo pipefail
. "$(dirname "$0")/commun.sh"

SIMULATION=0
if [ "${1:-}" = "--simulation" ]; then SIMULATION=1; fi
verrouiller

purger() {   # type sous_dossier prefixe jours
  local type=$1 dossier="$DOSSIER/$2" prefixe=$3 jours=$4
  local rang=0 conservees=0 supprimees=0 fichier
  # Du plus récent au plus ancien : les RETENTION_MINIMUM premières sont protégées
  while IFS= read -r fichier; do
    rang=$((rang + 1))
    if [ "$rang" -le "$RETENTION_MINIMUM" ] || [ -z "$(find "$fichier" -maxdepth 0 -mtime +"$jours")" ]; then
      conservees=$((conservees + 1))
    elif [ "$SIMULATION" = 1 ]; then
      info "serait supprimée : ${fichier#/}"
      supprimees=$((supprimees + 1))
    else
      rm -f -- "$fichier" "$fichier.sha256"
      info "supprimée : ${fichier#/}"
      supprimees=$((supprimees + 1))
    fi
  done < <(ls -1t "$dossier/$prefixe"_*.dump 2> /dev/null || true)
  # Restes d'une sauvegarde interrompue (le .part est renommé en .dump quand elle réussit)
  if [ "$SIMULATION" = 0 ]; then find "$dossier" -maxdepth 1 -name '*.part' -mtime +0 -delete; fi

  local bilan="$supprimees supprimée(s), $conservees conservée(s) (rétention $jours jours, $RETENTION_MINIMUM plus récentes toujours gardées)"
  if [ "$SIMULATION" = 1 ]; then
    info "simulation, $type : $bilan"
  else
    info "$type : $bilan"
    journaliser purge "$type" "${dossier#/}" 0 0 ok "$bilan"
  fi
}

purger complete full olap_complete "$RETENTION_COMPLETE_JOURS"
purger partielle partial olap_snapshots "$RETENTION_PARTIELLE_JOURS"
