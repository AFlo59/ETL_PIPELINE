#!/usr/bin/env bash
# Prouve que le test de restauration refuse un fichier altéré :
#   docker compose exec backup bash /opt/backup/verifier_alteration.sh
# Copie la dernière sauvegarde complète dans un dossier d'essai, la tronque de moitié, puis lance
# test_restauration.sh sur cette copie. Le journal de l'essai reste dans le dossier d'essai, qui
# est supprimé : le vrai backup_log.csv n'est pas touché. Code de sortie 0 si la copie est refusée.
set -euo pipefail
. "$(dirname "$0")/commun.sh"

SOURCE=$(ls -1t "$DOSSIER"/full/olap_complete_*.dump 2> /dev/null | head -n 1 || true)
if [ -z "$SOURCE" ]; then
  info "ÉCHEC : aucune sauvegarde complète à altérer (lancer d'abord sauvegarde.sh complete)"
  exit 1
fi
ESSAI=$(mktemp -d)
trap 'rm -rf "$ESSAI"' EXIT
mkdir -p "$ESSAI/full"
cp "$SOURCE" "$SOURCE.sha256" "$ESSAI/full/"
COPIE="$ESSAI/full/$(basename "$SOURCE")"
truncate -s "$(( $(stat -c %s "$COPIE") / 2 ))" "$COPIE"
info "copie de $(basename "$SOURCE") tronquée de moitié ; test de restauration de cette copie :"

if DOSSIER_SAUVEGARDES="$ESSAI" bash "$(dirname "$0")/test_restauration.sh" complete "$COPIE"; then
  info "ÉCHEC : le fichier altéré a été accepté"
  exit 1
fi
info "OK : le fichier altéré a bien été refusé"
