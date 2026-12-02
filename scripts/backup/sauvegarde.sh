#!/usr/bin/env bash
# Sauvegarde de l'entrepôt avec pg_dump (brief §9). Lancée par cron, ou à la main :
#   docker compose exec backup bash /opt/backup/sauvegarde.sh complete    toute la base olap
#   docker compose exec backup bash /opt/backup/sauvegarde.sh partielle   schéma snapshots seul
# Le schéma snapshots contient l'historique, qui n'existe nulle part ailleurs : il est sauvegardé
# plus souvent. Fichier horodaté au format custom de pg_dump (compressé ; pg_restore sait n'en
# restaurer qu'une partie), accompagné de son empreinte SHA-256.
# Compte svc_backup, en lecture seule ; son mot de passe est lu par libpq dans .pgpass.
set -euo pipefail
. "$(dirname "$0")/commun.sh"

TYPE="${1:-}"
case "$TYPE" in
  complete)  SOUS_DOSSIER=full;    PREFIXE=olap_complete;  OPTIONS=() ;;
  partielle) SOUS_DOSSIER=partial; PREFIXE=olap_snapshots; OPTIONS=(--schema=snapshots) ;;
  *) echo "usage : $0 complete|partielle" >&2; exit 2 ;;
esac

verrouiller
NOM="${PREFIXE}_$(date +%Y%m%d_%H%M%S).dump"
CIBLE="$DOSSIER/$SOUS_DOSSIER/$NOM"
DEBUT=$(date +%s.%N)
ERREURS=$(mktemp)
trap 'rm -f "$ERREURS" "$CIBLE.part"' EXIT

if ! preparer_pgpass; then
  journaliser sauvegarde "$TYPE" "" 0 0 error "secret pgpass vide ou absent"
  exit 1
fi

info "sauvegarde $TYPE de la base olap vers ${CIBLE#/}"
STATUT=error
for TENTATIVE in 1 2; do
  # Écriture dans un fichier .part, renommé à la fin : un fichier .dump est toujours complet.
  # --lock-wait-timeout : ne pas attendre sans fin une table verrouillée par un dbt en cours.
  if pg_dump --username=svc_backup --dbname=olap --no-password \
             --format=custom --compress=6 --lock-wait-timeout=120s \
             "${OPTIONS[@]}" --file="$CIBLE.part" 2> "$ERREURS"; then
    STATUT=ok
    break
  fi
  info "tentative $TENTATIVE en échec : $(head -n 1 "$ERREURS")"
  if [ "$TENTATIVE" = 1 ]; then sleep 30; fi
done
DUREE=$(duree_depuis "$DEBUT")

if [ "$STATUT" != ok ]; then
  MESSAGE="pg_dump en échec : $(head -n 1 "$ERREURS")"
  info "ERREUR : $MESSAGE"
  journaliser sauvegarde "$TYPE" "${CIBLE#/}" 0 "$DUREE" error "$MESSAGE"
  exit 1
fi

mv "$CIBLE.part" "$CIBLE"
(cd "$(dirname "$CIBLE")" && sha256sum "$NOM" > "$NOM.sha256")
rendre "$CIBLE" "$CIBLE.sha256"
TAILLE=$(stat -c %s "$CIBLE")
TABLES=$(pg_restore --list "$CIBLE" | grep -c ' TABLE DATA ' || true)
info "OK : $NOM, $TABLES tables, $TAILLE octets, en $DUREE s"
journaliser sauvegarde "$TYPE" "${CIBLE#/}" "$TAILLE" "$DUREE" ok "$TABLES tables"
