#!/usr/bin/env bash
# Prouve qu'une sauvegarde se restaure réellement (brief §9). Lancé par cron chaque dimanche, ou à la main :
#   docker compose exec backup bash /opt/backup/test_restauration.sh [complete|partielle] [fichier.dump]
# Sans fichier : la sauvegarde la plus récente du type demandé (complete par défaut).
#   1. vérifie l'empreinte SHA-256 du fichier ;
#   2. crée une base jetable, olap_restore_test, avec svc_restore (droit CREATEDB, aucun accès à olap) ;
#   3. restaure avec pg_restore --exit-on-error : la moindre erreur fait échouer le test ;
#   4. vérifie que chaque table restaurée a exactement le nombre de lignes contenu dans le fichier ;
#   5. supprime la base jetable, puis écrit une ligne ok ou error dans backup_log.csv. La durée
#      totale donne un ordre de grandeur du temps de reprise (RTO).
set -euo pipefail
. "$(dirname "$0")/commun.sh"

TYPE="${1:-complete}"
case "$TYPE" in
  complete)  SOUS_DOSSIER=full;    PREFIXE=olap_complete ;;
  partielle) SOUS_DOSSIER=partial; PREFIXE=olap_snapshots ;;
  *) echo "usage : $0 [complete|partielle] [fichier.dump]" >&2; exit 2 ;;
esac
BASE=olap_restore_test
export PGUSER=svc_restore PGDATABASE=postgres
DEBUT=$(date +%s.%N)
FICHIER=""
ERREURS=$(mktemp)

nettoyer() { dropdb --if-exists --no-password "$BASE" > /dev/null 2>&1 || true; }
echouer() {
  info "ÉCHEC : $1"
  journaliser restauration "$TYPE" "${FICHIER#/}" 0 "$(duree_depuis "$DEBUT")" error "$1"
  exit 1
}
trap 'nettoyer; rm -f "$ERREURS"' EXIT

verrouiller
preparer_pgpass || echouer "secret pgpass vide ou absent"
FICHIER="${2:-$(ls -1t "$DOSSIER/$SOUS_DOSSIER/$PREFIXE"_*.dump 2> /dev/null | head -n 1 || true)}"
if [ -z "$FICHIER" ] || [ ! -f "$FICHIER" ]; then
  echouer "aucune sauvegarde $TYPE à tester dans ${DOSSIER#/}/$SOUS_DOSSIER"
fi
info "test de restauration de ${FICHIER#/}"

(cd "$(dirname "$FICHIER")" && sha256sum --check --status "$(basename "$FICHIER").sha256") \
  || echouer "empreinte SHA-256 absente ou différente : fichier incomplet ou altéré"

nettoyer
createdb --no-password "$BASE" 2> "$ERREURS" \
  || echouer "création de la base $BASE impossible : $(head -n 1 "$ERREURS")"
# Base jetable, mais restaurée avec des données personnelles : fermée aux autres comptes
psql -X -q --no-password -d "$BASE" -c "REVOKE ALL ON DATABASE $BASE FROM PUBLIC" 2> "$ERREURS" \
  || echouer "fermeture de la base $BASE impossible : $(head -n 1 "$ERREURS")"
pg_restore --no-password --exit-on-error --no-owner --no-acl --dbname="$BASE" "$FICHIER" 2> "$ERREURS" \
  || echouer "pg_restore en échec : $(grep -m 1 'error' "$ERREURS" || head -n 1 "$ERREURS")"

# Lignes attendues : comptées dans le fichier lui-même (un bloc COPY par table, une ligne par enregistrement)
ATTENDU=$(pg_restore --data-only --file=- "$FICHIER" | awk '
  t == "" && /^COPY / { t = $2; n = 0; next }
  t != "" && /^\\\.$/ { print t, n; t = ""; next }
  t != "" { n++ }' | sort) || echouer "lecture des données du fichier impossible"
# Lignes restaurées : comptage exact de chaque table de la base jetable
RESTAURE=$(psql -X -At -F ' ' --no-password -d "$BASE" -c "
  SELECT format('%I.%I', table_schema, table_name),
         (xpath('/row/n/text()', query_to_xml(
             format('SELECT count(*) AS n FROM %I.%I', table_schema, table_name), false, true, '')))[1]::text
  FROM information_schema.tables
  WHERE table_type = 'BASE TABLE' AND table_schema NOT IN ('pg_catalog', 'information_schema')" | sort) \
  || echouer "comptage des tables restaurées impossible"

[ -n "$ATTENDU" ] || echouer "aucune table dans la sauvegarde"
if [ "$ATTENDU" != "$RESTAURE" ]; then
  echouer "écart entre le fichier et la base restaurée : $(diff <(echo "$ATTENDU") <(echo "$RESTAURE") | grep '^[<>]' | head -n 4 | tr '\n' ' ')"
fi

TABLES=$(echo "$ATTENDU" | wc -l)
LIGNES=$(echo "$ATTENDU" | awk '{ s += $2 } END { print s }')
REPERES=$(echo "$ATTENDU" | awk '
  $1 ~ /^(marts\.fct_ventes|marts\.dim_client|snapshots\.snap_clients|snapshots\.snap_produits)$/ {
    printf "%s%s=%s", sep, $1, $2; sep = " " }')
DUREE=$(duree_depuis "$DEBUT")
info "OK : $TABLES tables et $LIGNES lignes restaurées, identiques au fichier ($REPERES), en $DUREE s"
journaliser restauration "$TYPE" "${FICHIER#/}" "$(stat -c %s "$FICHIER")" "$DUREE" ok \
  "$TABLES tables et $LIGNES lignes identiques au fichier ; $REPERES"
