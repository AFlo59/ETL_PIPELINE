# shellcheck shell=bash
# Réglages et fonctions communs aux scripts de sauvegarde. Ce fichier est sourcé par chaque script,
# jamais exécuté seul. Aucun mot de passe ici ni dans les commandes : libpq le lit dans .pgpass.

# cron lance les tâches avec un environnement presque vide : on recharge les variables du conteneur,
# que l'entrypoint a recopiées au démarrage.
if [ -f /etc/novashop/backup.env ]; then
  # shellcheck disable=SC1091
  . /etc/novashop/backup.env
fi

export PATH="/usr/lib/postgresql/18/bin:${PATH}"
export TZ="${TZ:-Europe/Paris}"
export PGHOST="${PGHOST:-postgres-data}" PGPORT="${PGPORT:-5432}" PGCONNECT_TIMEOUT=10
export PGPASSFILE=/root/.pgpass

DOSSIER="${DOSSIER_SAUVEGARDES:-/backups}"
JOURNAL_CSV="$DOSSIER/backup_log.csv"
JOURNAL_TXT="$DOSSIER/logs/sauvegardes.log"
RETENTION_COMPLETE_JOURS="${RETENTION_COMPLETE_JOURS:-14}"
RETENTION_PARTIELLE_JOURS="${RETENTION_PARTIELLE_JOURS:-7}"
RETENTION_MINIMUM="${RETENTION_MINIMUM:-3}"
SCRIPT="$(basename "$0" .sh)"

# Les sauvegardes contiennent des données personnelles (RGPD) : fichiers lisibles par leur seul propriétaire
umask 077
mkdir -p "$DOSSIER/full" "$DOSSIER/partial" "$DOSSIER/logs"

# Message horodaté, affiché (journal du conteneur) et ajouté à backups/logs/sauvegardes.log
info() {
  local ligne
  ligne="$(date '+%Y-%m-%d %H:%M:%S') [$SCRIPT] $*"
  echo "$ligne"
  echo "$ligne" >> "$JOURNAL_TXT"
}

# Sous Linux et WSL, les fichiers produits reviennent à l'utilisateur du poste (AIRFLOW_UID) ;
# sans effet sur un disque Windows
rendre() {
  if [ -n "${BACKUP_UID:-}" ]; then chown "$BACKUP_UID:0" "$@" 2>/dev/null || true; fi
}

# Durée écoulée depuis un horodatage `date +%s.%N`, en secondes, au dixième
duree_depuis() {
  awk -v debut="$1" -v fin="$(date +%s.%N)" 'BEGIN { printf "%.1f", fin - debut }'
}

# Une ligne par opération dans backups/backup_log.csv : sauvegarde, restauration ou purge
journaliser() {   # operation type fichier taille_octets duree_s statut message
  if [ ! -s "$JOURNAL_CSV" ]; then
    echo "horodatage,operation,type,fichier,taille_octets,duree_s,statut,message" > "$JOURNAL_CSV"
  fi
  printf '%s,%s,%s,%s,%s,%s,%s,"%s"\n' "$(date -Iseconds)" "$1" "$2" "$3" "$4" "$5" "$6" "${7//\"/\'}" \
    >> "$JOURNAL_CSV"
  rendre "$JOURNAL_CSV" "$JOURNAL_TXT"
}

# Une seule opération à la fois : une restauration ne lit jamais un fichier en cours d'écriture
verrouiller() {
  exec 9> /tmp/novashop_sauvegardes.lock
  if ! flock -w 900 9; then
    info "ERREUR : une autre opération de sauvegarde dure depuis plus de 15 minutes"
    exit 1
  fi
}

# libpq ignore un .pgpass lisible par d'autres (« permissions should be u=rw (0600) or less ») :
# le secret est recopié en 0600 à chaque exécution, ce qui prend aussi en compte un nouveau mot de passe.
preparer_pgpass() {
  if [ ! -s /run/secrets/pgpass ]; then
    info "ERREUR : le secret pgpass est vide ou absent. Lancer le bootstrap, qui écrit secrets/pgpass."
    return 1
  fi
  tr -d '\r' < /run/secrets/pgpass > "$PGPASSFILE.tmp"
  chmod 600 "$PGPASSFILE.tmp"
  mv "$PGPASSFILE.tmp" "$PGPASSFILE"
}
