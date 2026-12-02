#!/usr/bin/env bash
# Démarrage du conteneur de sauvegarde : planification installée, puis cron au premier plan.
set -euo pipefail

# cron lance les tâches avec un environnement presque vide : on recopie ici les variables utiles,
# que scripts/backup/commun.sh recharge. Le mot de passe n'en fait pas partie (il est dans .pgpass).
mkdir -p /etc/novashop
: > /etc/novashop/backup.env
for variable in TZ PGHOST PGPORT BACKUP_UID RETENTION_COMPLETE_JOURS RETENTION_PARTIELLE_JOURS RETENTION_MINIMUM; do
  if [ -n "${!variable:-}" ]; then
    printf 'export %s=%q\n' "$variable" "${!variable}" >> /etc/novashop/backup.env
  fi
done

mkdir -p /backups/full /backups/partial /backups/logs
# Sous Linux et WSL, les dossiers reviennent à l'utilisateur du poste ; sans effet sur un disque Windows
if [ -n "${BACKUP_UID:-}" ]; then
  chown "$BACKUP_UID:0" /backups /backups/full /backups/partial /backups/logs 2>/dev/null || true
fi

# libpq refuse un .pgpass lisible par d'autres : copie en 0600 (les scripts la refont à chaque exécution)
if [ -s /run/secrets/pgpass ]; then
  (umask 077 && tr -d '\r' < /run/secrets/pgpass > /root/.pgpass)
else
  echo "ATTENTION : le secret pgpass est vide. Les sauvegardes échoueront tant que le bootstrap ne l'aura pas écrit."
fi

# Un fichier édité sous Windows peut avoir des fins de ligne CRLF, que cron ne comprend pas
tr -d '\r' < /opt/backup/crontab | crontab -
echo "Conteneur de sauvegarde prêt. Planification (fuseau $(cat /etc/timezone)) :"
crontab -l | grep -E '^[0-9*]' | sed -E 's/ *>>.*$//; s/^/  /' || true
exec cron -f
