# Conteneur de sauvegarde NovaShop (brief §9).
#   - PostgreSQL 18 pour pg_dump et pg_restore : même version majeure que le serveur, obligatoire ;
#   - cron pour la planification.
# Aucun serveur PostgreSQL ne tourne ici. Les scripts sont montés depuis scripts/backup/, et le mot
# de passe n'arrive que par le secret pgpass, recopié en fichier .pgpass (jamais dans une commande).
FROM postgres:18

# Seule la planification du projet doit tourner : on retire les tâches livrées avec le paquet cron
RUN apt-get update \
 && apt-get install -y --no-install-recommends cron \
 && rm -rf /var/lib/apt/lists/* /etc/cron.d/* /etc/cron.daily/* \
 && ln -snf /usr/share/zoneinfo/Europe/Paris /etc/localtime \
 && echo Europe/Paris > /etc/timezone

COPY entrypoint.sh /usr/local/bin/sauvegardes-entrypoint.sh
STOPSIGNAL SIGTERM
ENTRYPOINT ["bash", "/usr/local/bin/sauvegardes-entrypoint.sh"]
CMD []
