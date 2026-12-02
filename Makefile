# NovaShop : raccourcis pour Linux, macOS et WSL.
# make n'existe pas sous Windows : dans PowerShell, taper directement les commandes
# docker compose données dans README.md (ce sont les mêmes que ci-dessous).
.DEFAULT_GOAL := aide
COMPOSE := docker compose
CLI     := $(COMPOSE) run --rm airflow-cli
PYTHON  ?= python3

.PHONY: aide init build up down ps logs bootstrap droits controle arrive etl1 entrepot dbt test e2e vider reset \
        sauvegarde restauration sauvegardes cron alteration purge supervision sli acquitter \n        rgpd-export rgpd-effacer rgpd-registre maintenance restaurer-entrepot

aide: ## Liste les commandes disponibles
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  make %-13s %s\n", $$1, $$2}'

init: ## Crée .env (secrets générés) et les dossiers de travail
	$(PYTHON) scripts/init_env.py

build: ## Construit les images du projet (Airflow, sauvegarde) et télécharge les autres
	$(COMPOSE) build
	$(COMPOSE) pull --ignore-buildable

up: ## Démarre PostgreSQL, Airflow, les sauvegardes et Grafana, et attend qu'ils soient sains
	$(COMPOSE) up -d --wait

down: ## Arrête la stack (les données sont conservées)
	$(COMPOSE) down

ps: ## État des services
	$(COMPOSE) ps

logs: ## Suit les journaux des services
	$(COMPOSE) logs -f --tail=100

bootstrap: ## Rôles, bases, schémas, tables et droits (rejouable)
	$(CLI) python bootstrap/bootstrap.py

droits: ## Contrôle les droits engineer / analyst (brief §8)
	$(CLI) python bootstrap/verifier_droits.py

controle: ## Déclenche le DAG de contrôle des connexions et attend la fin
	$(PYTHON) scripts/lancer_dag.py novashop_controle_connexions

arrive: ## Simule l'arrivée d'un lot dans sources/ : make arrive LOT=1
	$(PYTHON) scripts/arrive.py lot$(LOT)

etl1: ## Lance l'ETL 1 et attend la fin (prochain lot prêt, ou LOT=2 pour imposer un lot)
	$(PYTHON) scripts/lancer_dag.py novashop_etl1_csv_oltp $(if $(LOT),--lot lot$(LOT))

entrepot: ## Met l'entrepôt à jour : copie OLTP → raw, puis tests des sources, snapshot, modèles, tests
	$(CLI) python -m novashop.etl2.entrepot

dbt: ## Lance une commande dbt dans le conteneur, ex. make dbt ARGS="ls --resource-type model"
	$(CLI) python -m novashop.etl2.dbt_runner $(ARGS)

test: ## Tests unitaires et d'intégration, dans le conteneur (mêmes versions qu'en exécution)
	$(CLI) python -m pytest tests -p no:cacheprovider -q

e2e: ## ATTENTION (vide les données) : test de bout en bout, lot 1 → lot 2 → relance, volumes du brief
	$(PYTHON) scripts/e2e.py

sauvegarde: ## Sauvegarde immédiate de l'entrepôt : make sauvegarde [TYPE=partielle] (complete par défaut)
	$(COMPOSE) exec backup bash /opt/backup/sauvegarde.sh $(or $(TYPE),complete)

restauration: ## Test de restauration de la dernière sauvegarde : make restauration [TYPE=partielle]
	$(COMPOSE) exec backup bash /opt/backup/test_restauration.sh $(or $(TYPE),complete)

sauvegardes: ## Liste les sauvegardes et les dernières lignes de backups/backup_log.csv
	@ls -lh backups/full backups/partial
	@tail -n 8 backups/backup_log.csv

cron: ## Prouve que cron déclenche les sauvegardes (une partielle à la minute suivante)
	$(COMPOSE) exec backup bash /opt/backup/verifier_cron.sh

alteration: ## Prouve que le test de restauration refuse un fichier altéré
	$(COMPOSE) exec backup bash /opt/backup/verifier_alteration.sh

purge: ## Applique la rétention des sauvegardes (ARGS=--simulation pour seulement afficher)
	$(COMPOSE) exec backup bash /opt/backup/purge.sh $(ARGS)

supervision: ## Recharge les journaux dans ops et mesure les objectifs (DAG de supervision)
	$(PYTHON) scripts/lancer_dag.py novashop_supervision_sla

sli: ## Affiche les indicateurs de service et leurs cibles (mêmes chiffres que Grafana)
	$(CLI) python -m novashop.supervision

acquitter: ## Prend en charge une alerte : make acquitter INCIDENT=3 PAR=alice
	$(PYTHON) scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=$(INCIDENT) -p par=$(PAR)

rgpd-export: ## Droit d'accès : toutes les données d'un client en JSON (exports_rgpd/) : make rgpd-export CLIENT=42
	$(CLI) python -m novashop.rgpd exporter $(CLIENT)

rgpd-effacer: ## ATTENTION (irréversible) : anonymise un client partout : make rgpd-effacer CLIENT=42 REF=DEM-2026-001
	$(CLI) python -m novashop.rgpd anonymiser $(CLIENT) --reference $(REF)
	$(CLI) python -m novashop.rgpd controler $(CLIENT)

rgpd-registre: ## Liste les clients anonymisés (registre des effacements)
	$(CLI) python -m novashop.rgpd registre

maintenance: ## Lance la maintenance hebdomadaire (VACUUM, rétention, conservation RGPD, documentation dbt, capacité)
	$(PYTHON) scripts/lancer_dag.py novashop_maintenance

restaurer-entrepot: ## ATTENTION : restauration RÉELLE de la base olap depuis les sauvegardes (voir docs/RUNBOOK.md)
	$(PYTHON) scripts/restaurer_entrepot.py

vider: ## ATTENTION : vide les données de la chaîne (rôles, tables, droits et Airflow conservés)
	$(CLI) python bootstrap/vider_donnees.py

reset: ## ATTENTION : efface toutes les données (volumes), puis redémarre et refait le bootstrap
	@read -p "Effacer TOUTES les données (bases, historique, métadonnées Airflow) ? [o/N] " r && [ "$$r" = o ]
	$(COMPOSE) down -v
	$(COMPOSE) up -d --wait
	$(CLI) python bootstrap/bootstrap.py
