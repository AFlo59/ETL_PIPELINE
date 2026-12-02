"""Paramètres communs du pipeline NovaShop : chemins dans les conteneurs, fuseau, connexions."""
from __future__ import annotations

import os
from pathlib import Path
from zoneinfo import ZoneInfo

RACINE = Path(os.environ.get("NOVASHOP_RACINE", "/opt/airflow"))
SOURCES = RACINE / "sources"                     # zone d'arrivée des lots (montée en lecture seule)
REJETS = RACINE / "rejects"                      # lignes rejetées, avec leur motif
JOURNAL = RACINE / "logs_etl" / "etl_log.csv"    # journal des traitements (brief §7)
JOURNAL_SAUVEGARDES = RACINE / "backups" / "backup_log.csv"   # écrit par le conteneur backup (lecture seule ici)

FUSEAU = ZoneInfo("Europe/Paris")
TEMOIN_LOT = "_READY"                            # déposé en dernier : signale un lot complet

CONN_OLTP = "novashop_oltp"                      # connexions Airflow (déclarées dans .env)
CONN_OLAP = "novashop_olap"
CONN_SLACK = "slack_alertes"
