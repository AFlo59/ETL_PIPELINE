"""Supervision des niveaux de service (SLA) — brief §10.

Toutes les heures, à HH:50 (après l'ETL 1 de HH:00 et les sauvegardes de HH:30 et HH:45) :
1. recharge les journaux dans l'entrepôt : logs_etl/etl_log.csv → ops.etl_log et
   backups/backup_log.csv → ops.backup_log (TRUNCATE + COPY en une transaction, rejouable) ;
2. mesure les indicateurs (vue ops.v_sli), les historise dans ops.slo_historique et, pour chaque
   objectif qui passe au rouge, ouvre un incident et envoie une alerte Slack.
Grafana lit les mêmes vues : http://localhost:3000/d/novashop-sla
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from novashop.alertes import alerte_slack
from novashop.supervision import taches


@dag(
    dag_id="novashop_supervision_sla",
    schedule="50 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,            # la supervision tourne dès le démarrage de la stack
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": alerte_slack,
    },
    tags=["novashop", "supervision"],
    doc_md=__doc__,
)
def novashop_supervision_sla():
    @task
    def ingerer(journal: str) -> int:
        return taches.ingerer(journal)

    @task
    def verifier_slo() -> dict:
        return taches.verifier_slo()

    journaux = [ingerer.override(task_id=f"ingerer_{nom}")(nom) for nom in ("etl_log", "backup_log")]
    journaux >> verifier_slo()


novashop_supervision_sla()
