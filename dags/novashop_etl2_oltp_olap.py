"""ETL 2 : de la base de production (OLTP) vers l'entrepôt (OLAP) — brief §6.

Déclenché par l'ETL 1 après le chargement de chaque lot (l'ETL 1 attend sa fin), ou à la main.
1. copie des 4 tables de l'OLTP vers olap.raw (Python : dbt ne lit pas une autre base) ;
2. dbt en 4 phases : tests des sources (avant de toucher à l'historique), snapshot SCD2,
   modèles du schéma en flocon, tests de l'entrepôt.
Chaque table copiée et chaque nœud dbt ajoutent leur ligne à logs_etl/etl_log.csv.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, task

from novashop.alertes import alerte_slack
from novashop.etl2 import taches
from novashop.etl2.copie import TABLES
from novashop.etl2.dbt_runner import PHASES_DBT


@dag(
    dag_id="novashop_etl2_oltp_olap",
    schedule=None,                            # déclenché par l'ETL 1, jamais par horaire
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,            # en pause, l'ETL 1 qui l'attend attendrait sans fin
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": alerte_slack,  # nomme le pipeline et l'étape en cause
    },
    params={"lot": Param(None, type=["null", "string"], title="Lot",
                         description="Lot traité par l'ETL 1 (renseigné par l'ETL 1, pour le journal).")},
    tags=["novashop", "etl2"],
    doc_md=__doc__,
)
def novashop_etl2_oltp_olap():
    @task
    def copier(table: str, params=None) -> int:
        return taches.copier(table, (params or {}).get("lot"))

    @task(retries=0)                          # un test dbt en échec ne se répare pas tout seul
    def phase_dbt(phase: str) -> dict:
        return taches.phase_dbt(phase)

    precedentes = [copier.override(task_id=f"copier_{table}")(table) for table in TABLES]
    for phase in PHASES_DBT:                  # dbt_test_sources → dbt_snapshot → dbt_run → dbt_test
        courante = phase_dbt.override(task_id=phase)(phase)
        precedentes >> courante
        precedentes = courante


novashop_etl2_oltp_olap()
