"""ETL 1 : des CSV d'un lot vers la base de production (OLTP) — brief §4.

Traite UN lot par exécution : le plus ancien lot prêt de sources/ (fichier témoin _READY), ou
celui que désigne le paramètre `lot`. Contrôle le format des fichiers, applique les règles du
brief, écrit les rejets à part avec leur motif, charge l'OLTP (upsert conditionnel ; ventes en
insertion seule) et journalise chaque fichier dans logs_etl/etl_log.csv.
Puis déclenche l'ETL 2 et attend sa fin : le lot suivant ne passe qu'une fois l'historique de
l'entrepôt mis à jour pour celui-ci.

La logique est dans le package novashop : ce fichier ne fait qu'orchestrer.
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, TriggerRule, dag, task

from novashop.alertes import alerte_slack
from novashop.etl1 import taches


@dag(
    dag_id="novashop_etl1_csv_oltp",
    schedule="0 * * * *",                    # toutes les heures : traite le prochain lot prêt
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,                       # jamais deux lots en même temps
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": alerte_slack,  # nomme le pipeline et l'étape en cause
    },
    params={
        "lot": Param(None, type=["null", "string"], title="Lot à traiter",
                     description="Ex. lot2 pour retraiter ce lot. Vide : le plus ancien lot prêt de sources/."),
    },
    tags=["novashop", "etl1"],
    doc_md=__doc__,
)
def novashop_etl1_csv_oltp():
    @task.short_circuit
    def detecter_lot(params=None) -> str | None:
        return taches.detecter_lot((params or {}).get("lot"))

    @task(retries=0)                         # un fichier mal formé ne se répare pas tout seul
    def valider_fichiers(lot: str) -> None:
        taches.valider_fichiers(lot)

    @task
    def charger(fichier: str, lot: str) -> dict[str, int]:
        return taches.charger(fichier, lot)

    @task(trigger_rule=TriggerRule.NONE_FAILED)   # ventes « skipped » au lot 1 ne bloque pas la clôture
    def cloturer_lot(lot: str) -> None:
        taches.cloturer_lot(lot)

    @task(trigger_rule=TriggerRule.ONE_FAILED)    # ne s'exécute que si une étape a échoué
    def signaler_echec_lot(lot: str) -> None:
        taches.signaler_echec_lot(lot)

    lot = detecter_lot()
    valides = valider_fichiers(lot)
    categories = charger.override(task_id="charger_categories")("categories", lot)
    produits = charger.override(task_id="charger_produits")("produits", lot)
    clients = charger.override(task_id="charger_clients")("clients", lot)
    ventes = charger.override(task_id="charger_ventes")("ventes", lot)

    valides >> [categories, clients]
    categories >> produits                   # la clé étrangère des produits vise les catégories du lot
    [produits, clients] >> ventes            # celles des ventes visent les clients et les produits

    etl2 = TriggerDagRunOperator(
        task_id="declencher_etl2",
        trigger_dag_id="novashop_etl2_oltp_olap",
        conf={"lot": "{{ ti.xcom_pull(task_ids='detecter_lot') }}"},
        wait_for_completion=True,            # le lot suivant attend que l'entrepôt soit à jour
        poke_interval=10,
        execution_timeout=timedelta(hours=1),
        trigger_rule=TriggerRule.NONE_FAILED,  # ventes « skipped » au lot 1 ne bloque pas l'entrepôt
        retries=0,
        on_failure_callback=None,            # l'alerte utile vient de l'ETL 2, qui nomme l'étape fautive
    )
    ventes >> etl2 >> cloturer_lot(lot)
    [valides, categories, produits, clients, ventes, etl2] >> signaler_echec_lot(lot)


novashop_etl1_csv_oltp()
