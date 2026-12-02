"""Maintenance hebdomadaire de la chaîne NovaShop, le dimanche à 05:20.

Après les tests de restauration (03:30, 03:45) et la purge des sauvegardes (04:15), en dehors
de l'heure pile où l'ETL 1 cherche un lot :
- conservation_rgpd : anonymise les clients sans achat ni mise à jour depuis 3 ans ;
- vacuum_oltp, vacuum_olap : VACUUM (ANALYZE), place libérée et statistiques à jour ;
- purger_rejets : rejets de plus de 30 jours (ils contiennent des données personnelles) ;
- archiver_journal : lignes du journal de plus d'un an → logs_etl/archives/etl_log_<année>.csv ;
- documenter_dbt : documentation de l'entrepôt en un fichier HTML (dbt docs generate --static) ;
- mesurer_capacite : taille des bases et des dossiers dans ops.capacite (tableau de bord).
"""
from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from novashop import maintenance_taches as taches
from novashop.alertes import alerte_slack


@dag(
    dag_id="novashop_maintenance",
    schedule="20 5 * * 0",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alerte_slack,
    },
    tags=["novashop", "maintenance"],
    doc_md=__doc__,
)
def novashop_maintenance():
    @task
    def conservation_rgpd() -> int:
        return taches.conservation_rgpd()

    @task
    def vacuum(conn_id: str) -> None:
        taches.vacuum(conn_id)

    @task
    def purger_rejets() -> int:
        return taches.purger_rejets()

    @task
    def archiver_journal() -> int:
        return taches.archiver_journal()

    @task
    def documenter_dbt() -> int:
        return taches.documenter_dbt()

    @task(trigger_rule="all_done")            # mesurer même si une autre tâche a échoué
    def mesurer_capacite() -> dict:
        return taches.mesurer_capacite()

    nettoyage = conservation_rgpd()
    bases = [vacuum.override(task_id=f"vacuum_{base}")(f"novashop_{base}") for base in ("oltp", "olap")]
    nettoyage >> bases                         # VACUUM après les anonymisations éventuelles
    [*bases, purger_rejets(), archiver_journal(), documenter_dbt()] >> mesurer_capacite()


novashop_maintenance()
