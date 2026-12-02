"""Contrôle de l'infrastructure NovaShop.

Vérifie de bout en bout que le scheduler exécute bien une tâche (LocalExecutor et API
d'exécution d'Airflow 3) et que les connexions Airflow `novashop_oltp` et
`novashop_olap` fonctionnent avec le compte de service `svc_airflow`, qui doit
travailler sous le rôle `engineer`. À déclencher à la main après le bootstrap.
"""
from __future__ import annotations

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task


@dag(
    dag_id="novashop_controle_connexions",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    tags=["novashop", "controle"],
    doc_md=__doc__,
)
def novashop_controle_connexions():
    @task
    def controler(conn_id: str) -> dict[str, str]:
        base, session, role, version = PostgresHook(postgres_conn_id=conn_id).get_first(
            "SELECT current_database(), session_user, current_user, current_setting('server_version')"
        )
        print(f"{conn_id} : base={base}, compte={session}, rôle courant={role}, PostgreSQL {version}")
        if role != "engineer":
            raise RuntimeError(f"{conn_id} : rôle courant {role!r}, 'engineer' attendu (relancer le bootstrap)")
        return {"base": base, "compte": session, "role": role, "postgresql": version}

    controler.override(task_id="controler_oltp")("novashop_oltp")
    controler.override(task_id="controler_olap")("novashop_olap")


novashop_controle_connexions()
