"""Intégrité des DAG : import sans erreur, structure et garde-fous attendus."""
from __future__ import annotations

from pathlib import Path

import pytest

from novashop.alertes import alerte_slack
from novashop.etl2.copie import TABLES
from novashop.etl2.dbt_runner import PHASES_DBT

DAGS = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag

    # Airflow 3.4 : plus de paramètre include_examples (les exemples suivent LOAD_EXAMPLES=false)
    return DagBag(dag_folder=str(DAGS))


def test_aucune_erreur_d_import(dagbag):
    assert dagbag.import_errors == {}


def test_etl1_structure(dagbag):
    dag = dagbag.dags["novashop_etl1_csv_oltp"]
    assert dag.max_active_runs == 1                                   # un seul lot à la fois
    assert dag.default_args["on_failure_callback"] is alerte_slack    # alerte sur chaque tâche
    assert {t.task_id for t in dag.tasks} == {
        "detecter_lot", "valider_fichiers", "charger_categories", "charger_produits",
        "charger_clients", "charger_ventes", "declencher_etl2", "cloturer_lot", "signaler_echec_lot",
    }
    # ordre imposé par les clés étrangères
    assert "charger_categories" in dag.get_task("charger_produits").upstream_task_ids
    assert {"charger_produits", "charger_clients"} <= dag.get_task("charger_ventes").upstream_task_ids
    assert dag.get_task("valider_fichiers").retries == 0
    assert dag.get_task("cloturer_lot").trigger_rule == "none_failed"
    assert dag.get_task("signaler_echec_lot").trigger_rule == "one_failed"


def test_etl1_attend_l_etl2(dagbag):
    dag = dagbag.dags["novashop_etl1_csv_oltp"]
    declencher = dag.get_task("declencher_etl2")
    assert declencher.trigger_dag_id == "novashop_etl2_oltp_olap"
    assert declencher.wait_for_completion                            # le lot suivant attend l'entrepôt
    assert declencher.trigger_rule == "none_failed"                  # lot 1 : ventes « skipped »
    assert not declencher.on_failure_callback                        # l'alerte vient de l'ETL 2
    assert "charger_ventes" in declencher.upstream_task_ids
    assert "declencher_etl2" in dag.get_task("cloturer_lot").upstream_task_ids
    assert "declencher_etl2" in dag.get_task("signaler_echec_lot").upstream_task_ids


def test_etl2_structure(dagbag):
    dag = dagbag.dags["novashop_etl2_oltp_olap"]
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is False                       # sinon l'ETL 1 attendrait sans fin
    assert dag.default_args["on_failure_callback"] is alerte_slack
    phases = list(PHASES_DBT)
    assert phases == ["dbt_test_sources", "dbt_snapshot", "dbt_run", "dbt_test"]
    assert dag.get_task("dbt_test_sources").upstream_task_ids == {f"copier_{t}" for t in TABLES}
    for amont, aval in zip(phases, phases[1:]):                      # tests des sources AVANT le snapshot
        assert dag.get_task(aval).upstream_task_ids == {amont}


def test_supervision_structure(dagbag):
    dag = dagbag.dags["novashop_supervision_sla"]
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation is False                       # supervise dès le démarrage
    assert dag.default_args["on_failure_callback"] is alerte_slack
    assert dag.get_task("verifier_slo").upstream_task_ids == {"ingerer_etl_log", "ingerer_backup_log"}
    # décalé de l'ETL 1 (HH:00) et des sauvegardes (HH:30, HH:45) : journaux complets
    assert dag.timetable.expression == "50 * * * *"


def test_acquittement_sans_alerte(dagbag):
    dag = dagbag.dags["novashop_acquitter_incident"]
    assert not dag.default_args.get("on_failure_callback")            # une faute de frappe n'ouvre pas d'incident
    assert {"incident_id", "par"} <= set(dag.params)


def test_maintenance_structure(dagbag):
    dag = dagbag.dags["novashop_maintenance"]
    assert dag.timetable.expression == "20 5 * * 0"                   # dimanche, après les restaurations
    assert dag.default_args["on_failure_callback"] is alerte_slack
    assert {"vacuum_oltp", "vacuum_olap"} <= dag.get_task("conservation_rgpd").downstream_task_ids
    assert dag.get_task("mesurer_capacite").trigger_rule == "all_done"
    assert len(dag.get_task("mesurer_capacite").upstream_task_ids) == 5
