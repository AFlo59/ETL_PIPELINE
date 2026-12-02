"""Prise en charge d'une alerte : enregistre qui la prend et quand (ops.incidents).

Chaque alerte Slack donne son numéro d'incident. La personne qui la prend en charge déclenche
ce DAG depuis l'interface (« Trigger » avec formulaire) ou en ligne de commande :

    python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=3 -p par=alice

Le délai entre l'alerte et la prise en charge, en heures ouvrées, alimente l'indicateur
« Alertes prises en charge à temps » (objectif : moins de 4 h ouvrées).
"""
from __future__ import annotations

import pendulum
from airflow.sdk import Param, dag, task

from novashop.supervision import taches


@dag(
    dag_id="novashop_acquitter_incident",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    is_paused_upon_creation=False,
    default_args={"retries": 0},              # pas d'alerte : une faute de frappe n'est pas un incident
    params={
        "incident_id": Param(type="integer", minimum=1, title="Numéro d'incident",
                             description="Donné par l'alerte Slack, ou colonne « n° » du tableau de bord."),
        "par": Param(type="string", minLength=1, title="Pris en charge par", description="Prénom de la personne."),
        "commentaire": Param(None, type=["null", "string"], title="Commentaire",
                             description="Facultatif : première analyse, action prévue."),
    },
    tags=["novashop", "supervision"],
    doc_md=__doc__,
)
def novashop_acquitter_incident():
    @task
    def acquitter(params=None) -> str:
        return taches.acquitter(int(params["incident_id"]), params["par"], params.get("commentaire"))

    acquitter()


novashop_acquitter_incident()
