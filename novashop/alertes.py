"""Alertes Slack et registre des incidents (ops.incidents).

- `alerte_slack` : posée en on_failure_callback dans les default_args de chaque DAG, elle part
  une fois les retries épuisés. Elle enregistre un incident, puis envoie un message qui nomme
  le pipeline (dag_id), l'étape (task_id) et le numéro d'incident à acquitter.
- `envoyer_slack` : sert aussi à la supervision (objectif de service dépassé).

Tant que SLACK_WEBHOOK_URL est vide dans .env, le message est seulement écrit dans le log de
la tâche. Un message ne contient jamais de donnée personnelle ni de secret.
"""
from __future__ import annotations

import logging
import os
from typing import Any

from novashop.config import CONN_OLAP, CONN_SLACK
from novashop.journal import resume_erreur

log = logging.getLogger(__name__)

ACQUITTEMENT = "novashop_acquitter_incident"     # DAG qui enregistre la prise en charge


def consigne_acquittement(incident_id: int | None) -> str:
    if incident_id is None:
        return "• incident : non enregistré (base olap injoignable ?), voir le log de la tâche"
    return (f"• incident n° {incident_id} : à prendre en charge sous 4 h ouvrées avec le DAG "
            f"`{ACQUITTEMENT}` (incident_id = {incident_id})")


def message_alerte(dag_id: str, task_id: str, run_id: str, essai: Any, erreur: str,
                   incident_id: int | None = None) -> str:
    return (
        ":rotating_light: *NovaShop : échec d'une étape*\n"
        f"• pipeline : `{dag_id}`\n"
        f"• étape : `{task_id}`\n"
        f"• exécution : `{run_id}` (essai {essai})\n"
        f"• erreur : {erreur}\n"
        + consigne_acquittement(incident_id)
    )


def envoyer_slack(texte: str) -> bool:
    """Envoie le message sur Slack ; sans webhook configuré, l'écrit seulement dans le log."""
    if not os.environ.get("SLACK_WEBHOOK_URL", "").strip():
        log.warning("Alerte Slack non envoyée (SLACK_WEBHOOK_URL vide dans .env) :\n%s", texte)
        return False
    try:
        from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

        SlackWebhookHook(slack_webhook_conn_id=CONN_SLACK).send_text(texte)
        log.info("Alerte Slack envoyée")
        return True
    except Exception as exc:  # une alerte qui échoue ne doit pas masquer l'erreur d'origine
        log.error("Envoi de l'alerte Slack impossible : %s", resume_erreur(exc))
        return False


def ouvrir_incident(conn, origine: str, pipeline: str, etape: str, dag_run_id: str | None, resume: str) -> int:
    return conn.execute(
        """INSERT INTO ops.incidents (origine, pipeline, etape, dag_run_id, alerte_at, resume)
           VALUES (%s, %s, %s, %s, now(), %s) RETURNING incident_id""",
        [origine, pipeline, etape, dag_run_id, resume[:300]],
    ).fetchone()[0]


def enregistrer_incident(origine: str, pipeline: str, etape: str, dag_run_id: str | None, resume: str) -> int | None:
    """Ouvre un incident dans ops.incidents ; None si la base est injoignable (l'alerte part quand même)."""
    try:
        from novashop.db import connecter

        with connecter(CONN_OLAP, autocommit=True) as conn:
            return ouvrir_incident(conn, origine, pipeline, etape, dag_run_id, resume)
    except Exception as exc:
        log.error("Incident non enregistré dans ops.incidents : %s", resume_erreur(exc))
        return None


def alerte_slack(context: dict[str, Any]) -> None:
    ti = context["ti"]
    erreur = resume_erreur(context.get("exception")) or "voir le log de la tâche"
    incident_id = enregistrer_incident("tache", ti.dag_id, ti.task_id, ti.run_id, erreur)
    envoyer_slack(message_alerte(ti.dag_id, ti.task_id, ti.run_id, getattr(ti, "try_number", "?"),
                                 erreur, incident_id))
