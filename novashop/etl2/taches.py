"""Tâches Airflow de l'ETL 2 : copie OLTP → raw et phases dbt, chacune journalisée (brief §7)."""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from airflow.sdk import get_current_context
from psycopg import sql

from novashop import config
from novashop.db import connecter
from novashop.etl2 import copie, dbt_runner, journal_dbt
from novashop.journal import LigneJournal, ajouter_ligne, etape_journalisee, maintenant


class EchecDbt(Exception):
    """Une phase dbt a échoué : le message nomme les nœuds en échec (repris dans l'alerte)."""


def _contexte() -> tuple[str, str]:
    ti = get_current_context()["ti"]
    return ti.dag_id, ti.task_id


def copier(table: str, lot: str | None) -> int:
    """Recopie oltp.public.<table> dans olap.raw.<table> (une ligne de journal)."""
    pipeline, etape = _contexte()
    with etape_journalisee(config.JOURNAL, pipeline, etape, f"oltp.public.{table}", f"olap.raw.{table}") as ligne:
        with connecter(config.CONN_OLTP) as source, connecter(config.CONN_OLAP, autocommit=True) as cible:
            ligne.lignes_traitees = copie.copier_table(source, cible, table)
        ligne.message = "copie complète" + (f" (lot {lot})" if lot else "")
    return ligne.lignes_traitees


def _volumes(relations: list[str]) -> dict[str, int]:
    """Nombre de lignes de chaque relation olap.<schéma>.<table> après la phase."""
    volumes = {}
    with connecter(config.CONN_OLAP, autocommit=True) as conn:
        for nom in relations:
            _, schema, table = nom.split(".")
            volumes[nom] = conn.execute(
                sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table))
            ).fetchone()[0]
    return volumes


def phase_dbt(phase: str) -> dict[str, Any]:
    """Lance une phase dbt (PHASES_DBT), journalise chaque nœud, échoue si un nœud échoue."""
    pipeline, etape = _contexte()
    debut = maintenant()
    execution = dbt_runner.executer(dbt_runner.PHASES_DBT[phase])
    print(execution.sortie)                                    # visible dans le log de la tâche
    fichier_manifest = execution.dossier / "target" / "manifest.json"
    manifest = json.loads(fichier_manifest.read_text(encoding="utf-8")) if fichier_manifest.is_file() else {}

    relations = [journal_dbt.relation(r.get("relation_name")) for r in execution.resultats
                 if not journal_dbt.est_test(r) and r.get("relation_name") and journal_dbt.statut(r) == "ok"]
    lignes = journal_dbt.lignes_journal(execution.resultats, manifest, pipeline, etape, debut, _volumes(relations))
    if not lignes:   # dbt a échoué avant de produire des résultats (ex. erreur de compilation)
        lignes = [LigneJournal(debut, pipeline, etape, "olap", "(dbt)", heure_debut=debut,
                               heure_fin=maintenant(), statut="ok" if execution.reussie else "error",
                               message=journal_dbt.resume_echec(execution.commande, [], execution.sortie))]
    for ligne in lignes:
        ajouter_ligne(config.JOURNAL, ligne)

    if not execution.reussie:     # les artefacts restent dans execution.dossier pour l'analyse
        raise EchecDbt(journal_dbt.resume_echec(execution.commande, execution.resultats, execution.sortie))
    shutil.rmtree(execution.dossier, ignore_errors=True)
    return {"noeuds": len(execution.resultats)}
