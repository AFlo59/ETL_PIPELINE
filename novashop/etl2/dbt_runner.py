"""Lancement de dbt (projet dbt/novashop) avec les identifiants de la connexion Airflow novashop_olap.

    docker compose run --rm airflow-cli python -m novashop.etl2.dbt_runner snapshot
    docker compose run --rm airflow-cli python -m novashop.etl2.dbt_runner test --select source:oltp

dbt tourne dans son propre environnement virtuel (/opt/airflow/dbt-venv). Les identifiants lui
sont passés par variables d'environnement (le projet dbt ne contient aucun secret). Ses
artefacts (run_results.json…) et ses logs vont dans un dossier propre à chaque exécution.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from novashop import config

DBT = Path(os.environ.get("NOVASHOP_DBT", "/opt/airflow/dbt-venv/bin/dbt"))
PROJET = config.RACINE / "dbt" / "novashop"

# Les 4 phases de l'entrepôt, dans l'ordre (mise à jour manuelle et DAG de l'ETL 2).
#   1. tests des sources AVANT le snapshot : une source douteuse créerait de fausses versions
#      dans l'historique. « cautious » : seulement les tests dont TOUS les parents sont des sources
#      (la réconciliation OLTP/OLAP, qui dépend aussi du fait, attend la phase 4).
#   4. tous les autres tests : snapshots, marts et tests singuliers (dossier tests/).
PHASES_DBT: dict[str, list[str]] = {
    "dbt_test_sources": ["test", "--select", "source:oltp", "--indirect-selection", "cautious"],
    "dbt_snapshot": ["snapshot"],
    "dbt_run": ["run"],
    "dbt_test": ["test", "--select", "path:snapshots", "path:models/marts", "path:tests"],
}


@dataclass
class ExecutionDbt:
    commande: list[str]
    code_retour: int
    sortie: str
    dossier: Path
    resultats: list[dict[str, Any]] = field(default_factory=list)   # run_results.json → results

    @property
    def reussie(self) -> bool:
        return self.code_retour == 0


def variables_connexion(conn_id: str = config.CONN_OLAP) -> dict[str, str]:
    from airflow.sdk import BaseHook   # import local : le reste du package se passe d'Airflow

    c = BaseHook.get_connection(conn_id)
    return {"DBT_HOST": c.host, "DBT_USER": c.login, "DBT_PASSWORD": c.password, "DBT_DBNAME": c.schema}


def executer(arguments: list[str], dossier: Path | None = None) -> ExecutionDbt:
    """Lance `dbt <arguments>` et renvoie la sortie et les résultats (sans lever d'exception)."""
    dossier = dossier or Path(tempfile.mkdtemp(prefix="dbt_"))
    environnement = {
        **os.environ,
        **variables_connexion(),
        "DBT_PROJECT_DIR": str(PROJET),
        "DBT_PROFILES_DIR": str(PROJET),
        "DBT_TARGET_PATH": str(dossier / "target"),
        "DBT_LOG_PATH": str(dossier / "logs"),
        "DBT_USE_COLORS": "false",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    commande = [str(DBT), *arguments]
    processus = subprocess.run(commande, cwd=PROJET, env=environnement, capture_output=True, text=True)
    execution = ExecutionDbt(commande[1:], processus.returncode, processus.stdout + processus.stderr, dossier)
    fichier = dossier / "target" / "run_results.json"
    if fichier.is_file():
        execution.resultats = json.loads(fichier.read_text(encoding="utf-8")).get("results", [])
    return execution


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    execution = executer(sys.argv[1:])
    print(execution.sortie)
    sys.exit(execution.code_retour)


if __name__ == "__main__":
    main()
