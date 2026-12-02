"""Mise à jour de l'entrepôt à la main : copie OLTP → raw, puis les 4 phases dbt, dans l'ordre.

    docker compose run --rm airflow-cli python -m novashop.etl2.entrepot

C'est l'enchaînement que le DAG de l'ETL 2 orchestre. S'arrête à la première phase en échec.
"""
from __future__ import annotations

import sys

from novashop.etl2 import copie
from novashop.etl2.dbt_runner import PHASES_DBT, executer


def bilan(sortie: str) -> str:
    """La ligne « Done. PASS=… » de dbt, ou la dernière ligne non vide."""
    lignes = [l.strip() for l in sortie.splitlines() if l.strip()]
    return next((l for l in reversed(lignes) if "Done." in l), lignes[-1] if lignes else "")


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    print("Copie OLTP → olap.raw")
    copie.main()
    for phase, arguments in PHASES_DBT.items():
        execution = executer(arguments)
        print(f"{phase:<17} {'ok' if execution.reussie else 'ÉCHEC'}   {bilan(execution.sortie)}")
        if not execution.reussie:
            print(execution.sortie[-4000:])
            sys.exit(1)


if __name__ == "__main__":
    main()
