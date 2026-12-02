#!/usr/bin/env python3
"""Déclenche un DAG, attend la fin de l'exécution et affiche l'état de chaque tâche.

    python scripts/lancer_dag.py novashop_etl1_csv_oltp
    python scripts/lancer_dag.py novashop_etl1_csv_oltp --lot lot2     # paramètre « lot »
    python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=3 -p par=alice

Passe par la CLI Airflow du conteneur airflow-apiserver (docker compose exec) : fonctionne
sous Windows comme sous Linux, sans make. Le DAG est réactivé s'il était en pause.
Code de sortie : 0 si l'exécution réussit, 1 sinon.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent


def airflow(*args: str) -> str:
    resultat = subprocess.run(
        ["docker", "compose", "exec", "-T", "airflow-apiserver", "airflow", *args],
        cwd=RACINE, capture_output=True, text=True, encoding="utf-8",
    )
    if resultat.returncode != 0:
        sys.exit(f"airflow {' '.join(args)} a échoué :\n{resultat.stderr.strip()[-800:]}")
    return resultat.stdout


def json_dans(sortie: str):
    """La CLI écrit parfois des lignes de journal avant le JSON (« … [info] creating dag run … ») :
    on garde la dernière ligne qui est un JSON valide."""
    for ligne in reversed(sortie.splitlines()):
        ligne = ligne.strip()
        if ligne.startswith(("[", "{")):
            try:
                return json.loads(ligne)
            except json.JSONDecodeError:
                continue
    return []


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Déclenche un DAG et attend la fin de l'exécution.")
    parser.add_argument("dag_id")
    parser.add_argument("--lot", help="valeur du paramètre « lot » (ex. lot2)")
    parser.add_argument("-p", "--param", action="append", default=[], metavar="CLE=VALEUR",
                        help="paramètre du DAG, répétable (ex. -p incident_id=3 -p par=alice)")
    parser.add_argument("--delai", type=int, default=900, help="attente maximale en secondes (900)")
    args = parser.parse_args()

    airflow("dags", "unpause", args.dag_id)
    commande = ["dags", "trigger", args.dag_id, "--output", "json"]
    conf = {}
    for param in args.param:            # plus simple à taper que du JSON, notamment sous PowerShell
        cle, egal, valeur = param.partition("=")
        if not egal or not cle:
            sys.exit(f"Paramètre mal formé : {param!r} (attendu CLE=VALEUR)")
        conf[cle] = int(valeur) if valeur.lstrip("-").isdigit() else valeur
    if args.lot:
        conf["lot"] = args.lot
    if conf:
        commande += ["--conf", json.dumps(conf)]
    declenche = json_dans(airflow(*commande))
    run_id = (declenche[0] if isinstance(declenche, list) else declenche)["dag_run_id"]
    print(f"{args.dag_id} : exécution {run_id} déclenchée"
          + (f" ({', '.join(f'{cle}={valeur}' for cle, valeur in conf.items())})" if conf else ""))

    etat, debut = None, time.monotonic()
    while time.monotonic() - debut < args.delai:
        runs = json_dans(airflow("dags", "list-runs", args.dag_id, "--output", "json"))
        etat = next((r.get("state") for r in runs if r.get("run_id") == run_id), None)
        if etat in ("success", "failed"):
            break
        time.sleep(3)
    print(f"État de l'exécution : {etat} ({time.monotonic() - debut:.0f} s)")

    for t in sorted(json_dans(airflow("tasks", "states-for-dag-run", args.dag_id, run_id, "--output", "json")),
                    key=lambda t: t.get("start_date") or ""):
        print(f"  {t.get('task_id', '?'):<22} {t.get('state') or '-'}")
    sys.exit(0 if etat == "success" else 1)


if __name__ == "__main__":
    main()
