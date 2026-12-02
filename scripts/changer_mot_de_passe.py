#!/usr/bin/env python3
"""Rotation du mot de passe d'un compte de service : génère un nouveau secret dans .env.

    python scripts/changer_mot_de_passe.py svc_airflow

Met à jour la variable du compte et les connexions Airflow qui l'utilisent, sans jamais
afficher le mot de passe. Ensuite, appliquer le changement :
    docker compose run --rm airflow-cli python bootstrap/bootstrap.py   # ALTER ROLE … PASSWORD
    docker compose up -d --wait                                         # conteneurs avec le nouveau .env
Bibliothèque standard uniquement.
"""
from __future__ import annotations

import argparse
import secrets
import sys
from pathlib import Path

ENV = Path(__file__).resolve().parent.parent / ".env"
COMPTES = {
    "svc_airflow": "SVC_AIRFLOW_PASSWORD",
    "svc_backup": "SVC_BACKUP_PASSWORD",
    "svc_restore": "SVC_RESTORE_PASSWORD",
    "svc_grafana": "SVC_GRAFANA_PASSWORD",
}


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Génère un nouveau mot de passe pour un compte de service.")
    parser.add_argument("compte", choices=sorted(COMPTES))
    args = parser.parse_args()

    variable = COMPTES[args.compte]
    lignes = ENV.read_text(encoding="utf-8").splitlines()
    ancien = next((l.split("=", 1)[1] for l in lignes if l.startswith(f"{variable}=")), "")
    if not ancien:
        sys.exit(f"{variable} absente ou vide dans .env : lancer d'abord scripts/init_env.py.")
    nouveau = secrets.token_hex(24)

    modifiees = []
    for i, ligne in enumerate(lignes):
        cle = ligne.split("=", 1)[0]
        if cle == variable or (cle.startswith("AIRFLOW_CONN_") and f":{ancien}@" in ligne):
            lignes[i] = ligne.replace(ancien, nouveau)
            modifiees.append(cle)
    ENV.write_text("\n".join(lignes) + "\n", encoding="utf-8", newline="\n")
    print(f"Nouveau mot de passe généré pour {args.compte} ; variables mises à jour : {', '.join(modifiees)}.")
    print("Pour l'appliquer :")
    print("  docker compose run --rm airflow-cli python bootstrap/bootstrap.py")
    print("  docker compose up -d --wait")


if __name__ == "__main__":
    main()
