"""Affiche les indicateurs de service dans le terminal (mêmes chiffres que Grafana).

    docker compose run --rm airflow-cli python -m novashop.supervision          # tableau lisible
    docker compose run --rm airflow-cli python -m novashop.supervision --json   # pour scripts/e2e.py

Les journaux ne sont rechargés dans ops que par le DAG novashop_supervision_sla (HH:50) :
le lancer d'abord pour des chiffres à jour (python scripts/lancer_dag.py novashop_supervision_sla).
"""
from __future__ import annotations

import argparse
import json
import sys

from novashop import config
from novashop.db import connecter
from novashop.supervision import sli


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Indicateurs de service NovaShop.")
    parser.add_argument("--json", action="store_true", help="sortie JSON (indicateurs et volumes des journaux)")
    args = parser.parse_args()

    with connecter(config.CONN_OLAP, autocommit=True) as conn:
        mesures = sli.mesurer(conn)
        volumes = {table: conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                   for table in ("ops.etl_log", "ops.backup_log", "ops.incidents", "ops.slo_historique")}
        derniere = conn.execute("SELECT max(mesure_at) FROM ops.slo_historique").fetchone()[0]

    if args.json:
        print(json.dumps({"indicateurs": {m["code"]: {"valeur": None if m["valeur"] is None else float(m["valeur"]),
                                                      "respecte": m["respecte"]} for m in mesures},
                          "volumes": volumes}))
        return
    for m in mesures:
        print(f"  [{'tenu    ' if m['respecte'] else 'NON TENU'}] {sli.resume_mesure(m)}")
    tenus = sum(m["respecte"] for m in mesures)
    print(f"\n{tenus}/{len(mesures)} objectifs tenus. Journaux dans ops : {volumes['ops.etl_log']} étapes, "
          f"{volumes['ops.backup_log']} opérations de sauvegarde ; dernière mesure horaire : "
          f"{derniere:%d/%m %H:%M}." if derniere else "aucune mesure horaire pour l'instant.")


if __name__ == "__main__":
    main()
