#!/usr/bin/env python3
"""Vide les données de la chaîne pour la rejouer depuis le début, sans toucher à la structure.

    docker compose run --rm airflow-cli python bootstrap/vider_donnees.py          # demande confirmation
    docker compose run --rm airflow-cli python bootstrap/vider_donnees.py --oui    # sans confirmation

Vide oltp.public.* (dont le registre des effacements RGPD), olap.raw.* et olap.ops.lots ; supprime les tables et vues construites par dbt
(schémas snapshots, staging, marts : l'historique SCD2 est donc perdu) ; retire les lots de
sources/ et les rejets ; archive le journal etl_log.csv dans logs_etl/archives/.
Garde les rôles, les droits, les tables créées par le bootstrap, et Airflow avec son historique.
Tourne sous le compte svc_airflow (rôle engineer), propriétaire de tous ces objets.
"""
from __future__ import annotations

import argparse
import shutil
import sys

from novashop import config
from novashop.db import connecter
from novashop.journal import maintenant

SQL_OLTP = "TRUNCATE public.ventes, public.clients, public.produits, public.categories, public.rgpd_effacements"
SQL_OLAP = """
TRUNCATE raw.ventes, raw.clients, raw.produits, raw.categories, ops.lots;
DO $$
DECLARE objet record;
BEGIN
    -- les vues d'abord, puis les tables construites par dbt
    FOR objet IN SELECT table_schema, table_name, table_type FROM information_schema.tables
                 WHERE table_schema IN ('snapshots', 'staging', 'marts') ORDER BY table_type DESC
    LOOP
        EXECUTE format('DROP %s IF EXISTS %I.%I CASCADE',
                       CASE objet.table_type WHEN 'VIEW' THEN 'VIEW' ELSE 'TABLE' END,
                       objet.table_schema, objet.table_name);
    END LOOP;
END $$;
"""


def vider_dossier(dossier) -> int:
    """Supprime les sous-dossiers (lots, rejets) en gardant .gitkeep ; renvoie leur nombre."""
    sous_dossiers = [d for d in dossier.iterdir() if d.is_dir()] if dossier.is_dir() else []
    for sous_dossier in sous_dossiers:
        shutil.rmtree(sous_dossier)
    return len(sous_dossiers)


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Vide les données de la chaîne (structure conservée).")
    parser.add_argument("--oui", action="store_true", help="ne pas demander de confirmation")
    args = parser.parse_args()
    if not args.oui:
        reponse = input("Vider l'OLTP, raw, l'historique dbt, les lots de sources/ et les rejets ? [o/N] ")
        if reponse.strip().lower() != "o":
            sys.exit("Abandon : rien n'a été modifié.")

    with connecter(config.CONN_OLTP, autocommit=True) as conn:
        conn.execute(SQL_OLTP)
    print("  oltp : categories, produits, clients, ventes et registre des effacements RGPD vidés")
    with connecter(config.CONN_OLAP, autocommit=True) as conn:
        conn.execute(SQL_OLAP)
    print("  olap : raw et ops.lots vidés ; snapshots, staging et marts supprimés")

    print(f"  sources/ : {vider_dossier(config.SOURCES)} lot(s) retiré(s)")
    print(f"  rejects/ : {vider_dossier(config.REJETS)} dossier(s) supprimé(s)")
    if config.JOURNAL.is_file():
        archives = config.JOURNAL.parent / "archives"
        archives.mkdir(exist_ok=True)
        archive = archives / f"etl_log_{maintenant():%Y%m%dT%H%M%S}.csv"
        config.JOURNAL.rename(archive)
        print(f"  journal archivé : logs_etl/archives/{archive.name}")
    print("Données vidées : rejouer les lots avec scripts/arrive.py puis l'ETL.")


if __name__ == "__main__":
    main()
