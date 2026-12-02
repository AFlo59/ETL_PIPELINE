"""Copie de l'OLTP vers olap.raw : première étape de l'ETL 2, par COPY binaire en flux, sans pandas.

Chaque table est rechargée en entier, en une transaction (TRUNCATE + COPY) : la copie est
rejouable sans effet de bord, et un lecteur voit l'ancien contenu ou le nouveau, jamais un
mélange. Les colonnes, types et ordre de raw.<table> sont ceux de oltp.public.<table>
(bootstrap), condition de la copie binaire ; _el_loaded_at prend sa valeur par défaut.

    docker compose run --rm airflow-cli python -m novashop.etl2.copie      # les 4 tables
"""
from __future__ import annotations

import sys

import psycopg
from psycopg import sql

from novashop import config

TABLES = ("categories", "produits", "clients", "ventes")


def colonnes(conn: psycopg.Connection, table: str) -> list[str]:
    """Colonnes de oltp.public.<table>, dans l'ordre de la table."""
    lignes = conn.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position",
        [table],
    ).fetchall()
    if not lignes:
        raise LookupError(f"table oltp.public.{table} introuvable")
    return [nom for (nom,) in lignes]


def copier_table(source: psycopg.Connection, cible: psycopg.Connection, table: str) -> int:
    """Remplace le contenu de olap.raw.<table> par celui de oltp.public.<table> ; renvoie le nombre de lignes."""
    liste = sql.SQL(", ").join(map(sql.Identifier, colonnes(source, table)))
    nom = sql.Identifier(table)
    with cible.transaction():
        cible.execute(sql.SQL("TRUNCATE raw.{}").format(nom))
        with source.cursor().copy(
            sql.SQL("COPY (SELECT {} FROM public.{}) TO STDOUT (FORMAT BINARY)").format(liste, nom)
        ) as sortie, cible.cursor().copy(
            sql.SQL("COPY raw.{} ({}) FROM STDIN (FORMAT BINARY)").format(nom, liste)
        ) as entree:
            for bloc in sortie:
                entree.write(bloc)
        return cible.execute(sql.SQL("SELECT count(*) FROM raw.{}").format(nom)).fetchone()[0]


def main() -> None:
    from novashop.db import connecter

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    # Une seule transaction de lecture côté OLTP : les 4 tables forment une photo cohérente
    with connecter(config.CONN_OLTP) as source, connecter(config.CONN_OLAP, autocommit=True) as cible:
        source.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        for table in TABLES:
            print(f"  raw.{table:<11} {copier_table(source, cible, table):>6} lignes")


if __name__ == "__main__":
    main()
