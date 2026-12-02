"""ETL 2 sur les vraies bases : copie OLTP → raw (transaction annulée à la fin) et lanceur dbt."""
from __future__ import annotations

import os

import pytest
from psycopg import sql

from novashop.etl2.copie import TABLES, colonnes, copier_table

pytestmark = pytest.mark.skipif(not os.environ.get("AIRFLOW_CONN_NOVASHOP_OLTP"),
                                reason="bases inaccessibles (lancer dans le conteneur airflow-cli)")


@pytest.fixture
def connexions():
    from novashop.db import connecter

    with connecter("novashop_oltp") as source, connecter("novashop_olap", autocommit=True) as cible:
        with cible.transaction(force_rollback=True):        # raw retrouve son contenu après le test
            yield source, cible


def empreinte(conn, schema: str, table: str, liste: list[str], cle: str) -> str:
    """Empreinte md5 du contenu de la table, sur les colonnes de l'OLTP."""
    return conn.execute(sql.SQL("SELECT md5(coalesce(string_agg(row({})::text, ',' ORDER BY {}), '')) FROM {}.{}").format(
        sql.SQL(", ").join(map(sql.Identifier, liste)), sql.Identifier(cle), sql.Identifier(schema), sql.Identifier(table),
    )).fetchone()[0]


def test_copie_conforme(connexions):
    source, cible = connexions
    cles = {"categories": "categorie_id", "produits": "produit_id", "clients": "client_id", "ventes": "vente_id"}
    for table in TABLES:
        attendu = source.execute(sql.SQL("SELECT count(*) FROM public.{}").format(sql.Identifier(table))).fetchone()[0]
        assert copier_table(source, cible, table) == attendu
        liste = colonnes(source, table)                     # même contenu, colonne par colonne
        assert empreinte(cible, "raw", table, liste, cles[table]) == empreinte(source, "public", table, liste, cles[table])


def test_lanceur_dbt():
    from novashop.etl2.dbt_runner import executer

    execution = executer(["debug"])
    assert execution.reussie, execution.sortie[-2000:]
    assert "All checks passed" in execution.sortie
