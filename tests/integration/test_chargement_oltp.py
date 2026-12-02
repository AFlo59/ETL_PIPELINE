"""Chargement dans l'OLTP, sur la vraie base, dans une transaction annulée à la fin du test.

Vérifie l'upsert conditionnel (idempotence, date_traitement conservée) et l'insertion seule des
ventes. Les identifiants de test (900001…) ne touchent pas les données des lots.
"""
from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal

import pandas as pd
import pytest

from novashop.config import FUSEAU
from novashop.etl1.chargement import charger
from novashop.etl1.regles import COLONNES_SORTIE

pytestmark = pytest.mark.skipif(not os.environ.get("AIRFLOW_CONN_NOVASHOP_OLTP"),
                                reason="base OLTP inaccessible (lancer dans le conteneur airflow-cli)")
LOT1 = datetime(2026, 1, 1, 10, 0, tzinfo=FUSEAU)
LOT2 = datetime(2026, 1, 2, 10, 0, tzinfo=FUSEAU)


def table(nom: str, *lignes) -> pd.DataFrame:
    return pd.DataFrame(list(lignes), columns=COLONNES_SORTIE[nom])


@pytest.fixture
def conn():
    from novashop.db import connecter

    with connecter("novashop_oltp", autocommit=True) as connexion:
        with connexion.transaction(force_rollback=True):      # rien n'est conservé
            yield connexion


def test_upsert_conditionnel(conn):
    lot1 = table("categories", (900001, "Test A", datetime(2024, 1, 1)), (900002, "Test B", datetime(2024, 1, 1)))
    assert vars(charger(conn, "categories", lot1, LOT1)) == {"inserees": 2, "mises_a_jour": 0, "inchangees": 0, "ignorees": 0}
    assert charger(conn, "categories", lot1, LOT2).inchangees == 2          # relance : rien ne change

    lot2 = table("categories", (900001, "Test A", datetime(2024, 1, 1)), (900002, "Test B renommée", datetime(2024, 6, 1)))
    bilan = charger(conn, "categories", lot2, LOT2)
    assert (bilan.inserees, bilan.mises_a_jour, bilan.inchangees) == (0, 1, 1)

    dates = dict(conn.execute(
        "SELECT categorie_id, date_traitement FROM public.categories WHERE categorie_id >= 900001").fetchall())
    assert dates == {900001: LOT1, 900002: LOT2}      # date_traitement = lot qui a écrit la ligne en dernier


def test_ventes_insertion_seule(conn):
    charger(conn, "categories", table("categories", (900001, "Test", datetime(2024, 1, 1))), LOT1)
    charger(conn, "produits", table("produits", (900001, "Produit test", 900001, Decimal("10.00"), datetime(2024, 1, 1))), LOT1)
    charger(conn, "clients", table("clients", (900001, "TEST", "Test", "test@example.com", None, "1 rue Test",
                                               "Testville", "01000", date(2000, 1, 1), datetime(2024, 1, 1))), LOT1)
    ventes = table("ventes", (900000001, date(2024, 1, 15), 900001, 900001, 2, Decimal("20.00")))
    assert charger(conn, "ventes", ventes, LOT1).inserees == 1
    relance = charger(conn, "ventes", ventes, LOT2)
    assert (relance.inserees, relance.ignorees) == (0, 1)                   # ON CONFLICT DO NOTHING
