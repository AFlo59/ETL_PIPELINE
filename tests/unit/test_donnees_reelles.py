"""Les lots réels du brief donnent exactement les volumes du profilage (plan d'architecture, §2)."""
from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from novashop.etl1.lecture import lire_csv
from novashop.etl1.regles import (
    transformer_categories, transformer_clients, transformer_produits, transformer_ventes,
)

DATA = Path(__file__).resolve().parents[2] / "data"
JOUR = date(2026, 12, 1)
pytestmark = pytest.mark.skipif(not (DATA / "lot1").is_dir(), reason="dossier data/ absent")


def traiter_lot(lot: str) -> dict[str, tuple[int, int]]:
    """{fichier: (valides, rejetées)}, en enchaînant les fichiers comme le DAG (clés étrangères)."""
    def lire(fichier):
        return lire_csv(DATA / lot / f"{fichier}.csv", fichier)

    categories = transformer_categories(lire("categories"))
    produits = transformer_produits(lire("produits"), set(categories.valides["categorie_id"]))
    clients = transformer_clients(lire("clients"), JOUR)
    volumes = {nom: (len(r.valides), len(r.rejets))
               for nom, r in (("categories", categories), ("produits", produits), ("clients", clients))}
    if (DATA / lot / "ventes.csv").is_file():
        prix = dict(zip(produits.valides["produit_id"], produits.valides["prix"]))
        ventes = transformer_ventes(lire("ventes"), set(clients.valides["client_id"]), prix, JOUR)
        volumes["ventes"] = (len(ventes.valides), len(ventes.rejets))
    return volumes


def test_lot1():
    assert traiter_lot("lot1") == {"categories": (8, 0), "produits": (80, 0), "clients": (500, 2)}


def test_lot2():
    assert traiter_lot("lot2") == {"categories": (9, 0), "produits": (85, 0), "clients": (550, 3), "ventes": (5000, 0)}


def test_rejets_des_lots_reels_sont_des_doublons():
    clients = transformer_clients(lire_csv(DATA / "lot2" / "clients.csv", "clients"), JOUR)
    assert set(clients.rejets["motif_rejet"]) == {"doublon client_id (version plus ancienne)"}
    assert sorted(clients.rejets["client_id"].astype(int)) == [33, 410, 520]
