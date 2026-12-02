"""Règles du brief §4, une par une, sur le lot d'anomalies fabriqué (tests/fixtures/lot_anomalies).

Chaque ligne de ces fichiers enfreint une règle précise : on vérifie le motif de chaque rejet
(clé : numéro de la ligne dans le fichier) et les valeurs normalisées des lignes gardées.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from novashop.etl1.lecture import lire_csv
from novashop.etl1.regles import (
    transformer_categories, transformer_clients, transformer_produits, transformer_ventes,
)

ANOMALIES = Path(__file__).resolve().parents[1] / "fixtures" / "lot_anomalies"
JOUR = date(2026, 12, 1)


def lire(fichier: str) -> pd.DataFrame:
    return lire_csv(ANOMALIES / f"{fichier}.csv", fichier)


def motifs(resultat) -> dict[int, str]:
    """{numéro de ligne : motif} des lignes rejetées."""
    return dict(zip(resultat.rejets["num_ligne"], resultat.rejets["motif_rejet"]))


def test_categories():
    r = transformer_categories(lire("categories"))
    valides = r.valides.set_index("categorie_id")
    assert valides.loc[1, "libelle"] == "Vêtements femme"          # espaces superflus retirés
    assert valides.loc[3, "libelle"] == "Jardin et extérieur"      # doublon : version la plus récente
    assert motifs(r) == {
        3: "libellé vide",
        4: "categorie_id invalide",
        5: "doublon categorie_id (version plus ancienne)",
        7: "updated_at invalide",
    }


def test_produits():
    r = transformer_produits(lire("produits"), categories_existantes={1, 3})
    valides = r.valides.set_index("produit_id")
    assert valides.loc[1, "prix"] == Decimal("38.34")
    assert valides.loc[6, "prix"] == Decimal("60.00")              # décimal à 2 chiffres (59,999 arrondi)
    prix_invalide = "prix invalide (décimal strictement positif attendu)"
    assert motifs(r) == {
        3: prix_invalide,                                          # 0
        4: prix_invalide,                                          # négatif
        5: prix_invalide,                                          # non numérique
        6: "catégorie inexistante",                                # clé étrangère vers categories
        8: prix_invalide,                                          # NaN
        9: prix_invalide,                                          # 0,004 arrondi à 0,00
    }


def test_clients():
    r = transformer_clients(lire("clients"), aujourd_hui=JOUR)
    valides = r.valides.set_index("client_id")
    dupont = valides.loc[1]                                        # version la plus récente, nettoyée
    assert (dupont["nom"], dupont["prenom"], dupont["email"]) == ("DUPONT", "Jean-Pierre", "jean.dupont@example.com")
    assert dupont["adresse"] == "12 rue de la Paix"
    assert pd.isna(dupont["telephone"])                            # vide → NULL, sans rejet
    assert dupont["updated_at"] == datetime(2024, 3, 1, 9, 0)
    assert dupont["date_naissance"] == date(1980, 5, 17)
    durand = valides.loc[8]
    assert (durand["prenom"], durand["code_postal"]) == ("Manon", "06000")   # le 0 initial est conservé
    cp_invalide = "code_postal invalide (5 chiffres attendus)"
    assert motifs(r) == {
        2: "doublon client_id (version plus ancienne)",
        4: "email invalide",
        5: cp_invalide,                                            # « 6000 » : le 0 a été perdu en amont
        6: cp_invalide,                                            # « 75A01 »
        7: "date_naissance invalide",                              # 1985-13-45
        8: "updated_at invalide",
        9: "nom manquant",
        11: "client_id invalide",
        12: "date_naissance invalide",                             # dans le futur
    }


def test_ventes():
    r = transformer_ventes(lire("ventes"), clients_existants={1, 8},
                           prix_produits={1: Decimal("38.34"), 6: Decimal("60.00")}, aujourd_hui=JOUR)
    valides = r.valides.set_index("vente_id")
    assert sorted(valides.index) == [1, 3, 10]
    assert valides.loc[3, "montant"] == Decimal("76.69")           # écart de 0,01 : dans la tolérance
    assert valides.loc[1, "date_vente"] == date(2024, 1, 15)
    quantite_invalide = "quantité invalide (entier > 0 attendu)"
    assert motifs(r) == {
        3: "montant incohérent (quantité × prix, tolérance 0,01)",  # écart de 0,02
        5: "date_vente dans le futur",
        6: "date_vente invalide",                                  # 30 février
        7: "client inexistant",
        8: "produit inexistant",
        9: quantite_invalide,                                      # 0
        10: quantite_invalide,                                     # 1.5
        12: "doublon vente_id dans le fichier",
        13: "montant invalide",
    }


@pytest.mark.parametrize("fichier", ["categories", "produits", "clients", "ventes"])
def test_aucune_ligne_perdue(fichier):
    """Lignes valides + lignes rejetées = lignes lues, quoi qu'il arrive."""
    brut = lire(fichier)
    references = {
        "produits": {"categories_existantes": {1, 3}},
        "clients": {"aujourd_hui": JOUR},
        "ventes": {"clients_existants": {1, 8}, "prix_produits": {1: Decimal("38.34")}, "aujourd_hui": JOUR},
    }.get(fichier, {})
    transformation = {"categories": transformer_categories, "produits": transformer_produits,
                      "clients": transformer_clients, "ventes": transformer_ventes}[fichier]
    r = transformation(brut, **references)
    assert len(r.valides) + len(r.rejets) == len(brut)
    assert set(r.rejets.columns) >= set(brut.columns) | {"motif_rejet"}   # rejets : valeurs d'origine + motif
