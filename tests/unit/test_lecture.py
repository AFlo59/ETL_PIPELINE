"""Lecture des CSV : tout reste du texte, l'en-tête est contrôlé, la source peut évoluer sans tout casser."""
from __future__ import annotations

from pathlib import Path

import pytest

from novashop.etl1.lecture import FormatInvalide, lire_csv

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def test_code_postal_lu_en_texte():
    df = lire_csv(FIXTURES / "lot_anomalies" / "clients.csv", "clients")
    assert "06000" in set(df["code_postal"])          # un entier aurait donné 6000


def test_numero_de_ligne():
    df = lire_csv(FIXTURES / "lot_anomalies" / "clients.csv", "clients")
    assert list(df.columns)[0] == "num_ligne" and df["num_ligne"].iloc[0] == 2   # ligne 1 = en-tête


def test_colonne_manquante_refusee():
    with pytest.raises(FormatInvalide, match="libelle"):
        lire_csv(FIXTURES / "lot_entete_casse" / "categories.csv", "categories")


def test_colonne_en_trop_ignoree(tmp_path):
    fichier = tmp_path / "categories.csv"
    fichier.write_text("categorie_id,libelle,updated_at,commentaire\n1,Maison,2024-01-02 03:05:06,x\n", encoding="utf-8")
    df = lire_csv(fichier, "categories")
    assert "commentaire" not in df.columns
    assert df.attrs["colonnes_ignorees"] == ["commentaire"]


def test_bom_accepte(tmp_path):
    fichier = tmp_path / "categories.csv"
    fichier.write_bytes("﻿categorie_id,libelle,updated_at\n1,Maison,2024-01-02 03:05:06\n".encode("utf-8"))
    assert list(lire_csv(fichier, "categories")["categorie_id"]) == ["1"]


def test_fichier_non_utf8_refuse(tmp_path):
    fichier = tmp_path / "categories.csv"
    fichier.write_bytes("categorie_id,libelle,updated_at\n1,Décoration,2024-01-02 03:05:06\n".encode("latin-1"))
    with pytest.raises(FormatInvalide, match="UTF-8"):
        lire_csv(fichier, "categories")
