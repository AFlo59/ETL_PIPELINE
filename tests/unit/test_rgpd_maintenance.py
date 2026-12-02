"""RGPD (anonymisation des lots, rejets) et maintenance (rétention des rejets, archivage du journal)."""
from __future__ import annotations

import csv
import os
import time
from datetime import date, datetime

import pandas as pd

from novashop import maintenance, rgpd
from novashop.config import FUSEAU
from novashop.journal import COLONNES


# --- RGPD ----------------------------------------------------------------------------------------

def test_valeurs_anonymes_respectent_les_contraintes():
    valeurs = rgpd.valeurs_anonymes(42)
    assert valeurs["email"] == "anonyme-42@anonyme.invalid" != rgpd.email_anonyme(43)   # pas de faux doublon
    assert valeurs["code_postal"] == "00000" and valeurs["telephone"] is None
    assert valeurs["date_naissance"] == date(1900, 1, 1)
    assert set(rgpd.valeurs_anonymes(42, ["nom", "ville", "client_id"])) == {"nom", "ville"}


def test_un_lot_ne_reintroduit_pas_un_client_efface():
    valides = pd.DataFrame({"client_id": [5, 6], "nom": ["PETIT", "MARTIN"], "email": ["a@x.fr", "b@x.fr"],
                            "telephone": ["06", None], "date_naissance": [date(1988, 5, 26), date(1990, 1, 1)]})
    anonymes, n = rgpd.anonymiser_lignes(valides, {5})
    assert n == 1
    assert anonymes.loc[0, "nom"] == "ANONYME" and anonymes.loc[0, "email"] == "anonyme-5@anonyme.invalid"
    assert pd.isna(anonymes.loc[0, "telephone"])                                 # chargé en NULL (valeur_python)
    assert anonymes.loc[0, "date_naissance"] == date(1900, 1, 1)
    assert anonymes.loc[1].tolist() == valides.loc[1].tolist()                   # les autres clients intacts
    assert valides.loc[0, "nom"] == "PETIT"                                      # l'original n'est pas modifié


def test_rejets_bruts_anonymises_en_texte():
    rejets = pd.DataFrame({"num_ligne": ["157"], "client_id": ["5"], "nom": ["Petit"], "telephone": ["06 39"],
                           "motif_rejet": ["doublon client_id (version plus ancienne)"]})
    anonymes, n = rgpd.anonymiser_lignes(rejets, {5}, texte=True)
    assert n == 1 and anonymes.loc[0, "nom"] == "ANONYME" and anonymes.loc[0, "telephone"] == ""
    assert anonymes.loc[0, "motif_rejet"].startswith("doublon")                 # le motif reste lisible
    assert rgpd.anonymiser_lignes(rejets, set())[1] == 0


def test_rejets_du_client_retires(tmp_path):
    (tmp_path / "lot1").mkdir()
    fichier = tmp_path / "lot1" / "clients_rejets_20261201T100000.csv"
    fichier.write_text("num_ligne,client_id,nom,motif_rejet\n157,5,Petit,doublon\n300,250,Durand,doublon\n",
                       encoding="utf-8")
    assert [l["nom"] for l in rgpd.rejets_du_client(tmp_path, 5)] == ["Petit"]
    assert rgpd.nettoyer_rejets(tmp_path, 5) == 1
    assert fichier.read_text(encoding="utf-8") == "num_ligne,client_id,nom,motif_rejet\n300,250,Durand,doublon\n"
    assert rgpd.nettoyer_rejets(tmp_path, 5) == 0                                # rejouable


# --- Maintenance ---------------------------------------------------------------------------------

def test_purge_des_rejets_a_30_jours(tmp_path):
    maintenant = time.time()
    for lot, age_jours in (("lot1", 45), ("lot2", 10)):
        (tmp_path / lot).mkdir()
        fichier = tmp_path / lot / "clients_rejets.csv"
        fichier.write_text("x\n", encoding="utf-8")
        os.utime(fichier, (maintenant - age_jours * 86400,) * 2)
    assert maintenance.purger_rejets(tmp_path, maintenant=maintenant) == (1, 1)
    assert not (tmp_path / "lot1").exists() and (tmp_path / "lot2" / "clients_rejets.csv").exists()


def test_archivage_du_journal_au_dela_d_un_an(tmp_path):
    journal = tmp_path / "etl_log.csv"
    with journal.open("w", encoding="utf-8", newline="") as flux:
        ecrivain = csv.writer(flux, lineterminator="\n")
        ecrivain.writerow(COLONNES)
        for jour in ("2024-06-01", "2025-12-20", "2026-12-01"):
            ecrivain.writerow([f"{jour}T10:00:00+01:00", "dag", "etape"] + ["x"] * (len(COLONNES) - 3))
    maintenant = datetime(2026, 12, 2, 12, 0, tzinfo=FUSEAU)
    assert maintenance.archiver_journal(journal, tmp_path / "verrou", maintenant=maintenant) == (1, 2)
    assert (tmp_path / "archives" / "etl_log_2024.csv").read_text(encoding="utf-8").count("\n") == 2   # en-tête + 1
    lignes = journal.read_text(encoding="utf-8").splitlines()
    assert lignes[0] == ",".join(COLONNES) and len(lignes) == 3
    assert maintenance.archiver_journal(journal, tmp_path / "verrou", maintenant=maintenant) == (0, 2)
