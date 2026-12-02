"""Journal des traitements, registre des lots et alerte Slack."""
from __future__ import annotations

import csv
from datetime import datetime
from types import SimpleNamespace

import pytest

from novashop import alertes, journal
from novashop.alertes import alerte_slack, message_alerte
from novashop.journal import COLONNES, EtapeIgnoree, etape_journalisee, resume_erreur
from novashop.lots import choisir_lot, lots_prets


# --- Journal -----------------------------------------------------------------

def test_journal_statuts_ok_skip_error(tmp_path, monkeypatch):
    monkeypatch.setattr(journal, "VERROU", tmp_path / "verrou")
    chemin = tmp_path / "etl_log.csv"
    with etape_journalisee(chemin, "dag", "etape_ok", "sources/lot1/a.csv", "oltp.public.a") as ligne:
        ligne.lignes_traitees, ligne.lignes_rejetees, ligne.message = 10, 2, "inserees=10"
    with pytest.raises(EtapeIgnoree):
        with etape_journalisee(chemin, "dag", "etape_skip", "sources/lot1/b.csv", "oltp.public.b"):
            raise EtapeIgnoree("fichier absent")
    with pytest.raises(ValueError):
        with etape_journalisee(chemin, "dag", "etape_error", "sources/lot1/c.csv", "oltp.public.c"):
            raise ValueError("connexion postgresql://svc_airflow:secret@postgres-data:5432/oltp refusée")

    with chemin.open(encoding="utf-8") as fichier:
        lignes = list(csv.DictReader(fichier))
    assert list(lignes[0]) == COLONNES                                  # colonnes du brief, en-tête unique
    assert [l["statut"] for l in lignes] == ["ok", "skip", "error"]
    assert (lignes[0]["pipeline"], lignes[0]["etape"], lignes[0]["lignes_traitees"]) == ("dag", "etape_ok", "10")
    assert "secret" not in lignes[2]["message"] and "***@" in lignes[2]["message"]   # mot de passe masqué


def test_erreur_postgresql_sans_detail():
    class ErreurPg(Exception):
        diag = SimpleNamespace(sqlstate="23505", constraint_name="clients_pkey",
                               message_primary='duplicate key value violates unique constraint "clients_pkey"')

    texte = resume_erreur(ErreurPg("... DETAIL: Key (email)=(lea@example.com) already exists."))
    assert "23505" in texte and "clients_pkey" in texte
    assert "lea@example.com" not in texte                                # le DETAIL cite des données personnelles


# --- Lots --------------------------------------------------------------------

def test_lots_prets_ordre_naturel(tmp_path):
    for nom in ("lot10", "lot2", "lot1", "brouillon"):
        (tmp_path / nom).mkdir()
    for nom in ("lot10", "lot2", "lot1"):
        (tmp_path / nom / "_READY").write_text("")
    assert [nom for nom, _ in lots_prets(tmp_path)] == ["lot1", "lot2", "lot10"]   # brouillon : pas de témoin


def test_choisir_lot():
    t = datetime(2026, 12, 1)
    prets = [("lot1", t), ("lot2", t), ("lot3", t)]
    assert choisir_lot(prets, {"lot1": "ok", "lot2": "erreur"})[0] == "lot2"      # un lot en échec est repris
    assert choisir_lot(prets, {"lot1": "ok", "lot2": "ok"})[0] == "lot3"
    assert choisir_lot(prets, {"lot1": "ok", "lot2": "ok", "lot3": "ok"}) is None


# --- Alerte Slack ------------------------------------------------------------

def test_message_nomme_pipeline_et_etape():
    texte = message_alerte("novashop_etl1_csv_oltp", "valider_fichiers", "manual__2026", 1, "FormatInvalide: x", 12)
    assert "`novashop_etl1_csv_oltp`" in texte and "`valider_fichiers`" in texte
    assert "incident n° 12" in texte and "novashop_acquitter_incident" in texte   # comment le prendre en charge


def test_sans_webhook_l_alerte_va_dans_le_log(monkeypatch, caplog):
    ouverts = []
    monkeypatch.setattr(alertes, "enregistrer_incident", lambda *args: ouverts.append(args) or 7)
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    ti = SimpleNamespace(dag_id="novashop_etl1_csv_oltp", task_id="charger_clients", run_id="r1", try_number=2)
    with caplog.at_level("WARNING"):
        alerte_slack({"ti": ti, "exception": ValueError("boom")})
    assert "SLACK_WEBHOOK_URL" in caplog.text and "`charger_clients`" in caplog.text
    assert ouverts == [("tache", "novashop_etl1_csv_oltp", "charger_clients", "r1", "ValueError: boom")]
    assert "incident n° 7" in caplog.text


def test_alerte_meme_si_l_incident_n_est_pas_enregistre(monkeypatch, caplog):
    monkeypatch.setattr(alertes, "enregistrer_incident", lambda *args: None)     # base injoignable
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    ti = SimpleNamespace(dag_id="d", task_id="t", run_id="r", try_number=1)
    with caplog.at_level("WARNING"):
        alerte_slack({"ti": ti, "exception": ValueError("boom")})
    assert "non enregistré" in caplog.text
