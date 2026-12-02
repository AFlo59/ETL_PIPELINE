"""Supervision sur la vraie base olap : rechargement des journaux, heures ouvrées, indicateurs,
droits du compte Grafana. Rien n'est conservé (tables temporaires, transactions annulées)."""
from __future__ import annotations

import json
import os
import re
from pathlib import Path

import psycopg
import pytest

from novashop.supervision import sli

pytestmark = pytest.mark.skipif(not os.environ.get("AIRFLOW_CONN_NOVASHOP_OLAP"),
                                reason="bases inaccessibles (lancer dans le conteneur airflow-cli)")
TABLEAU = Path(__file__).resolve().parents[2] / "docker" / "grafana" / "dashboards" / "novashop_sla.json"


@pytest.fixture
def olap():
    from novashop.db import connecter

    with connecter("novashop_olap", autocommit=True) as conn:
        yield conn


@pytest.fixture
def grafana():
    """Connexion avec le compte du tableau de bord (rôle analyst)."""
    with psycopg.connect(host="postgres-data", dbname="olap", user="svc_grafana",
                         password=os.environ["SVC_GRAFANA_PASSWORD"], connect_timeout=10, autocommit=True) as conn:
        yield conn


def test_rechargement_complet_et_controle_de_l_en_tete(olap):
    olap.execute("CREATE TEMP TABLE essai (horodatage timestamptz, statut text, message text)")
    colonnes = ["horodatage", "statut", "message"]
    csv = b'horodatage,statut,message\n2026-12-01T02:30:00+01:00,ok,"15 tables"\n2026-12-01 08:45:00,error,\n'
    assert sli.recharger_table(olap, "pg_temp.essai", colonnes, csv) == 2
    assert sli.recharger_table(olap, "pg_temp.essai", colonnes, csv) == 2          # rejouable : pas de doublon
    heure = olap.execute("SELECT to_char(horodatage AT TIME ZONE 'Europe/Paris', 'HH24:MI') "
                         "FROM essai WHERE statut = 'error'").fetchone()[0]
    assert heure == "08:45"                                                          # heure locale sans fuseau
    with pytest.raises(psycopg.errors.BadCopyFileFormat):                            # en-tête inattendu
        sli.recharger_table(olap, "pg_temp.essai", colonnes, b"date,statut,message\nx,ok,\n")
    assert olap.execute("SELECT count(*) FROM essai").fetchone()[0] == 2              # ancienne copie intacte


@pytest.mark.parametrize("debut, fin, heures", [
    ("2026-12-04 17:00", "2026-12-07 10:00", 2),       # vendredi 17 h → lundi 10 h
    ("2026-12-05 10:00", "2026-12-06 20:00", 0),       # week-end
    ("2026-12-02 08:00", "2026-12-02 20:00", 9),       # une journée complète
    ("2026-12-02 11:00", "2026-12-02 11:30", 0.5),
])
def test_heures_ouvrees(olap, debut, fin, heures):
    valeur = olap.execute("SELECT extract(epoch FROM ops.duree_ouvree(%s::timestamp AT TIME ZONE 'Europe/Paris', "
                          "%s::timestamp AT TIME ZONE 'Europe/Paris')) / 3600", [debut, fin]).fetchone()[0]
    assert float(valeur) == heures


def test_un_indicateur_par_objectif(olap):
    mesures = sli.mesurer(olap)
    assert len(mesures) == olap.execute("SELECT count(*) FROM ops.slo").fetchone()[0] == 11
    assert all(isinstance(m["respecte"], bool) for m in mesures)


def test_incident_ouvert_puis_pris_en_charge(olap):
    from novashop.alertes import ouvrir_incident

    with olap.transaction(force_rollback=True):
        numero = ouvrir_incident(olap, "tache", "dag_essai", "etape_essai", "run", "ValueError: essai")
        etat = olap.execute("SELECT etat, dans_les_temps FROM ops.v_incidents WHERE incident_id = %s",
                            [numero]).fetchone()
        assert etat == ("ouvert", False)


def test_toutes_les_requetes_du_tableau_de_bord(grafana):
    """Chaque requête de Grafana s'exécute avec svc_grafana (macros remplacées)."""
    tableau = json.loads(TABLEAU.read_text(encoding="utf-8"))
    for panneau in tableau["panels"]:
        for cible in panneau.get("targets", []):
            requete = re.sub(r"\$__timeFilter\((\w+)\)", r"\1 > now() - interval '30 days'", cible["rawSql"])
            grafana.execute(requete).fetchall()


def test_grafana_en_lecture_seule_et_sans_donnees_personnelles(grafana):
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        grafana.execute("INSERT INTO ops.incidents (pipeline, etape, alerte_at) VALUES ('x', 'y', now())")
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        grafana.execute("SELECT count(*) FROM raw.clients")
    assert grafana.execute("SELECT count(*) FROM ops.reconciliation()").fetchone()[0] == 4   # comptages seulement
