"""RGPD sur les vraies bases : export, anonymisation partout, contrôle. Tout est annulé à la fin
(transactions extérieures en force_rollback ; rejets dans un dossier temporaire)."""
from __future__ import annotations

import os

import pytest

from novashop import rgpd

pytestmark = pytest.mark.skipif(not os.environ.get("AIRFLOW_CONN_NOVASHOP_OLTP"),
                                reason="bases inaccessibles (lancer dans le conteneur airflow-cli)")


@pytest.fixture
def bases():
    from novashop.db import connecter

    with connecter("novashop_oltp", autocommit=True) as oltp, connecter("novashop_olap", autocommit=True) as olap:
        with oltp.transaction(force_rollback=True), olap.transaction(force_rollback=True):
            yield oltp, olap


def client_a_deux_versions(olap) -> int:
    ligne = olap.execute("SELECT client_id FROM snapshots.snap_clients s WHERE client_id NOT IN "
                         "(SELECT client_id FROM raw.clients WHERE email LIKE 'anonyme-%%') "
                         "GROUP BY 1 HAVING count(*) = 2 ORDER BY 1 LIMIT 1").fetchone()
    if ligne is None:
        pytest.skip("aucun client à deux versions (lancer d'abord les lots 1 et 2)")
    return ligne[0]


def test_export_puis_effacement_complet(bases, tmp_path):
    oltp, olap = bases
    client_id = client_a_deux_versions(olap)
    export = rgpd.exporter(oltp, olap, client_id, tmp_path)
    assert len(export["production (oltp.clients)"]) == 1
    assert len(export["historique (snapshots.snap_clients)"]) == 2               # l'ancienne adresse aussi

    bilan = rgpd.anonymiser(oltp, olap, client_id, "TEST", dossier_rejets=tmp_path)
    assert bilan["snapshots.snap_clients"] == 2 and bilan["oltp.clients"] == 1
    assert set(rgpd.controler(oltp, olap, client_id, tmp_path).values()) == {0}  # plus rien de lisible
    assert client_id in rgpd.clients_effaces(oltp)
    # les ventes restent rattachées au client : les statistiques ne changent pas
    assert oltp.execute("SELECT count(*) FROM public.ventes WHERE client_id = %s", [client_id]).fetchone()[0] == \
        len(export["achats (oltp.ventes)"])


def test_client_inconnu(bases, tmp_path):
    oltp, olap = bases
    with pytest.raises(LookupError):
        rgpd.anonymiser(oltp, olap, 99999999, "TEST", dossier_rejets=tmp_path)


def test_conservation(bases):
    oltp, _ = bases
    assert rgpd.candidats_conservation(oltp) == []                               # données de 2024-2025
    assert len(rgpd.candidats_conservation(oltp, ans=0)) > 0                     # la règle sélectionne bien
