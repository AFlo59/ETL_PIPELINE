"""Journal des exécutions dbt : lignes produites à partir de run_results.json et de manifest.json."""
from __future__ import annotations

from datetime import datetime

from novashop.config import FUSEAU
from novashop.etl2.journal_dbt import lignes_journal, nettoyer_message, resume_echec

DEBUT = datetime(2026, 12, 1, 12, 0, tzinfo=FUSEAU)
MANIFEST = {
    "sources": {"source.novashop.oltp.clients": {"relation_name": '"olap"."raw"."clients"'}},
    "nodes": {
        "snapshot.novashop.snap_clients": {"relation_name": '"olap"."snapshots"."snap_clients"',
                                           "depends_on": {"nodes": ["source.novashop.oltp.clients"]}},
        "model.novashop.dim_client": {"relation_name": '"olap"."marts"."dim_client"',
                                      "depends_on": {"nodes": ["snapshot.novashop.snap_clients"]}},
        "test.novashop.unique_dim_client_client_sk.6b3a": {"depends_on": {"nodes": ["model.novashop.dim_client"]}},
        "test.novashop.montant_coherent": {"depends_on": {"nodes": ["model.novashop.dim_client"]}},
    },
}


def resultat(unique_id: str, status: str, **autres) -> dict:
    return {"unique_id": unique_id, "status": status,
            "timing": [{"name": "execute", "started_at": "2026-12-01T11:00:01Z", "completed_at": "2026-12-01T11:00:03Z"}],
            **autres}


def test_une_ligne_par_noeud():
    (ligne,) = lignes_journal(
        [resultat("model.novashop.dim_client", "success", relation_name='"olap"."marts"."dim_client"', message="SELECT 595")],
        MANIFEST, "novashop_etl2_oltp_olap", "dbt_run", DEBUT, {"olap.marts.dim_client": 595},
    )
    assert (ligne.pipeline, ligne.etape) == ("novashop_etl2_oltp_olap", "dbt_run")
    assert (ligne.fichier_entree, ligne.cible) == ("olap.snapshots.snap_clients", "olap.marts.dim_client")
    assert (ligne.lignes_traitees, ligne.statut, ligne.message) == (595, "ok", "SELECT 595")
    assert ligne.heure_debut.hour == 12 and ligne.heure_fin.second == 3       # 11:00 UTC = 12:00 à Paris


def test_tests_synthese_puis_un_ligne_par_echec():
    synthese, echec = lignes_journal(
        [resultat("test.novashop.unique_dim_client_client_sk.6b3a", "pass"),
         resultat("test.novashop.montant_coherent", "fail", failures=3, message="Got 3 results, configured to fail if != 0")],
        MANIFEST, "novashop_etl2_oltp_olap", "dbt_test", DEBUT, {},
    )
    assert (synthese.lignes_traitees, synthese.lignes_rejetees, synthese.statut) == (1, 1, "error")
    assert (echec.cible, echec.lignes_rejetees, echec.statut) == ("test montant_coherent", 3, "error")
    assert echec.fichier_entree == "olap.marts.dim_client"


def test_message_sans_detail_postgresql():
    message = 'duplicate key value violates unique constraint "pk" DETAIL: Key (email)=(lea@example.com) already exists.'
    assert nettoyer_message(message) == 'duplicate key value violates unique constraint "pk"'


def test_resume_echec_nomme_les_noeuds():
    texte = resume_echec(["test", "--select", "path:tests"], [resultat("test.novashop.montant_coherent", "fail")], "")
    assert texte == "dbt test : 1 en échec : montant_coherent"
