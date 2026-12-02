"""Journal des exécutions dbt (brief §7), à partir de run_results.json et de manifest.json.

- Snapshots et modèles : une ligne par nœud. fichier_entree = les relations lues (parents),
  cible = la relation écrite, lignes_traitees = son volume après l'exécution.
- Tests : une ligne de synthèse (réussis / en échec), plus une ligne par test en échec.
Fonctions pures, testables sans dbt ni base (tests/unit/test_journal_dbt.py).
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from novashop.config import FUSEAU
from novashop.journal import LigneJournal, masquer_secrets

STATUTS = {
    "success": "ok", "pass": "ok", "warn": "ok", "no-op": "ok", "reused": "ok",
    "skipped": "skip",
    "error": "error", "fail": "error", "runtime error": "error",
}


def relation(nom: str | None) -> str:
    """'"olap"."marts"."dim_client"' → 'olap.marts.dim_client'."""
    return (nom or "").replace('"', "")


def statut(resultat: dict[str, Any]) -> str:
    return STATUTS.get(str(resultat.get("status")), "error")


def est_test(resultat: dict[str, Any]) -> bool:
    return str(resultat.get("unique_id", "")).startswith("test.")


def nom_court(unique_id: str) -> str:
    """'test.novashop.unique_dim_client_client_sk.6b3a…' → 'unique_dim_client_client_sk'."""
    morceaux = unique_id.split(".")
    return morceaux[2] if len(morceaux) > 2 else unique_id


def nettoyer_message(message: Any) -> str:
    """Message dbt sur une ligne, sans secret et sans le DETAIL de PostgreSQL (il cite des valeurs)."""
    texte = " ".join(str(message or "").split()).split("DETAIL:")[0].strip()
    return masquer_secrets(texte)[:300]


def horaires(resultat: dict[str, Any], defaut: datetime) -> tuple[datetime, datetime]:
    etapes = [t for t in resultat.get("timing") or [] if t.get("started_at") and t.get("completed_at")]
    if not etapes:
        return defaut, defaut
    return (datetime.fromisoformat(etapes[0]["started_at"]).astimezone(FUSEAU),
            datetime.fromisoformat(etapes[-1]["completed_at"]).astimezone(FUSEAU))


def relations_parentes(unique_id: str, manifest: dict[str, Any]) -> str:
    noeud = manifest.get("nodes", {}).get(unique_id, {})
    parents = []
    for parent in noeud.get("depends_on", {}).get("nodes", []):
        definition = manifest.get("sources", {}).get(parent) or manifest.get("nodes", {}).get(parent) or {}
        if nom := relation(definition.get("relation_name")):
            parents.append(nom)
    return " + ".join(parents) or "-"


def lignes_journal(resultats: list[dict[str, Any]], manifest: dict[str, Any], pipeline: str, etape: str,
                   date_traitement: datetime, volumes: dict[str, int]) -> list[LigneJournal]:
    lignes = []
    for r in (r for r in resultats if not est_test(r)):
        debut, fin = horaires(r, date_traitement)
        cible = relation(r.get("relation_name")) or nom_court(r["unique_id"])
        lignes.append(LigneJournal(
            date_traitement, pipeline, etape, relations_parentes(r["unique_id"], manifest), cible,
            heure_debut=debut, heure_fin=fin,
            lignes_traitees=volumes.get(cible, (r.get("adapter_response") or {}).get("rows_affected") or 0),
            statut=statut(r), message=nettoyer_message(r.get("message")),
        ))

    tests = [r for r in resultats if est_test(r)]
    if tests:
        en_echec = [r for r in tests if statut(r) == "error"]
        avertissements = sum(1 for r in tests if r.get("status") == "warn")
        bornes = [horaires(r, date_traitement) for r in tests]
        lignes.append(LigneJournal(
            date_traitement, pipeline, etape, "olap", f"({len(tests)} tests dbt)",
            heure_debut=min(d for d, _ in bornes), heure_fin=max(f for _, f in bornes),
            lignes_traitees=len(tests) - len(en_echec), lignes_rejetees=len(en_echec),
            statut="error" if en_echec else "ok",
            message=f"{len(tests) - len(en_echec)} réussis, {len(en_echec)} en échec, {avertissements} avertissement(s)",
        ))
        for r in en_echec:
            debut, fin = horaires(r, date_traitement)
            lignes.append(LigneJournal(
                date_traitement, pipeline, etape, relations_parentes(r["unique_id"], manifest),
                f"test {nom_court(r['unique_id'])}", heure_debut=debut, heure_fin=fin,
                lignes_rejetees=int(r.get("failures") or 0), statut="error",
                message=nettoyer_message(r.get("message")),
            ))
    return lignes


def resume_echec(arguments: list[str], resultats: list[dict[str, Any]], sortie: str) -> str:
    """Pour l'exception (et donc l'alerte) : les nœuds en échec, sinon la fin de la sortie de dbt."""
    en_echec = [nom_court(r["unique_id"]) for r in resultats if statut(r) == "error"]
    commande = "dbt " + " ".join(arguments[:1])
    if en_echec:
        return f"{commande} : {len(en_echec)} en échec : {', '.join(en_echec[:8])}"
    lignes = [l for l in sortie.splitlines() if l.strip()]
    return f"{commande} : {nettoyer_message(' '.join(lignes[-3:]))}"
