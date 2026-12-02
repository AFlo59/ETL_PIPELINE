"""Supervision : lecture des journaux, détection des dépassements, messages d'alerte."""
from __future__ import annotations

from decimal import Decimal

from novashop.supervision import sli


def mesure(code: str, respecte: bool, valeur=Decimal("90.0"), unite="%", sens=">=", cible=95) -> dict:
    return {"code": code, "indicateur": code, "valeur": valeur, "unite": unite, "sens": sens,
            "cible": Decimal(cible), "respecte": respecte, "detail": "détail"}


def test_alerte_au_passage_au_rouge_seulement():
    mesures = [mesure("a", False), mesure("b", False), mesure("c", True), mesure("d", False)]
    precedents = {"a": True, "b": False, "c": False}            # d : jamais mesuré
    assert [m["code"] for m in sli.nouveaux_depassements(precedents, mesures)] == ["a", "d"]
    assert [m["code"] for m in sli.retablis(precedents, mesures)] == ["c"]


def test_formats_lisibles():
    assert sli.formater(Decimal("95.0"), "%") == "95 %"
    assert sli.formater(Decimal("12.5"), "h") == "12,5 h"
    assert sli.formater(None, "h") == "aucune donnée"
    texte = sli.resume_mesure(mesure("age", False, Decimal("30.0"), "h", "<=", 26))
    assert texte == "age : 30 h (cible ≤ 26 h ; détail)"


def test_message_de_depassement():
    texte = sli.message_depassement(mesure("fraicheur_lots", False), 4)
    assert "objectif de service non tenu" in texte and "90 % (cible ≥ 95 %" in texte
    assert "incident n° 4" in texte and "novashop_acquitter_incident" in texte


def test_lecture_jusqu_a_la_derniere_ligne_complete(tmp_path):
    journal = tmp_path / "backup_log.csv"
    assert sli.lire_journal(journal) == b""                          # fichier absent
    journal.write_bytes(b"horodatage,operation\n2026-12-01,sauvegarde\n2026-12-02,sauve")
    assert sli.lire_journal(journal) == b"horodatage,operation\n2026-12-01,sauvegarde\n"   # ligne en cours ignorée
    assert sli.lire_journal(journal, tmp_path / "verrou").endswith(b"sauvegarde\n")


def test_colonnes_des_journaux():
    assert sli.JOURNAUX["backup_log"][1][0] == "horodatage"
    assert sli.JOURNAUX["etl_log"][1][:3] == ["date_traitement", "pipeline", "etape"]
