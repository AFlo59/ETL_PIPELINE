"""Grafana : tableau de bord et provisionnement cohérents avec les objectifs de service."""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

RACINE = Path(__file__).resolve().parents[2]
GRAFANA = RACINE / "docker" / "grafana"
SQL_SUPERVISION = RACINE / "bootstrap" / "sql" / "50_olap_supervision.sql"

pytestmark = pytest.mark.skipif(not GRAFANA.is_dir(), reason="docker/grafana non monté")


@pytest.fixture(scope="module")
def tableau() -> dict:
    return json.loads((GRAFANA / "dashboards" / "novashop_sla.json").read_text(encoding="utf-8"))


def requetes(tableau: dict) -> list[str]:
    return [t["rawSql"] for p in tableau["panels"] for t in p.get("targets", [])]


def codes_slo() -> set[str]:
    texte = SQL_SUPERVISION.read_text(encoding="utf-8")
    insertion = texte[texte.index("INSERT INTO ops.slo "):texte.index("ON CONFLICT (code)")]
    return set(re.findall(r"\(\s*'([a-z_0-9]+)',\s*\d+,", insertion))


def test_une_tuile_par_objectif(tableau):
    codes = codes_slo()
    assert len(codes) == 11
    dans_le_tableau = set(re.findall(r"code = '([a-z_0-9]+)'", "\n".join(requetes(tableau))))
    assert dans_le_tableau == codes


def test_source_de_donnees_provisionnee(tableau):
    source = (GRAFANA / "provisioning" / "datasources" / "novashop.yaml").read_text(encoding="utf-8")
    uid = re.search(r"uid:\s*(\S+)", source).group(1)
    assert {t["datasource"]["uid"] for p in tableau["panels"] for t in p.get("targets", [])} == {uid}
    assert "user: svc_grafana" in source                            # compte en lecture seule
    assert re.search(r"password:\s*\$\{SVC_GRAFANA_PASSWORD\}", source)   # aucun mot de passe en clair


def test_requetes_en_lecture_sur_ops(tableau):
    for requete in requetes(tableau):
        assert re.match(r"\s*SELECT\b", requete, re.IGNORECASE)
        assert re.findall(r"\b(?:FROM|JOIN)\s+([a-z_]+)\.", requete) == ["ops"] * len(
            re.findall(r"\b(?:FROM|JOIN)\s+[a-z_]+\.", requete))   # jamais raw, snapshots ni marts


def test_identifiant_stable(tableau):
    assert tableau["uid"] == "novashop-sla"                         # lien cité dans les alertes
    assert tableau["editable"] is False
