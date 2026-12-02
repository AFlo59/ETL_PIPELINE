"""Sauvegardes (étape 5) : planification cron, scripts et règle de rétention, sans base de données.

Les vraies sauvegardes et restaurations demandent pg_dump 18 : elles sont vérifiées dans le
conteneur backup (test_restauration.sh, verifier_cron.sh) et par scripts/e2e.py.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import time
from pathlib import Path

import pytest

DOSSIER = Path(__file__).resolve().parents[2] / "scripts" / "backup"
SCRIPTS = sorted(DOSSIER.glob("*.sh"))
JOUR = 86_400

pytestmark = pytest.mark.skipif(not DOSSIER.is_dir(), reason="scripts/backup non monté")


def taches_cron() -> dict[str, str]:
    """Commande (script + argument) → planification (5 premiers champs), pour chaque ligne active."""
    taches = {}
    for ligne in (DOSSIER / "crontab").read_text(encoding="utf-8").splitlines():
        if not ligne.strip() or ligne.lstrip().startswith("#") or re.match(r"^[A-Z_]+=", ligne):
            continue
        champs = ligne.split()
        script = next(c for c in champs if c.endswith(".sh"))
        argument = champs[champs.index(script) + 1]
        taches[f"{Path(script).name} {argument if not argument.startswith('>') else ''}".strip()] = " ".join(champs[:5])
    return taches


def test_crontab_lisible_par_cron():
    contenu = (DOSSIER / "crontab").read_bytes()
    assert b"\r" not in contenu, "fins de ligne CRLF : cron les refuse"
    assert contenu.endswith(b"\n"), "cron ignore une dernière ligne sans saut de ligne"
    assert b"PATH=/usr/lib/postgresql/18/bin" in contenu, "cron ne transmet pas le PATH du conteneur"


def test_complete_et_partielle_a_des_frequences_differentes():
    taches = taches_cron()
    assert taches["sauvegarde.sh complete"] == "30 2 * * *"          # chaque nuit
    assert taches["sauvegarde.sh partielle"] == "45 */6 * * *"       # toutes les 6 heures
    assert {"test_restauration.sh complete", "test_restauration.sh partielle", "purge.sh"} <= set(taches)
    for planification in taches.values():   # jamais à l'heure pile, où l'ETL 1 cherche un lot
        assert planification.split()[0] not in {"0", "*"}


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda s: s.name)
def test_scripts_sans_mot_de_passe_et_robustes(script):
    contenu = script.read_text(encoding="utf-8")
    assert "\r" not in contenu
    for interdit in ("PGPASSWORD", "--password", "postgresql://"):
        assert interdit not in contenu, f"{interdit} dans {script.name} : le mot de passe vient du seul .pgpass"
    if script.name != "commun.sh":       # commun.sh est sourcé, jamais exécuté
        assert contenu.startswith("#!/usr/bin/env bash\n")
        assert "set -euo pipefail" in contenu
        assert '. "$(dirname "$0")/commun.sh"' in contenu


def creer(dossier: Path, nom: str, age_jours: float) -> Path:
    fichier = dossier / nom
    fichier.write_bytes(b"x")
    (dossier / f"{nom}.sha256").write_text("empreinte\n")
    horodatage = time.time() - age_jours * JOUR
    os.utime(fichier, (horodatage, horodatage))
    return fichier


@pytest.mark.skipif(shutil.which("flock") is None, reason="flock absent")
def test_purge_applique_la_retention_et_garde_les_plus_recentes(tmp_path):
    complet, partiel = tmp_path / "full", tmp_path / "partial"
    complet.mkdir()
    partiel.mkdir()
    # complètes (14 jours) : la 3e plus récente a 20 jours, mais elle est protégée
    for age in (1, 5, 20, 30, 40):
        creer(complet, f"olap_complete_{age:03d}.dump", age)
    # partielles (7 jours) : les 3 plus récentes sont protégées, celle de 3 jours est encore valide
    for age in (0.5, 1, 2, 3, 8, 9):
        creer(partiel, f"olap_snapshots_{age:05.1f}.dump", age)
    environnement = {**os.environ, "DOSSIER_SAUVEGARDES": str(tmp_path)}

    simulation = subprocess.run(["bash", str(DOSSIER / "purge.sh"), "--simulation"],
                                env=environnement, capture_output=True, text=True)
    assert simulation.returncode == 0, simulation.stderr
    assert simulation.stdout.count("serait supprimée") == 4
    assert len(list(complet.glob("*.dump"))) == 5, "la simulation ne doit rien supprimer"

    purge = subprocess.run(["bash", str(DOSSIER / "purge.sh")], env=environnement, capture_output=True, text=True)
    assert purge.returncode == 0, purge.stderr
    assert sorted(f.name for f in complet.iterdir()) == [
        "olap_complete_001.dump", "olap_complete_001.dump.sha256",
        "olap_complete_005.dump", "olap_complete_005.dump.sha256",
        "olap_complete_020.dump", "olap_complete_020.dump.sha256",
    ]
    assert sorted(f.name for f in partiel.glob("*.dump")) == [
        "olap_snapshots_000.5.dump", "olap_snapshots_001.0.dump",
        "olap_snapshots_002.0.dump", "olap_snapshots_003.0.dump",
    ]
    journal = (tmp_path / "backup_log.csv").read_text(encoding="utf-8").splitlines()
    assert journal[0] == "horodatage,operation,type,fichier,taille_octets,duree_s,statut,message"
    assert [l.split(",")[1:3] + [l.split(",")[6]] for l in journal[1:]] == [
        ["purge", "complete", "ok"], ["purge", "partielle", "ok"]]
