"""Maintenance hebdomadaire : rétention (rejets, journal), conservation RGPD, statistiques des
bases, documentation dbt, capacité. Fonctions sans Airflow, testables (tests/unit/test_maintenance.py).
"""
from __future__ import annotations

import csv
import os
import shutil
import time
from datetime import datetime, timedelta
from pathlib import Path

try:
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

from novashop.journal import COLONNES

RETENTION_REJETS_JOURS = 30          # rejets : données personnelles, gardées le temps de corriger la source
RETENTION_JOURNAL_JOURS = 365        # journal des traitements : un an en ligne, puis archives annuelles


def purger_rejets(dossier: Path, jours: int = RETENTION_REJETS_JOURS, maintenant: float | None = None) -> tuple[int, int]:
    """Supprime les fichiers de rejets plus anciens que `jours` et les dossiers de lot devenus vides.
    Renvoie (fichiers supprimés, fichiers conservés)."""
    limite = (maintenant or time.time()) - jours * 86400
    supprimes = conserves = 0
    for fichier in sorted(dossier.glob("*/*.csv")):
        if fichier.stat().st_mtime < limite:
            fichier.unlink()
            supprimes += 1
        else:
            conserves += 1
    for sous_dossier in dossier.iterdir() if dossier.is_dir() else []:
        if sous_dossier.is_dir() and not any(sous_dossier.iterdir()):
            sous_dossier.rmdir()
    return supprimes, conserves


def archiver_journal(journal: Path, verrou: Path, jours: int = RETENTION_JOURNAL_JOURS,
                     maintenant: datetime | None = None) -> tuple[int, int]:
    """Déplace les lignes du journal plus anciennes que `jours` vers archives/etl_log_<année>.csv.
    Sous le verrou des écrivains ; le journal est réécrit d'un coup (fichier temporaire puis
    remplacement). Renvoie (lignes archivées, lignes gardées)."""
    if not journal.is_file():
        return 0, 0
    limite = (maintenant or datetime.now().astimezone()) - timedelta(days=jours)
    with verrou.open("a") as fichier_verrou:
        if fcntl:
            fcntl.flock(fichier_verrou, fcntl.LOCK_EX)
        with journal.open(encoding="utf-8", newline="") as flux:
            lignes = list(csv.DictReader(flux))
        est_ancienne = [datetime.fromisoformat(l["date_traitement"]) < limite for l in lignes]
        anciennes = [l for l, vieille in zip(lignes, est_ancienne) if vieille]
        if not anciennes:
            return 0, len(lignes)
        archives = journal.parent / "archives"
        archives.mkdir(exist_ok=True)
        par_annee: dict[str, list[dict[str, str]]] = {}
        for ligne in anciennes:
            par_annee.setdefault(ligne["date_traitement"][:4], []).append(ligne)
        for annee, groupe in par_annee.items():
            cible = archives / f"etl_log_{annee}.csv"
            neuf = not cible.exists()
            with cible.open("a", encoding="utf-8", newline="") as flux:
                ecrivain = csv.DictWriter(flux, COLONNES, lineterminator="\n")
                if neuf:
                    ecrivain.writeheader()
                ecrivain.writerows(groupe)
        gardees = [l for l, vieille in zip(lignes, est_ancienne) if not vieille]
        temporaire = journal.with_suffix(".tmp")
        with temporaire.open("w", encoding="utf-8", newline="") as flux:
            ecrivain = csv.DictWriter(flux, COLONNES, lineterminator="\n")
            ecrivain.writeheader()
            ecrivain.writerows(gardees)
        os.replace(temporaire, journal)
    return len(anciennes), len(gardees)


def taille_dossier(dossier: Path) -> int:
    return sum(f.stat().st_size for f in dossier.rglob("*") if f.is_file()) if dossier.is_dir() else 0


def copier_documentation(source: Path, cible: Path) -> int:
    """Copie la documentation statique de dbt (un seul fichier HTML) ; renvoie sa taille."""
    cible.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, cible)
    return cible.stat().st_size
