"""Journal des traitements (brief §7) : une ligne par fichier traité dans logs_etl/etl_log.csv.

Toutes les étapes passent par le gestionnaire de contexte `etape_journalisee`, qui mesure la
durée, fixe le statut (ok, skip ou error) et écrit la ligne même quand l'étape échoue.
Indépendant d'Airflow : le pipeline (dag_id) et l'étape (task_id) sont fournis par l'appelant.
"""
from __future__ import annotations

import csv
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

try:  # verrou de fichier : disponible sous Linux (conteneurs), absent sous Windows
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

from novashop.config import FUSEAU

COLONNES = [
    "date_traitement", "pipeline", "etape", "fichier_entree", "cible", "heure_debut",
    "heure_fin", "duree_s", "lignes_traitees", "lignes_rejetees", "statut", "message",
]
# Verrou dans le système de fichiers du conteneur : avec le LocalExecutor, toutes les tâches
# tournent dans le même conteneur, et un verrou sur le disque monté (Windows) serait incertain.
VERROU = Path(os.environ.get("NOVASHOP_VERROU_JOURNAL", "/tmp/novashop_etl_log.lock"))


class EtapeIgnoree(Exception):
    """Étape sans objet (ex. ventes.csv absent au lot 1) : journalisée avec le statut « skip »."""


def maintenant() -> datetime:
    return datetime.now(FUSEAU)


# Mot de passe dans une URI (postgresql://compte:secret@hôte) ou dans un DSN (password=secret)
_SECRETS = [
    (re.compile(r"(\w[\w+.-]*://[^:/@\s]+:)[^@\s]+@"), r"\1***@"),
    (re.compile(r"(password\s*=\s*)\S+", re.IGNORECASE), r"\1***"),
]


def masquer_secrets(texte: str) -> str:
    for motif, remplacement in _SECRETS:
        texte = motif.sub(remplacement, texte)
    return texte


def resume_erreur(exc: BaseException | None, longueur: int = 300) -> str:
    """Message d'erreur sur une ligne, sans secret ni donnée personnelle.

    Pour une erreur PostgreSQL : code SQLSTATE, message principal et contrainte, mais jamais
    le DETAIL, qui cite les valeurs des lignes concernées (RGPD)."""
    if exc is None:
        return ""
    diag = getattr(exc, "diag", None)
    if diag is not None and getattr(diag, "message_primary", None):
        texte = f"{type(exc).__name__} [{diag.sqlstate}] {diag.message_primary}"
        if diag.constraint_name:
            texte += f" (contrainte {diag.constraint_name})"
    else:
        lignes = str(exc).strip().splitlines()
        texte = f"{type(exc).__name__}: {lignes[0] if lignes else ''}"
    return masquer_secrets(texte)[:longueur]


@dataclass
class LigneJournal:
    date_traitement: datetime
    pipeline: str
    etape: str
    fichier_entree: str
    cible: str
    heure_debut: datetime = field(default_factory=maintenant)
    heure_fin: datetime | None = None
    lignes_traitees: int = 0
    lignes_rejetees: int = 0
    statut: str = ""
    message: str = ""

    def en_csv(self) -> list[str]:
        fin = self.heure_fin or maintenant()
        return [
            self.date_traitement.isoformat(timespec="seconds"), self.pipeline, self.etape,
            self.fichier_entree, self.cible, self.heure_debut.isoformat(timespec="seconds"),
            fin.isoformat(timespec="seconds"), f"{(fin - self.heure_debut).total_seconds():.3f}",
            str(self.lignes_traitees), str(self.lignes_rejetees), self.statut,
            masquer_secrets(self.message),
        ]


def ajouter_ligne(chemin: Path, ligne: LigneJournal) -> None:
    """Ajoute une ligne au journal (et l'en-tête s'il est neuf), sous verrou exclusif."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    with VERROU.open("a") as verrou:
        if fcntl:
            fcntl.flock(verrou, fcntl.LOCK_EX)
        with chemin.open("a", encoding="utf-8", newline="") as fichier:
            fichier.seek(0, os.SEEK_END)
            ecrivain = csv.writer(fichier, lineterminator="\n")
            if fichier.tell() == 0:
                ecrivain.writerow(COLONNES)
            ecrivain.writerow(ligne.en_csv())
        # le verrou est libéré à la fermeture du fichier verrou


@contextmanager
def etape_journalisee(
    chemin: Path, pipeline: str, etape: str, fichier_entree: str, cible: str,
    date_traitement: datetime | None = None,
) -> Iterator[LigneJournal]:
    """Journalise l'étape exécutée dans le bloc `with`.

    Le bloc renseigne lignes_traitees, lignes_rejetees et message ; le statut vaut « ok »
    s'il se termine, « skip » s'il lève EtapeIgnoree, « error » pour toute autre exception.
    L'exception est toujours propagée : la tâche Airflow échoue (retries, puis alerte)."""
    ligne = LigneJournal(date_traitement or maintenant(), pipeline, etape, fichier_entree, cible)
    try:
        yield ligne
        ligne.statut = ligne.statut or "ok"
    except EtapeIgnoree as exc:
        ligne.statut, ligne.message = "skip", str(exc)
        raise
    except BaseException as exc:
        ligne.statut, ligne.message = "error", resume_erreur(exc)
        raise
    finally:
        ligne.heure_fin = maintenant()
        ajouter_ligne(chemin, ligne)
