"""Écriture des lignes rejetées : valeurs d'origine, numéro de ligne et motif (brief §4).

Un fichier par fichier source et par traitement : rejects/<lot>/<fichier>_rejets_<horodatage>.csv.
Ces fichiers contiennent des données personnelles : accès réservé, purge à 30 jours (RGPD).
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from novashop import config


def ecrire_rejets(rejets: pd.DataFrame, lot: str, fichier: str, date_traitement: datetime) -> str | None:
    """Écrit les rejets ; renvoie le chemin relatif du fichier, ou None s'il n'y a aucun rejet."""
    if rejets.empty:
        return None
    dossier = config.REJETS / lot
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"{fichier}_rejets_{date_traitement:%Y%m%dT%H%M%S}.csv"
    rejets.assign(date_traitement=date_traitement.isoformat(timespec="seconds")).to_csv(
        chemin, index=False, encoding="utf-8", lineterminator="\n"
    )
    return chemin.relative_to(config.RACINE).as_posix()
