"""Lots de fichiers : détection dans sources/ et registre ops.lots (base olap).

Un lot est un dossier sources/<lot>/ qui contient le fichier témoin _READY, déposé en dernier.
Les lots passent un par un, dans l'ordre naturel des noms (lot2 avant lot10) : l'entrepôt doit
photographier l'OLTP après chaque lot, sinon les versions intermédiaires des clients et des
produits sont perdues (le brief attend 595 versions de clients après le lot 2, pas 550).
"""
from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

import psycopg

from novashop.config import FUSEAU, TEMOIN_LOT


def cle_naturelle(nom: str) -> list:
    """lot2 avant lot10 : les nombres comparés comme des nombres."""
    return [int(morceau) if morceau.isdigit() else morceau.lower() for morceau in re.split(r"(\d+)", nom)]


def lots_prets(dossier: Path) -> list[tuple[str, datetime]]:
    """Lots complets (témoin présent), dans l'ordre naturel, avec leur date d'arrivée."""
    lots = []
    if dossier.is_dir():
        for sous_dossier in dossier.iterdir():
            temoin = sous_dossier / TEMOIN_LOT
            if sous_dossier.is_dir() and temoin.is_file():
                lots.append((sous_dossier.name, datetime.fromtimestamp(temoin.stat().st_mtime, FUSEAU)))
    return sorted(lots, key=lambda lot: cle_naturelle(lot[0]))


def choisir_lot(prets: list[tuple[str, datetime]], statuts: dict[str, str]) -> tuple[str, datetime] | None:
    """Le plus ancien lot prêt qui n'est pas terminé : un lot en échec est repris en premier."""
    for nom, arrivee in prets:
        if statuts.get(nom) != "ok":
            return nom, arrivee
    return None


def statuts(conn: psycopg.Connection) -> dict[str, str]:
    return dict(conn.execute("SELECT lot, statut FROM ops.lots").fetchall())


def ouvrir(conn: psycopg.Connection, lot: str, arrivee: datetime, dag_run_id: str) -> None:
    conn.execute(
        """INSERT INTO ops.lots (lot, arrivee, debut, statut, dag_run_id)
           VALUES (%s, %s, now(), 'en_cours', %s)
           ON CONFLICT (lot) DO UPDATE
              SET arrivee = EXCLUDED.arrivee, debut = now(), fin = NULL,
                  statut = 'en_cours', dag_run_id = EXCLUDED.dag_run_id""",
        [lot, arrivee, dag_run_id],
    )


def cloturer(conn: psycopg.Connection, lot: str, statut: str) -> None:
    conn.execute("UPDATE ops.lots SET statut = %s, fin = now() WHERE lot = %s", [statut, lot])
