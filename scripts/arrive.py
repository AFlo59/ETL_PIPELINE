#!/usr/bin/env python3
"""Simule l'arrivée d'un lot : copie ses CSV dans sources/<lot>/, puis dépose le témoin _READY.

    python scripts/arrive.py lot1                 # depuis data/lot1/
    python scripts/arrive.py 2                    # depuis data/lot2/
    python scripts/arrive.py tests/fixtures/lot_entete_casse --sans-temoin

Le témoin est écrit EN DERNIER : le pipeline ne prend jamais un lot en cours de copie.
Sans témoin (--sans-temoin), le lot n'est traité que si on le demande explicitement
(paramètre « lot » du DAG novashop_etl1_csv_oltp).
Bibliothèque standard uniquement : fonctionne sous Windows, WSL et Linux.
"""
from __future__ import annotations

import argparse
import shutil
import sys
from datetime import datetime
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
TEMOIN = "_READY"


def dossier_source(argument: str) -> Path:
    chemin = Path(argument)
    if chemin.is_dir():
        return chemin.resolve()
    nom = argument if argument.startswith("lot") else f"lot{argument}"
    if (RACINE / "data" / nom).is_dir():
        return RACINE / "data" / nom
    sys.exit(f"Lot introuvable : {argument!r} (ni un dossier, ni data/{nom}).")


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Simule l'arrivée d'un lot dans sources/.")
    parser.add_argument("lot", help="lot1, 2, ou chemin d'un dossier de CSV")
    parser.add_argument("--sans-temoin", action="store_true", help="ne pas déposer _READY")
    parser.add_argument("--force", action="store_true", help="remplacer un lot déjà arrivé")
    args = parser.parse_args()

    source = dossier_source(args.lot)
    cible = RACINE / "sources" / source.name
    if cible.exists() and not args.force:
        sys.exit(f"sources/{source.name} existe déjà (--force pour le remplacer).")
    (cible / TEMOIN).unlink(missing_ok=True)        # le lot redevient « incomplet » pendant la copie
    cible.mkdir(parents=True, exist_ok=True)
    fichiers = sorted(source.glob("*.csv"))
    if not fichiers:
        sys.exit(f"Aucun fichier CSV dans {source}.")
    for fichier in fichiers:
        shutil.copy2(fichier, cible / fichier.name)
    if not args.sans_temoin:
        (cible / TEMOIN).write_text(datetime.now().isoformat(timespec="seconds") + "\n", encoding="utf-8")
    print(f"Lot {source.name} arrivé dans sources/{source.name}/ : {', '.join(f.name for f in fichiers)}"
          + ("" if args.sans_temoin else f" + {TEMOIN}"))


if __name__ == "__main__":
    main()
