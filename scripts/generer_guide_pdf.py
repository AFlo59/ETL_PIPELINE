#!/usr/bin/env python3
"""Génère docs/Guide_NovaShop.pdf à partir de docs/guide/guide_novashop.html.

    python scripts/generer_guide_pdf.py

Imprime le HTML avec Chrome, Chromium ou Edge en mode sans interface : la mise en page (A4,
numéros de page, encadrés) vient de la feuille de style d'impression du HTML. Pour compléter le
guide aux étapes suivantes, modifier le HTML puis relancer ce script.
Bibliothèque standard uniquement.
"""
from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SOURCE = RACINE / "docs" / "guide" / "guide_novashop.html"
CIBLE = RACINE / "docs" / "Guide_NovaShop.pdf"
NAVIGATEURS = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    "google-chrome", "chromium", "chromium-browser", "microsoft-edge",
]


def navigateur() -> str:
    for candidat in NAVIGATEURS:
        if Path(candidat).is_file():
            return candidat
        if trouve := shutil.which(candidat):
            return trouve
    sys.exit("Chrome, Chromium ou Edge introuvable : impossible de générer le PDF.")


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    with tempfile.TemporaryDirectory(prefix="guide_pdf_") as profil:
        subprocess.run(
            [navigateur(), "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
             f"--user-data-dir={profil}", f"--print-to-pdf={CIBLE}", SOURCE.as_uri()],
            check=True, capture_output=True, timeout=180,
        )
    print(f"PDF généré : {CIBLE.relative_to(RACINE).as_posix()} ({CIBLE.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
