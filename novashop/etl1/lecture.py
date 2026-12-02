"""Lecture des CSV d'un lot : tout en texte, en-tête contrôlé, numéro de ligne conservé."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

COLONNES_ATTENDUES: dict[str, list[str]] = {
    "categories": ["categorie_id", "libelle", "updated_at"],
    "produits": ["produit_id", "libelle", "categorie_id", "prix", "updated_at"],
    "clients": ["client_id", "nom", "prenom", "email", "telephone", "adresse", "ville",
                "code_postal", "date_naissance", "updated_at"],
    "ventes": ["vente_id", "date_vente", "client_id", "produit_id", "quantite", "montant"],
}
FICHIERS_OBLIGATOIRES = ("categories", "produits", "clients")
FICHIERS_OPTIONNELS = ("ventes",)    # présent à partir du lot 2


class FormatInvalide(Exception):
    """Fichier absent, illisible ou à l'en-tête non conforme : le lot ne doit pas être chargé."""


def lire_csv(chemin: Path, fichier: str) -> pd.DataFrame:
    """Lit un CSV du lot sans rien interpréter : tout reste du texte (le 0 de « 06000 » est conservé).

    Colonne manquante : FormatInvalide. Colonne en trop : ignorée et signalée dans
    df.attrs["colonnes_ignorees"], pour qu'un ajout côté source ne casse pas la chaîne.
    Une colonne num_ligne (numéro de la ligne dans le fichier) est ajoutée pour les rejets."""
    try:
        # utf-8-sig : accepte aussi un fichier précédé d'un BOM (export Excel)
        df = pd.read_csv(chemin, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    except UnicodeDecodeError as exc:
        raise FormatInvalide(f"{chemin.name} n'est pas encodé en UTF-8") from exc
    except pd.errors.EmptyDataError as exc:
        raise FormatInvalide(f"{chemin.name} est vide") from exc
    except pd.errors.ParserError as exc:
        raise FormatInvalide(f"{chemin.name} : CSV mal formé ({str(exc).splitlines()[0]})") from exc

    df.columns = [str(colonne).strip() for colonne in df.columns]
    attendues = COLONNES_ATTENDUES[fichier]
    manquantes = [c for c in attendues if c not in df.columns]
    if manquantes:
        raise FormatInvalide(f"{chemin.name} : colonne(s) manquante(s) : {', '.join(manquantes)}")
    ignorees = [c for c in df.columns if c not in attendues]

    df = df[attendues].copy()
    df.insert(0, "num_ligne", range(2, len(df) + 2))    # la ligne 1 est l'en-tête
    df.attrs["colonnes_ignorees"] = ignorees
    return df
