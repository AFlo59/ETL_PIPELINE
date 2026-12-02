"""Règles de l'ETL 1 (brief §4) : fichier brut (tout en texte) → lignes valides + rejets motivés.

Fonctions pures, sans base ni Airflow : chaque règle se teste isolément (tests/unit/).
- Une ligne rejetée prend le motif de la PREMIÈRE règle qu'elle enfreint.
- Les doublons sont départagés parmi les lignes valides : on garde la version valide la plus
  récente (updated_at), puis, à égalité, la dernière du fichier. Une version récente mais
  invalide ne fait donc jamais perdre une version plus ancienne correcte.
- Aucune donnée sale ne lève d'exception : un doublon ou une valeur manquante produit un
  rejet, jamais un plantage du chargement.
"""
from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

import pandas as pd

from novashop.config import FUSEAU

CENTIME = Decimal("0.01")
TOLERANCE_MONTANT = Decimal("0.01")
PRIX_MAX = Decimal("100000000")          # numeric(10,2) : strictement moins de 10^8
RE_EMAIL = r"[a-z0-9._%+-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}"
RE_CODE_POSTAL = r"[0-9]{5}"
FORMAT_DATE = "%Y-%m-%d"
FORMAT_HORODATAGE = "%Y-%m-%d %H:%M:%S"

COLONNES_SORTIE = {
    "categories": ["categorie_id", "libelle", "updated_at"],
    "produits": ["produit_id", "libelle", "categorie_id", "prix", "updated_at"],
    "clients": ["client_id", "nom", "prenom", "email", "telephone", "adresse", "ville",
                "code_postal", "date_naissance", "updated_at"],
    "ventes": ["vente_id", "date_vente", "client_id", "produit_id", "quantite", "montant"],
}


@dataclass
class Resultat:
    valides: pd.DataFrame    # colonnes de la table cible, valeurs typées (int, Decimal, date…)
    rejets: pd.DataFrame     # lignes d'origine (texte brut) + num_ligne + motif_rejet


class Tri:
    """Répartit les lignes d'un fichier entre valides et rejetées, avec le motif du rejet."""

    def __init__(self, index: pd.Index):
        self.motifs = pd.Series(None, index=index, dtype=object)

    def rejeter(self, invalides: pd.Series, motif: str) -> None:
        """Rejette les lignes invalides qui ne l'étaient pas déjà (le premier motif est conservé)."""
        a_rejeter = invalides.fillna(True).astype(bool) & self.motifs.isna()
        self.motifs[a_rejeter] = motif

    @property
    def valides(self) -> pd.Series:
        return self.motifs.isna()

    def resultat(self, brut: pd.DataFrame, valides: pd.DataFrame) -> Resultat:
        rejetes = ~self.valides
        rejets = brut[rejetes].assign(motif_rejet=self.motifs[rejetes])
        return Resultat(valides.reset_index(drop=True), rejets.reset_index(drop=True))


# --- Outils de conversion --------------------------------------------------------

def nettoyer(serie: pd.Series) -> pd.Series:
    """Retire les espaces superflus : aux extrémités, et répétés à l'intérieur."""
    return serie.str.replace(r"\s+", " ", regex=True).str.strip()


def appliquer(serie: pd.Series, fonction: Callable[[Any], Any]) -> pd.Series:
    """Applique une fonction Python valeur par valeur (résultat en objets Python, pas numpy)."""
    return pd.Series([fonction(v) for v in serie], index=serie.index, dtype=object)


def en_entier(serie: pd.Series, chiffres_max: int = 9) -> pd.Series:
    """Entier positif (int Python), ou None. 9 chiffres au plus : la valeur tient dans un integer."""
    motif = re.compile(rf"[0-9]{{1,{chiffres_max}}}")
    return appliquer(serie, lambda v: int(v) if isinstance(v, str) and motif.fullmatch(v) else None)


def en_decimal(texte: Any) -> Decimal | None:
    try:
        valeur = Decimal(str(texte))
    except (InvalidOperation, ValueError):
        return None
    return valeur if valeur.is_finite() else None    # « NaN » et « Infinity » sont refusés


def en_centimes(valeur: Decimal | None) -> Decimal | None:
    return valeur.quantize(CENTIME, rounding=ROUND_HALF_UP) if valeur is not None else None


def en_horodatage(serie: pd.Series) -> pd.Series:
    return pd.to_datetime(serie, format=FORMAT_HORODATAGE, errors="coerce")


def en_date(serie: pd.Series) -> pd.Series:
    return pd.to_datetime(serie, format=FORMAT_DATE, errors="coerce")


def aujourdhui() -> date:
    return datetime.now(FUSEAU).date()


def dedoublonner(df: pd.DataFrame, tri: Tri, cle: str, *, ordre: tuple[str, ...] = ("updated_at", "num_ligne"),
                 garder: str = "last", motif: str | None = None) -> None:
    """Parmi les lignes encore valides, garde une ligne par clé et rejette les autres."""
    candidates = df[tri.valides].sort_values(list(ordre))
    doublons = candidates.duplicated(subset=[cle], keep=garder)
    tri.rejeter(doublons.reindex(df.index, fill_value=False), motif or f"doublon {cle} (version plus ancienne)")


def preparer(brut: pd.DataFrame, fichier: str) -> tuple[pd.DataFrame, Tri]:
    df = brut.copy()
    for colonne in COLONNES_SORTIE[fichier]:
        df[colonne] = nettoyer(df[colonne])
    return df, Tri(df.index)


# --- Une fonction par fichier ----------------------------------------------------

def transformer_categories(brut: pd.DataFrame) -> Resultat:
    df, tri = preparer(brut, "categories")
    df["categorie_id"] = en_entier(df["categorie_id"])
    tri.rejeter(df["categorie_id"].isna(), "categorie_id invalide")
    tri.rejeter(df["libelle"] == "", "libellé vide")
    df["updated_at"] = en_horodatage(df["updated_at"])
    tri.rejeter(df["updated_at"].isna(), "updated_at invalide")
    dedoublonner(df, tri, "categorie_id")
    return tri.resultat(brut, df.loc[tri.valides, COLONNES_SORTIE["categories"]])


def transformer_produits(brut: pd.DataFrame, categories_existantes: set[int]) -> Resultat:
    df, tri = preparer(brut, "produits")
    df["produit_id"] = en_entier(df["produit_id"])
    tri.rejeter(df["produit_id"].isna(), "produit_id invalide")
    tri.rejeter(df["libelle"] == "", "libellé vide")
    df["categorie_id"] = en_entier(df["categorie_id"])
    tri.rejeter(df["categorie_id"].isna(), "categorie_id invalide")
    tri.rejeter(~df["categorie_id"].isin(categories_existantes), "catégorie inexistante")
    # décimal à 2 chiffres, strictement positif (0,004 arrondi à 0,00 est donc refusé)
    df["prix"] = appliquer(appliquer(df["prix"], en_decimal), en_centimes)
    tri.rejeter(appliquer(df["prix"], lambda p: p is None or not (0 < p < PRIX_MAX)),
                "prix invalide (décimal strictement positif attendu)")
    df["updated_at"] = en_horodatage(df["updated_at"])
    tri.rejeter(df["updated_at"].isna(), "updated_at invalide")
    dedoublonner(df, tri, "produit_id")
    return tri.resultat(brut, df.loc[tri.valides, COLONNES_SORTIE["produits"]])


def transformer_clients(brut: pd.DataFrame, aujourd_hui: date | None = None) -> Resultat:
    jour = pd.Timestamp(aujourd_hui or aujourdhui())
    df, tri = preparer(brut, "clients")
    df["client_id"] = en_entier(df["client_id"])
    tri.rejeter(df["client_id"].isna(), "client_id invalide")
    for colonne in ("nom", "prenom", "adresse", "ville"):
        tri.rejeter(df[colonne] == "", f"{colonne} manquant")
    df["nom"] = df["nom"].str.upper()
    df["prenom"] = df["prenom"].str.title()           # « jean-pierre » → « Jean-Pierre »
    df["email"] = df["email"].str.lower()             # minuscules AVANT le contrôle de format
    tri.rejeter(~df["email"].str.fullmatch(RE_EMAIL), "email invalide")
    tri.rejeter(~df["code_postal"].str.fullmatch(RE_CODE_POSTAL), "code_postal invalide (5 chiffres attendus)")
    naissance = en_date(df["date_naissance"])
    tri.rejeter(naissance.isna() | (naissance > jour), "date_naissance invalide")
    df["updated_at"] = en_horodatage(df["updated_at"])
    tri.rejeter(df["updated_at"].isna(), "updated_at invalide")
    df["telephone"] = df["telephone"].where(df["telephone"] != "", None)   # vide → NULL, sans rejet
    df["date_naissance"] = naissance.dt.date
    dedoublonner(df, tri, "client_id")
    return tri.resultat(brut, df.loc[tri.valides, COLONNES_SORTIE["clients"]])


def transformer_ventes(brut: pd.DataFrame, clients_existants: set[int], prix_produits: dict[int, Decimal],
                       aujourd_hui: date | None = None) -> Resultat:
    jour = pd.Timestamp(aujourd_hui or aujourdhui())
    df, tri = preparer(brut, "ventes")
    df["vente_id"] = en_entier(df["vente_id"], chiffres_max=18)
    tri.rejeter(df["vente_id"].isna(), "vente_id invalide")
    date_vente = en_date(df["date_vente"])
    tri.rejeter(date_vente.isna(), "date_vente invalide")
    tri.rejeter(date_vente > jour, "date_vente dans le futur")
    df["client_id"] = en_entier(df["client_id"])
    tri.rejeter(df["client_id"].isna(), "client_id invalide")
    tri.rejeter(~df["client_id"].isin(clients_existants), "client inexistant")
    df["produit_id"] = en_entier(df["produit_id"])
    tri.rejeter(df["produit_id"].isna(), "produit_id invalide")
    tri.rejeter(~df["produit_id"].isin(list(prix_produits)), "produit inexistant")
    df["quantite"] = en_entier(df["quantite"])
    tri.rejeter(appliquer(df["quantite"], lambda q: q is None or q <= 0), "quantité invalide (entier > 0 attendu)")
    montant = appliquer(df["montant"], en_decimal)
    tri.rejeter(appliquer(montant, lambda m: m is None or m <= 0), "montant invalide")
    # montant = quantité × prix du produit dans l'OLTP, à 0,01 près
    attendu = [prix_produits[p] * q if p in prix_produits and q else None
               for p, q in zip(df["produit_id"], df["quantite"])]
    incoherent = [m is None or a is None or abs(m - a) > TOLERANCE_MONTANT for m, a in zip(montant, attendu)]
    tri.rejeter(pd.Series(incoherent, index=df.index), "montant incohérent (quantité × prix, tolérance 0,01)")
    df["montant"] = appliquer(montant, en_centimes)
    df["date_vente"] = date_vente.dt.date
    dedoublonner(df, tri, "vente_id", ordre=("num_ligne",), garder="first", motif="doublon vente_id dans le fichier")
    return tri.resultat(brut, df.loc[tri.valides, COLONNES_SORTIE["ventes"]])


TRANSFORMATIONS: dict[str, Callable[..., Resultat]] = {
    "categories": transformer_categories,
    "produits": transformer_produits,
    "clients": transformer_clients,
    "ventes": transformer_ventes,
}


def transformer(fichier: str, brut: pd.DataFrame, **references: Any) -> Resultat:
    return TRANSFORMATIONS[fichier](brut, **references)
