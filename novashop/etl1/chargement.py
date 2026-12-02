"""Chargement dans l'OLTP : COPY dans une table temporaire, puis un seul INSERT … ON CONFLICT.

- categories, produits, clients : upsert conditionnel. Une ligne n'est réécrite que si l'une
  de ses valeurs change : relancer un lot ne modifie rien, et date_traitement garde le lot qui
  a réellement écrit la ligne (brief : « elle indique dans quel lot chaque ligne est entrée »).
- ventes : insertion seule ; une vente déjà présente est ignorée (ON CONFLICT DO NOTHING).
Un fichier = une transaction : tout le fichier est chargé, ou rien.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from psycopg import sql

from novashop.etl1.regles import COLONNES_SORTIE

CLES = {"categories": "categorie_id", "produits": "produit_id", "clients": "client_id", "ventes": "vente_id"}


@dataclass
class Bilan:
    inserees: int = 0
    mises_a_jour: int = 0
    inchangees: int = 0
    ignorees: int = 0

    def message(self, table: str) -> str:
        if table == "ventes":
            return f"insérées={self.inserees}, ignorées (déjà présentes)={self.ignorees}"
        return f"insérées={self.inserees}, mises à jour={self.mises_a_jour}, inchangées={self.inchangees}"


def valeur_python(valeur: Any) -> Any:
    """Types pandas et numpy → types Python que psycopg sait envoyer (None pour une valeur manquante)."""
    if valeur is None or valeur is pd.NaT or valeur is pd.NA:
        return None
    if isinstance(valeur, float) and math.isnan(valeur):
        return None
    if isinstance(valeur, pd.Timestamp):
        return valeur.to_pydatetime()
    if isinstance(valeur, np.integer):
        return int(valeur)
    return valeur


def colonnes(table: str) -> list[str]:
    return COLONNES_SORTIE[table] + ["date_traitement"]


def lignes_python(valides: pd.DataFrame, table: str, date_traitement: datetime) -> list[tuple]:
    return [
        tuple(valeur_python(v) for v in ligne) + (date_traitement,)
        for ligne in valides[COLONNES_SORTIE[table]].itertuples(index=False, name=None)
    ]


def requete_upsert(table: str) -> sql.Composed:
    cle = CLES[table]
    comparees = [c for c in COLONNES_SORTIE[table] if c != cle]     # tout sauf la clé et date_traitement
    ident = sql.Identifier
    return sql.SQL(
        "INSERT INTO public.{table} AS cible ({colonnes}) SELECT {colonnes} FROM {tmp} "
        "ON CONFLICT ({cle}) DO UPDATE SET {affectations} "
        "WHERE ({actuelles}) IS DISTINCT FROM ({nouvelles}) "
        # old (PostgreSQL 18) : la ligne avant écriture, NULL pour une insertion
        "RETURNING old.{cle} IS NULL AS inseree"
    ).format(
        table=ident(table),
        colonnes=sql.SQL(", ").join(map(ident, colonnes(table))),
        tmp=ident(f"tmp_{table}"),
        cle=ident(cle),
        affectations=sql.SQL(", ").join(
            sql.SQL("{0} = EXCLUDED.{0}").format(ident(c)) for c in colonnes(table) if c != cle
        ),
        actuelles=sql.SQL(", ").join(sql.SQL("cible.{}").format(ident(c)) for c in comparees),
        nouvelles=sql.SQL(", ").join(sql.SQL("EXCLUDED.{}").format(ident(c)) for c in comparees),
    )


def requete_insertion_seule() -> sql.Composed:
    liste = sql.SQL(", ").join(map(sql.Identifier, colonnes("ventes")))
    return sql.SQL(
        "INSERT INTO public.ventes ({liste}) SELECT {liste} FROM tmp_ventes "
        "ON CONFLICT (vente_id) DO NOTHING"
    ).format(liste=liste)


def charger(conn: psycopg.Connection, table: str, valides: pd.DataFrame, date_traitement: datetime) -> Bilan:
    """Charge les lignes valides d'un fichier dans public.<table>, en une transaction."""
    lignes = lignes_python(valides, table, date_traitement)
    tmp = sql.Identifier(f"tmp_{table}")
    with conn.transaction():
        # table temporaire neuve, même si l'appelant a déjà une transaction ouverte (tests)
        conn.execute(sql.SQL("DROP TABLE IF EXISTS pg_temp.{}").format(tmp))
        conn.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE public.{}) ON COMMIT DROP")
                     .format(tmp, sql.Identifier(table)))
        liste = sql.SQL(", ").join(map(sql.Identifier, colonnes(table)))
        with conn.cursor().copy(sql.SQL("COPY {} ({}) FROM STDIN").format(tmp, liste)) as copie:
            for ligne in lignes:
                copie.write_row(ligne)
        if table == "ventes":
            inserees = conn.execute(requete_insertion_seule()).rowcount
            return Bilan(inserees=inserees, ignorees=len(lignes) - inserees)
        retour = conn.execute(requete_upsert(table)).fetchall()
    inserees = sum(1 for (inseree,) in retour if inseree)
    return Bilan(inserees=inserees, mises_a_jour=len(retour) - inserees, inchangees=len(lignes) - len(retour))


def references(conn: psycopg.Connection, fichier: str) -> dict[str, Any]:
    """Données de l'OLTP dont dépendent les règles : clés étrangères et prix des produits."""
    if fichier == "produits":
        return {"categories_existantes": {r[0] for r in conn.execute("SELECT categorie_id FROM public.categories")}}
    if fichier == "ventes":
        return {
            "clients_existants": {r[0] for r in conn.execute("SELECT client_id FROM public.clients")},
            "prix_produits": dict(conn.execute("SELECT produit_id, prix FROM public.produits").fetchall()),
        }
    return {}
