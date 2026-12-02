"""Supervision : rechargement des journaux dans ops, mesure des indicateurs, détection des dépassements.

Indépendant d'Airflow : les connexions sont passées en paramètre (tests/integration/test_supervision.py).
Les indicateurs eux-mêmes sont des vues SQL (bootstrap/sql/50_olap_supervision.sql) : Grafana et
la supervision lisent exactement les mêmes chiffres.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from novashop.journal import COLONNES as COLONNES_ETL_LOG
from novashop.journal import fcntl

COLONNES_BACKUP_LOG = ["horodatage", "operation", "type", "fichier", "taille_octets", "duree_s", "statut", "message"]
JOURNAUX = {   # nom → (table cible, colonnes, dans le même ordre que l'en-tête du CSV)
    "etl_log": ("ops.etl_log", COLONNES_ETL_LOG),
    "backup_log": ("ops.backup_log", COLONNES_BACKUP_LOG),
}


def lire_journal(chemin: Path, verrou: Path | None = None) -> bytes:
    """Contenu du journal jusqu'à sa dernière ligne complète (une ligne en cours d'écriture est
    laissée pour le passage suivant). Lu sous le verrou des écrivains quand il est donné."""
    if not chemin.is_file():
        return b""
    if verrou is not None and fcntl is not None:
        with verrou.open("a") as fichier_verrou:
            fcntl.flock(fichier_verrou, fcntl.LOCK_EX)
            donnees = chemin.read_bytes()
    else:
        donnees = chemin.read_bytes()
    fin = donnees.rfind(b"\n")
    return donnees[: fin + 1] if fin >= 0 else b""


def recharger_table(conn: psycopg.Connection, table: str, colonnes: list[str], donnees: bytes) -> int:
    """Remplace le contenu de la table par celui du CSV, en une transaction : un lecteur voit
    l'ancienne copie ou la nouvelle, jamais une table vide. HEADER MATCH refuse un fichier dont
    l'en-tête ne correspond pas aux colonnes. Renvoie le nombre de lignes chargées."""
    schema, nom = table.split(".")
    cible = sql.Identifier(schema, nom)
    liste = sql.SQL(", ").join(map(sql.Identifier, colonnes))
    with conn.transaction():
        conn.execute("SET LOCAL TIME ZONE 'Europe/Paris'")   # horodatages écrits sans fuseau
        conn.execute(sql.SQL("TRUNCATE {}").format(cible))
        if donnees.strip():
            with conn.cursor().copy(
                sql.SQL("COPY {} ({}) FROM STDIN (FORMAT csv, HEADER MATCH)").format(cible, liste)
            ) as copie:
                copie.write(donnees)
        return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(cible)).fetchone()[0]


def mesurer(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """Valeur actuelle de chaque indicateur face à son objectif (vue ops.v_sli)."""
    curseur = conn.execute(
        "SELECT code, indicateur, valeur, unite, sens, cible, respecte, detail FROM ops.v_sli ORDER BY ordre")
    noms = [colonne.name for colonne in curseur.description]
    return [dict(zip(noms, ligne)) for ligne in curseur.fetchall()]


def etats_precedents(conn: psycopg.Connection) -> dict[str, bool]:
    """Pour chaque indicateur, l'objectif était-il tenu à la mesure précédente ?"""
    return dict(conn.execute(
        "SELECT DISTINCT ON (code) code, respecte FROM ops.slo_historique ORDER BY code, mesure_at DESC"
    ).fetchall())


def enregistrer(conn: psycopg.Connection, mesures: list[dict[str, Any]], instant: datetime) -> None:
    with conn.cursor() as curseur:
        curseur.executemany(
            "INSERT INTO ops.slo_historique (mesure_at, code, valeur, cible, respecte) VALUES (%s, %s, %s, %s, %s)",
            [(instant, m["code"], m["valeur"], m["cible"], m["respecte"]) for m in mesures],
        )


def nouveaux_depassements(precedents: dict[str, bool], mesures: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Objectifs non tenus qui l'étaient à la mesure précédente (ou jamais mesurés) : une alerte
    par passage au rouge, pas une par heure tant que l'indicateur reste rouge."""
    return [m for m in mesures if not m["respecte"] and precedents.get(m["code"], True)]


def retablis(precedents: dict[str, bool], mesures: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [m for m in mesures if m["respecte"] and precedents.get(m["code"]) is False]


def formater(valeur: Decimal | float | None, unite: str) -> str:
    """95.0, '%' → '95 %' ; 12.5, 'h' → '12,5 h' ; None → 'aucune donnée'."""
    if valeur is None:
        return "aucune donnée"
    texte = f"{Decimal(str(valeur)).normalize():f}".replace(".", ",")
    return f"{texte} {unite}"


def resume_mesure(mesure: dict[str, Any]) -> str:
    """'Dernière sauvegarde complète : 30 h (cible <= 26 h ; le 01/12 à 02:30)'."""
    cible = formater(mesure["cible"], mesure["unite"])
    return (f"{mesure['indicateur']} : {formater(mesure['valeur'], mesure['unite'])} "
            f"(cible {mesure['sens'].replace('>=', '≥').replace('<=', '≤')} {cible} ; {mesure['detail']})")


def message_depassement(mesure: dict[str, Any], incident_id: int | None) -> str:
    from novashop.alertes import consigne_acquittement

    return (":warning: *NovaShop : objectif de service non tenu*\n"
            f"• {resume_mesure(mesure)}\n"
            "• tableau de bord : http://localhost:3000/d/novashop-sla\n"
            + consigne_acquittement(incident_id))
