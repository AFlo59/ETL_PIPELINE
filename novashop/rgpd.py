"""RGPD : droit d'accès (export), droit à l'effacement (anonymisation) et durée de conservation.

    docker compose run --rm airflow-cli python -m novashop.rgpd exporter 42
    docker compose run --rm airflow-cli python -m novashop.rgpd anonymiser 42 --reference DEM-2026-001
    docker compose run --rm airflow-cli python -m novashop.rgpd registre
    docker compose run --rm airflow-cli python -m novashop.rgpd controler 42      # 0 partout après effacement
    docker compose run --rm airflow-cli python -m novashop.rgpd reappliquer       # après une restauration

Anonymiser, c'est remplacer l'identité du client par des valeurs neutres PARTOUT où elle est
copiée : OLTP, raw, toutes les versions de l'historique (snapshots), dimension client, fichiers
de rejets. Le client_id reste : ses ventes restent comptées. Le client est inscrit dans le
registre public.rgpd_effacements, que l'ETL 1 consulte pour anonymiser aussi les lots futurs.
Les sauvegardes, elles, expirent d'elles-mêmes (14 jours au plus) : à dire dans la réponse.
Tout est rejouable : relancer une anonymisation interrompue la termine.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg
from psycopg import sql

from novashop import config

EXPORTS = config.RACINE / "exports_rgpd"          # monté seulement dans airflow-cli, hors de git
CONSERVATION_ANS = 3                               # sans achat ni mise à jour depuis 3 ans (CNIL)

# Colonnes d'identité et leur valeur une fois anonymisées (contraintes de l'OLTP respectées)
ANONYMES: dict[str, Any] = {
    "nom": "ANONYME", "prenom": "Anonyme", "telephone": None, "adresse": "anonymisé",
    "ville": "anonymisé", "code_postal": "00000", "date_naissance": date(1900, 1, 1),
}


def email_anonyme(client_id: int) -> str:
    """Unique par client (la colonne ne doit pas créer de faux doublons), domaine réservé .invalid."""
    return f"anonyme-{client_id}@anonyme.invalid"


def valeurs_anonymes(client_id: int, colonnes: list[str] | None = None) -> dict[str, Any]:
    valeurs = {**ANONYMES, "email": email_anonyme(client_id)}
    return {c: v for c, v in valeurs.items() if colonnes is None or c in colonnes}


# --- ETL 1 : lots qui renvoient l'identité d'un client effacé ------------------------------------

def clients_effaces(conn: psycopg.Connection) -> set[int]:
    return {ligne[0] for ligne in conn.execute("SELECT client_id FROM public.rgpd_effacements")}


def anonymiser_lignes(df: pd.DataFrame, effaces: set[int], texte: bool = False) -> tuple[pd.DataFrame, int]:
    """Remplace l'identité des clients effacés dans un DataFrame de clients (valides ou rejets).
    `texte` : valeurs brutes du CSV (rejets), toutes en texte. Renvoie le DataFrame et le nombre
    de lignes concernées."""
    if df.empty or not effaces or "client_id" not in df.columns:
        return df, 0
    identifiants = pd.to_numeric(df["client_id"], errors="coerce")
    concernees = identifiants.isin(effaces)
    if not concernees.any():
        return df, 0
    df = df.copy()
    for index in df.index[concernees]:
        for colonne, valeur in valeurs_anonymes(int(identifiants[index]), list(df.columns)).items():
            df.at[index, colonne] = ("" if valeur is None else str(valeur)) if texte else valeur
    return df, int(concernees.sum())


# --- Droit d'accès --------------------------------------------------------------------------------

def _lignes(conn: psycopg.Connection, requete: str, parametres: list) -> list[dict[str, Any]]:
    curseur = conn.execute(requete, parametres)
    noms = [c.name for c in curseur.description]
    return [dict(zip(noms, ligne)) for ligne in curseur.fetchall()]


def _existe(conn: psycopg.Connection, relation: str) -> bool:
    return conn.execute("SELECT to_regclass(%s) IS NOT NULL", [relation]).fetchone()[0]


def rejets_du_client(dossier: Path, client_id: int) -> list[dict[str, str]]:
    """Lignes de clients rejetées par l'ETL 1 pour ce client (données d'origine, avec le motif)."""
    trouves = []
    for fichier in sorted(dossier.glob("*/clients_rejets_*.csv")):
        with fichier.open(encoding="utf-8", newline="") as flux:
            for ligne in csv.DictReader(flux):
                if ligne.get("client_id", "").strip() == str(client_id):
                    trouves.append({"fichier": fichier.relative_to(dossier).as_posix(), **ligne})
    return trouves


def exporter(oltp: psycopg.Connection, olap: psycopg.Connection, client_id: int,
             dossier_rejets: Path = config.REJETS) -> dict[str, Any]:
    """Toutes les données détenues sur un client : production, historique, entrepôt, rejets."""
    donnees: dict[str, Any] = {
        "client_id": client_id,
        "exporte_le": datetime.now(config.FUSEAU).isoformat(timespec="seconds"),
        "production (oltp.clients)": _lignes(oltp, "SELECT * FROM public.clients WHERE client_id = %s", [client_id]),
        "achats (oltp.ventes)": _lignes(oltp, """
            SELECT v.vente_id, v.date_vente, p.libelle AS produit, v.quantite, v.montant
              FROM public.ventes v JOIN public.produits p USING (produit_id)
             WHERE v.client_id = %s ORDER BY v.date_vente, v.vente_id""", [client_id]),
        "historique (snapshots.snap_clients)": _lignes(olap, """
            SELECT nom, prenom, email, telephone, adresse, ville, code_postal, date_naissance,
                   dbt_valid_from AS valide_du, nullif(dbt_valid_to, '9999-12-31') AS valide_au
              FROM snapshots.snap_clients WHERE client_id = %s ORDER BY dbt_valid_from""", [client_id])
            if _existe(olap, "snapshots.snap_clients") else [],
        "rejets (rejects/)": rejets_du_client(dossier_rejets, client_id),
        "effacement (registre)": _lignes(oltp, "SELECT motif, reference, effacement_at FROM public.rgpd_effacements "
                                               "WHERE client_id = %s", [client_id]),
    }
    if not donnees["production (oltp.clients)"] and not donnees["historique (snapshots.snap_clients)"]:
        raise LookupError(f"aucun client n° {client_id} dans l'OLTP ni dans l'historique")
    return donnees


def en_json(valeur: Any) -> Any:
    if isinstance(valeur, (date, datetime)):
        return valeur.isoformat()
    if isinstance(valeur, Decimal):
        return str(valeur)
    return str(valeur)


# --- Droit à l'effacement -------------------------------------------------------------------------

def _anonymiser_table(conn: psycopg.Connection, relation: str, client_id: int) -> int:
    """UPDATE des colonnes d'identité présentes dans la relation ; 0 si elle n'existe pas."""
    if not _existe(conn, relation):
        return 0
    schema, table = relation.split(".")
    presentes = [c for (c,) in conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
        [schema, table])]
    valeurs = valeurs_anonymes(client_id, presentes)
    affectations = sql.SQL(", ").join(sql.SQL("{} = {}").format(sql.Identifier(c), sql.Literal(v))
                                       for c, v in valeurs.items())
    return conn.execute(sql.SQL("UPDATE {}.{} SET {} WHERE client_id = %s").format(
        sql.Identifier(schema), sql.Identifier(table), affectations), [client_id]).rowcount


def nettoyer_rejets(dossier: Path, client_id: int) -> int:
    """Retire de rejects/ les lignes de clients rejetées pour ce client (identité d'origine)."""
    retirees = 0
    for fichier in sorted(dossier.glob("*/clients_rejets_*.csv")):
        with fichier.open(encoding="utf-8", newline="") as flux:
            lecteur = csv.DictReader(flux)
            colonnes, lignes = lecteur.fieldnames or [], list(lecteur)
        gardees = [l for l in lignes if l.get("client_id", "").strip() != str(client_id)]
        if len(gardees) != len(lignes):
            retirees += len(lignes) - len(gardees)
            with fichier.open("w", encoding="utf-8", newline="") as flux:
                ecrivain = csv.DictWriter(flux, colonnes, lineterminator="\n")
                ecrivain.writeheader()
                ecrivain.writerows(gardees)
    return retirees


def anonymiser(oltp: psycopg.Connection, olap: psycopg.Connection, client_id: int, reference: str,
               motif: str = "demande", dossier_rejets: Path = config.REJETS) -> dict[str, int]:
    """Anonymise un client partout et l'inscrit au registre. Entrepôt d'abord, production ensuite :
    si l'opération s'interrompt, la relancer la termine (chaque étape est rejouable)."""
    if oltp.execute("SELECT 1 FROM public.clients WHERE client_id = %s", [client_id]).fetchone() is None:
        raise LookupError(f"aucun client n° {client_id} dans l'OLTP")
    bilan: dict[str, int] = {}
    with olap.transaction():
        for relation in ("raw.clients", "snapshots.snap_clients", "marts.dim_client"):
            bilan[relation] = _anonymiser_table(olap, relation, client_id)
        with oltp.transaction():
            bilan["oltp.clients"] = _anonymiser_table(oltp, "public.clients", client_id)
            bilan["rejects/"] = nettoyer_rejets(dossier_rejets, client_id)
            detail = ", ".join(f"{cle} {n}" for cle, n in bilan.items())
            oltp.execute(
                """INSERT INTO public.rgpd_effacements (client_id, motif, reference, detail)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (client_id) DO UPDATE
                      SET motif = EXCLUDED.motif, reference = EXCLUDED.reference,
                          effacement_at = now(), detail = EXCLUDED.detail""",
                [client_id, motif, reference, detail])
    return bilan


def controler(oltp: psycopg.Connection, olap: psycopg.Connection, client_id: int,
              dossier_rejets: Path = config.REJETS) -> dict[str, int]:
    """Lignes où l'identité du client est encore lisible (toutes à 0 après une anonymisation)."""
    reste: dict[str, int] = {}
    for conn, relation in ((oltp, "public.clients"), (olap, "raw.clients"),
                           (olap, "snapshots.snap_clients"), (olap, "marts.dim_client")):
        reste[relation] = conn.execute(sql.SQL("SELECT count(*) FROM {} WHERE client_id = %s AND email <> %s").format(
            sql.SQL(relation)), [client_id, email_anonyme(client_id)]).fetchone()[0] if _existe(conn, relation) else 0
    reste["rejects/"] = len(rejets_du_client(dossier_rejets, client_id))
    return reste


def reappliquer_effacements(oltp: psycopg.Connection, olap: psycopg.Connection,
                            dossier_rejets: Path = config.REJETS) -> dict[int, int]:
    """Après la restauration d'une sauvegarde plus ancienne qu'un effacement, l'entrepôt contient
    de nouveau l'identité : on rejoue chaque effacement du registre (qui est dans la production,
    non restaurée). À lancer AVANT l'ETL 2, sinon le snapshot verrait l'anonymisation comme un
    changement et garderait l'ancienne version identifiable. Renvoie {client_id: lignes anonymisées}."""
    rejoues = {}
    for client_id, in oltp.execute("SELECT client_id FROM public.rgpd_effacements ORDER BY client_id").fetchall():
        with olap.transaction():
            bilan = {relation: _anonymiser_table(olap, relation, client_id)
                     for relation in ("raw.clients", "snapshots.snap_clients", "marts.dim_client")}
        bilan["rejects/"] = nettoyer_rejets(dossier_rejets, client_id)
        rejoues[client_id] = sum(bilan.values())
    return rejoues


def candidats_conservation(oltp: psycopg.Connection, ans: int = CONSERVATION_ANS) -> list[int]:
    """Clients sans achat ni mise à jour depuis `ans` ans, pas encore anonymisés."""
    return [ligne[0] for ligne in oltp.execute(
        """SELECT c.client_id
             FROM public.clients c
             LEFT JOIN public.ventes v USING (client_id)
            WHERE c.client_id NOT IN (SELECT client_id FROM public.rgpd_effacements)
            GROUP BY c.client_id, c.updated_at
           HAVING greatest(max(v.date_vente), c.updated_at::date) < current_date - make_interval(years => %s)
            ORDER BY 1""", [ans])]


# --- Ligne de commande ----------------------------------------------------------------------------

def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Droits RGPD d'un client NovaShop.")
    actions = parser.add_subparsers(dest="action", required=True)
    export = actions.add_parser("exporter", help="droit d'accès : toutes les données d'un client, en JSON")
    export.add_argument("client_id", type=int)
    effacement = actions.add_parser("anonymiser", help="droit à l'effacement : irréversible")
    effacement.add_argument("client_id", type=int)
    effacement.add_argument("--reference", required=True, help="numéro de la demande (ex. DEM-2026-001)")
    effacement.add_argument("--oui", action="store_true", help="ne pas demander de confirmation")
    actions.add_parser("registre", help="clients anonymisés")
    controle = actions.add_parser("controler", help="lignes où l'identité d'un client est encore lisible (JSON)")
    actions.add_parser("reappliquer", help="rejoue les effacements du registre (après une restauration)")
    controle.add_argument("client_id", type=int)
    args = parser.parse_args()

    from novashop.db import connecter
    from novashop.journal import etape_journalisee

    with connecter(config.CONN_OLTP, autocommit=True) as oltp, connecter(config.CONN_OLAP, autocommit=True) as olap:
        if args.action == "registre":
            for ligne in _lignes(oltp, "SELECT client_id, motif, reference, effacement_at, detail "
                                       "FROM public.rgpd_effacements ORDER BY effacement_at", []):
                print(f"  client {ligne['client_id']:>6}  {ligne['effacement_at']:%Y-%m-%d %H:%M}  "
                      f"{ligne['motif']:<12} {ligne['reference']}  ({ligne['detail']})")
            return
        if args.action == "reappliquer":
            rejoues = reappliquer_effacements(oltp, olap)
            print(f"{len(rejoues)} effacement(s) du registre réappliqué(s) dans l'entrepôt : "
                  f"{sum(rejoues.values())} ligne(s) traitée(s)")
            return
        if args.action == "controler":
            print(json.dumps(controler(oltp, olap, args.client_id)))
            return
        if args.action == "exporter":
            # le journal ne cite jamais le client : seulement l'action et son résultat
            with etape_journalisee(config.JOURNAL, "rgpd", "exporter_client", "demande d'accès",
                                   "exports_rgpd/") as journal:
                donnees = exporter(oltp, olap, args.client_id)
                EXPORTS.mkdir(exist_ok=True)
                fichier = EXPORTS / f"client_{args.client_id}_{datetime.now(config.FUSEAU):%Y%m%dT%H%M%S}.json"
                fichier.write_text(json.dumps(donnees, ensure_ascii=False, indent=2, default=en_json), encoding="utf-8")
                journal.lignes_traitees = sum(len(v) for v in donnees.values() if isinstance(v, list))
                journal.message = "export écrit dans exports_rgpd/"
            resume = {cle: len(v) for cle, v in donnees.items() if isinstance(v, list)}
            print(f"Export du client n° {args.client_id} : {fichier.relative_to(config.RACINE).as_posix()}")
            for cle, n in resume.items():
                print(f"  {cle:<40} {n} ligne(s)")
            print("Ce fichier contient des données personnelles : le transmettre à la personne, puis le supprimer.")
            return
        if not args.oui:
            reponse = input(f"Anonymiser définitivement le client n° {args.client_id} partout ? [o/N] ")
            if reponse.strip().lower() != "o":
                sys.exit("Abandon : rien n'a été modifié.")
        with etape_journalisee(config.JOURNAL, "rgpd", "anonymiser_client", f"demande {args.reference}",
                               "oltp + olap + rejects/") as journal:
            bilan = anonymiser(oltp, olap, args.client_id, args.reference)
            journal.lignes_traitees = sum(bilan.values())
            journal.message = f"demande {args.reference} traitée : " + ", ".join(f"{c} {n}" for c, n in bilan.items())
        print(f"Client n° {args.client_id} anonymisé (demande {args.reference}) :")
        for cle, n in bilan.items():
            print(f"  {cle:<24} {n} ligne(s)")
        print("Les sauvegardes qui contiennent encore son identité expirent sous 14 jours (rétention).")


if __name__ == "__main__":
    main()
