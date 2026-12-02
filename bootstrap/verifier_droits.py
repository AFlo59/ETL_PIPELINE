#!/usr/bin/env python3
"""Vérifie les droits exigés par le brief (§8), avec de vraies connexions.

« L'analyst peut lire l'OLAP, mais ne peut ni écrire ni se connecter à l'OLTP » ;
l'engineer a tous les droits sur les deux bases, sans être superutilisateur.

Par défaut, chaque rôle est testé à travers un compte de service qui en est membre
(mots de passe lus dans l'environnement) : analyst → svc_grafana, engineer → svc_airflow.
Pour tester des comptes nominatifs (mot de passe demandé, jamais affiché) :

    docker compose run --rm airflow-cli python bootstrap/verifier_droits.py --analyste ana_chloe --ingenieur eng_alice

Code de sortie 0 si tout est conforme, 1 sinon.
"""
from __future__ import annotations

import argparse
import getpass
import os
import sys
from collections.abc import Callable

import psycopg
from psycopg import sql

HOTE, PORT = "postgres-data", 5432
Compte = tuple[str, str]

# Superutilisateurs parmi engineer, analyst et tous leurs membres (directs ou indirects)
REQUETE_SUPERUTILISATEURS = """
    WITH RECURSIVE membres(oid) AS (
        SELECT oid FROM pg_roles WHERE rolname IN ('engineer', 'analyst')
        UNION
        SELECT m.member FROM pg_auth_members m JOIN membres ON m.roleid = membres.oid
    )
    SELECT string_agg(r.rolname, ', ' ORDER BY r.rolname)
      FROM pg_roles r JOIN membres USING (oid)
     WHERE r.rolsuper
"""


class Echec(Exception):
    """Le contrôle s'est exécuté, mais le résultat n'est pas celui attendu."""


def connecter(compte: Compte, base: str) -> psycopg.Connection:
    utilisateur, mot_de_passe = compte
    return psycopg.connect(host=HOTE, port=PORT, dbname=base, user=utilisateur,
                           password=mot_de_passe, connect_timeout=10)


def resumer(exc: Exception) -> str:
    """Message d'erreur PostgreSQL sur une ligne, sans le préambule de connexion."""
    texte = " ".join(str(exc).split())
    if "FATAL:" in texte:
        texte = texte.split("FATAL:", 1)[1].strip()
    return texte.split(" LINE ", 1)[0][:150]       # sans l'extrait de requête « LINE 1: … ^ »


# --- Contrôles -----------------------------------------------------------------

def lire_olap(analyste: Compte) -> str:
    with connecter(analyste, "olap") as conn:
        # marts.fct_ventes n'existe qu'une fois dbt passé : en attendant, une table de ops
        table = conn.execute(
            "SELECT CASE WHEN to_regclass('marts.fct_ventes') IS NOT NULL "
            "THEN 'marts.fct_ventes' ELSE 'ops.lots' END"
        ).fetchone()[0]
        n = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.SQL(table))).fetchone()[0]
    return f"lecture acceptée : {n} ligne(s) dans {table}"


def ecrire_olap(analyste: Compte) -> str:
    with connecter(analyste, "olap") as conn, conn.transaction(force_rollback=True):
        # svc_grafana ouvre ses transactions en lecture seule (étape 6) : on lève cette protection
        # pour vérifier le PRIVILÈGE lui-même, qui doit refuser l'écriture de toute façon
        conn.execute("SET TRANSACTION READ WRITE")
        if conn.execute("SELECT to_regclass('marts.dim_categorie') IS NOT NULL").fetchone()[0]:
            conn.execute("INSERT INTO marts.dim_categorie (categorie_id, libelle) VALUES (999999, 'controle')")
        else:   # avant le premier passage de dbt
            conn.execute("INSERT INTO ops.lots (lot, arrivee, debut, statut) "
                         "VALUES ('controle_droits', now(), now(), 'ok')")
    return "insertion acceptée"


def se_connecter_oltp(analyste: Compte) -> str:
    with connecter(analyste, "oltp"):
        pass
    return "connexion acceptée"


def lire_schema_reserve(analyste: Compte, table: str) -> Callable[[], str]:
    def controle() -> str:
        with connecter(analyste, "olap") as conn:
            conn.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.SQL(table)))
        return "lecture acceptée"
    return controle


def creer_modifier_supprimer(ingenieur: Compte, base: str, schema: str) -> Callable[[], str]:
    def controle() -> str:
        table = sql.Identifier(schema, "_controle_droits")
        with connecter(ingenieur, base) as conn, conn.transaction(force_rollback=True):
            conn.execute(sql.SQL("CREATE TABLE {} (id integer)").format(table))
            conn.execute(sql.SQL("ALTER TABLE {} ADD COLUMN libelle text").format(table))
            proprietaire = conn.execute(
                "SELECT tableowner FROM pg_tables WHERE schemaname = %s AND tablename = '_controle_droits'",
                [schema],
            ).fetchone()[0]
            conn.execute(sql.SQL("DROP TABLE {}").format(table))
        if proprietaire != "engineer":
            raise Echec(f"table créée au nom de {proprietaire!r} au lieu du groupe 'engineer'")
        return f"CREATE, ALTER, DROP acceptés dans {base}.{schema} (propriétaire : engineer)"
    return controle


def aucun_superutilisateur(ingenieur: Compte) -> str:
    with connecter(ingenieur, "olap") as conn:
        superutilisateurs = conn.execute(REQUETE_SUPERUTILISATEURS).fetchone()[0]
    if superutilisateurs:
        raise Echec(f"superutilisateur(s) parmi engineer, analyst et leurs membres : {superutilisateurs}")
    return "aucun superutilisateur parmi engineer, analyst et leurs membres"


# --- Exécution -----------------------------------------------------------------

def executer(controles: list[tuple[str, str | None, Callable[[], str]]]) -> bool:
    """refus_attendu = fragment du message d'erreur attendu, ou None si l'opération doit réussir."""
    tous_conformes = True
    for intitule, refus_attendu, controle in controles:
        try:
            obtenu = controle()
            conforme = refus_attendu is None
            detail = obtenu if conforme else f"ACCEPTÉ alors qu'un refus était attendu ({obtenu})"
        except Echec as exc:
            conforme, detail = False, str(exc)
        except psycopg.Error as exc:
            message = resumer(exc)
            conforme = refus_attendu is not None and refus_attendu in message
            detail = f"refusé : {message}" if conforme else f"ERREUR inattendue : {message}"
        tous_conformes &= conforme
        print(f"  [{'OK' if conforme else 'KO'}] {intitule}")
        print(f"         {detail}")
    return tous_conformes


def compte(nominatif: str | None, service: str, variable: str) -> Compte:
    if nominatif:
        return nominatif, getpass.getpass(f"Mot de passe de {nominatif} : ")
    mot_de_passe = os.environ.get(variable, "")
    if not mot_de_passe:
        sys.exit(f"ERREUR : {variable} absente de l'environnement (lancer via docker compose run airflow-cli).")
    return service, mot_de_passe


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Vérifie les droits engineer / analyst (brief §8).")
    parser.add_argument("--analyste", help="compte nominatif du rôle analyst à tester (ex. ana_chloe)")
    parser.add_argument("--ingenieur", help="compte nominatif du rôle engineer à tester (ex. eng_alice)")
    args = parser.parse_args()

    analyste = compte(args.analyste, "svc_grafana", "SVC_GRAFANA_PASSWORD")
    ingenieur = compte(args.ingenieur, "svc_airflow", "SVC_AIRFLOW_PASSWORD")
    print(f"Contrôle des droits (brief §8) — analyst : {analyste[0]}, engineer : {ingenieur[0]}\n")

    controles = [
        ("analyst lit l'OLAP", None, lambda: lire_olap(analyste)),
        ("analyst ne peut pas écrire dans l'OLAP", "permission denied for table",
         lambda: ecrire_olap(analyste)),
        ("analyst ne peut pas se connecter à l'OLTP", "permission denied for database",
         lambda: se_connecter_oltp(analyste)),
        ("analyst ne lit pas les données brutes (olap.raw)", "permission denied for schema raw",
         lire_schema_reserve(analyste, "raw.clients")),
        ("analyst ne lit pas l'historique (olap.snapshots)", "permission denied for schema snapshots",
         lire_schema_reserve(analyste, "snapshots.snap_clients")),
        ("engineer crée, modifie et supprime dans l'OLTP", None,
         creer_modifier_supprimer(ingenieur, "oltp", "public")),
        ("engineer crée, modifie et supprime dans l'OLAP", None,
         creer_modifier_supprimer(ingenieur, "olap", "marts")),
        ("engineer et analyst ne sont pas superutilisateurs", None,
         lambda: aucun_superutilisateur(ingenieur)),
    ]
    conforme = executer(controles)
    bilan = "Tous les contrôles sont conformes" if conforme else "ÉCHEC : au moins un contrôle n'est pas conforme"
    print(f"\n{bilan} ({len(controles)} contrôles).")
    sys.exit(0 if conforme else 1)


if __name__ == "__main__":
    main()
