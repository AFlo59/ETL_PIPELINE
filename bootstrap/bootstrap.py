#!/usr/bin/env python3
"""Bootstrap NovaShop : prépare PostgreSQL avant le premier run du pipeline.

À lancer depuis la racine du dépôt, une fois avant le premier run, puis après
chaque évolution du schéma :

    docker compose run --rm airflow-cli python bootstrap/bootstrap.py

1. rôles groupe engineer et analyst, comptes de service, utilisateurs nominatifs ;
2. bases oltp et olap (propriétaire engineer), fermées à PUBLIC ;
3. scripts bootstrap/sql/NN_<base>_*.sql, dans l'ordre, chacun dans sa base ;
4. fichier secrets/pgpass pour le conteneur de sauvegarde ;
5. paquets dbt (dbt deps), sans lesquels l'ETL 2 ne peut pas tourner.

Rejouable : chaque objet n'est créé que s'il manque, rien n'est supprimé. Les mots
de passe des comptes de service sont réalignés sur .env à chaque passage (pour en
changer un : modifier .env, relancer le bootstrap, puis redémarrer la stack).
"""
from __future__ import annotations

import os
import re
import secrets
import sys
from pathlib import Path

import psycopg
from psycopg import sql

HOTE, PORT = "postgres-data", 5432
BASES = ("oltp", "olap")
DOSSIER_SQL = Path(__file__).resolve().parent / "sql"
FICHIER_PGPASS = Path("/opt/airflow/secrets/pgpass")
FICHIER_MDP_INITIAUX = Path("/opt/airflow/secrets/mots_de_passe_initiaux.txt")

# Options imposées à chaque passage : aucun compte du projet n'est superutilisateur
OPTIONS_SURES = "NOSUPERUSER NOCREATEROLE NOREPLICATION NOBYPASSRLS"

# (compte, variable du mot de passe dans .env, rôle dont il est membre, options propres)
COMPTES_SERVICE = (
    ("svc_airflow", "SVC_AIRFLOW_PASSWORD", "engineer", "NOCREATEDB"),          # ETL, copie, dbt
    ("svc_grafana", "SVC_GRAFANA_PASSWORD", "analyst", "NOCREATEDB"),           # tableau de bord
    ("svc_backup", "SVC_BACKUP_PASSWORD", "pg_read_all_data", "NOCREATEDB"),    # pg_dump, lecture seule
    ("svc_restore", "SVC_RESTORE_PASSWORD", None, "CREATEDB"),                  # test de restauration
)
PRENOM_VALIDE = re.compile(r"^[a-z][a-z0-9_]{0,40}$")


def variable(nom: str) -> str:
    valeur = os.environ.get(nom, "").strip()
    if not valeur:
        sys.exit(f"ERREUR : la variable {nom} est vide. Lancer d'abord `python scripts/init_env.py`.")
    return valeur


def connecter(base: str) -> psycopg.Connection:
    return psycopg.connect(host=HOTE, port=PORT, dbname=base, user="postgres",
                           password=variable("POSTGRES_ADMIN_PASSWORD"),
                           autocommit=True, connect_timeout=10)


def role_existe(cur: psycopg.Cursor, nom: str) -> bool:
    return cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [nom]).fetchone() is not None


def assurer_membre(cur: psycopg.Cursor, membre: str, groupe: str) -> None:
    deja = cur.execute(
        """SELECT 1 FROM pg_auth_members m
             JOIN pg_roles g ON g.oid = m.roleid
             JOIN pg_roles u ON u.oid = m.member
            WHERE g.rolname = %s AND u.rolname = %s""",
        [groupe, membre],
    ).fetchone()
    if not deja:
        cur.execute(sql.SQL("GRANT {} TO {}").format(sql.Identifier(groupe), sql.Identifier(membre)))


def travailler_sous_engineer(cur: psycopg.Cursor, compte: str) -> None:
    """À la connexion, le compte prend le rôle engineer : ce qu'il crée appartient au groupe,
    donc n'importe quel autre engineer peut le modifier ou le supprimer."""
    cur.execute(sql.SQL("ALTER ROLE {} SET role = 'engineer'").format(sql.Identifier(compte)))


def assurer_groupe(cur: psycopg.Cursor, nom: str) -> None:
    cree = not role_existe(cur, nom)
    if cree:
        cur.execute(sql.SQL("CREATE ROLE {}").format(sql.Identifier(nom)))
    # un rôle groupe ne se connecte pas : on s'y rattache par des comptes nominatifs
    cur.execute(sql.SQL("ALTER ROLE {} NOLOGIN NOCREATEDB " + OPTIONS_SURES).format(sql.Identifier(nom)))
    print(f"  rôle groupe        {nom:<14} {'créé' if cree else 'existe'}")


def assurer_compte_service(cur: psycopg.Cursor, nom: str, var: str, groupe: str | None, options: str) -> None:
    cree = not role_existe(cur, nom)
    if cree:
        cur.execute(sql.SQL("CREATE ROLE {}").format(sql.Identifier(nom)))
    cur.execute(
        sql.SQL("ALTER ROLE {} LOGIN PASSWORD {} " + options + " " + OPTIONS_SURES)
        .format(sql.Identifier(nom), sql.Literal(variable(var)))
    )
    if groupe:
        assurer_membre(cur, nom, groupe)
    if groupe == "engineer":
        travailler_sous_engineer(cur, nom)
    print(f"  compte de service  {nom:<14} {'créé' if cree else 'existe'} ({groupe or options})")


def assurer_nominatif(cur: psycopg.Cursor, prenom: str, groupe: str) -> tuple[str, str | None]:
    """Crée eng_<prénom> ou ana_<prénom> avec un mot de passe initial aléatoire, renvoyé à la
    création seulement ; il n'est jamais réinitialisé ensuite (chacun change le sien avec \\password)."""
    nom = f"{'eng' if groupe == 'engineer' else 'ana'}_{prenom}"
    mot_de_passe = None
    if not role_existe(cur, nom):
        mot_de_passe = secrets.token_urlsafe(12)
        cur.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}")
                    .format(sql.Identifier(nom), sql.Literal(mot_de_passe)))
    cur.execute(sql.SQL("ALTER ROLE {} LOGIN NOCREATEDB " + OPTIONS_SURES).format(sql.Identifier(nom)))
    assurer_membre(cur, nom, groupe)
    if groupe == "engineer":
        travailler_sous_engineer(cur, nom)
    print(f"  utilisateur        {nom:<14} {'créé' if mot_de_passe else 'existe'} (membre de {groupe})")
    return nom, mot_de_passe


def prenoms(var: str) -> list[str]:
    liste = [p.strip().lower() for p in os.environ.get(var, "").split(",") if p.strip()]
    for prenom in liste:
        if not PRENOM_VALIDE.match(prenom):
            sys.exit(f"ERREUR : prénom invalide dans {var} : {prenom!r} (minuscules, chiffres, _).")
    return liste


def assurer_base(cur: psycopg.Cursor, base: str) -> None:
    creee = cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", [base]).fetchone() is None
    if creee:
        cur.execute(sql.SQL("CREATE DATABASE {} OWNER engineer").format(sql.Identifier(base)))
    cur.execute(sql.SQL("ALTER DATABASE {} OWNER TO engineer").format(sql.Identifier(base)))
    # personne ne s'y connecte sans droit explicite (engineer, propriétaire, garde tous les droits)
    cur.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(base)))
    print(f"  base {base:<6} {'créée' if creee else 'existe'} : propriétaire engineer, fermée à PUBLIC")


def executer_scripts() -> None:
    """Chaque fichier NN_<base>_*.sql est exécuté dans sa base, dans l'ordre des numéros.
    Sans paramètre, psycopg envoie le fichier d'un bloc : PostgreSQL l'exécute en une seule
    transaction implicite, donc un fichier s'applique entièrement ou pas du tout."""
    fichiers = sorted(DOSSIER_SQL.glob("[0-9][0-9]_*.sql"))
    if not fichiers:
        sys.exit(f"ERREUR : aucun script dans {DOSSIER_SQL}")
    for fichier in fichiers:
        base = fichier.stem.split("_")[1]
        if base not in BASES:
            sys.exit(f"ERREUR : {fichier.name} vise une base inconnue ({base!r}, attendu : {', '.join(BASES)}).")
        with connecter(base) as conn:
            conn.execute(fichier.read_text(encoding="utf-8"))
        print(f"  {fichier.name:<26} appliqué dans {base}")


def ecrire_pgpass() -> None:
    lignes = [
        f"{HOTE}:{PORT}:olap:svc_backup:{variable('SVC_BACKUP_PASSWORD')}",
        f"{HOTE}:{PORT}:*:svc_restore:{variable('SVC_RESTORE_PASSWORD')}",
    ]
    FICHIER_PGPASS.parent.mkdir(parents=True, exist_ok=True)
    FICHIER_PGPASS.write_text("\n".join(lignes) + "\n", encoding="utf-8")
    # Sans effet sur un disque Windows : le conteneur de sauvegarde recopie le fichier en 0600
    FICHIER_PGPASS.chmod(0o600)
    print(f"  {FICHIER_PGPASS} écrit (svc_backup, svc_restore)")


def installer_paquets_dbt() -> None:
    """dbt_utils et consorts (dbt/novashop/packages.yml), téléchargés dans dbt/novashop/dbt_packages/."""
    from novashop.etl2.dbt_runner import executer

    execution = executer(["deps"])
    if not execution.reussie:
        print(execution.sortie[-2000:])
        sys.exit("ERREUR : dbt deps a échoué (accès à Internet ? inspection HTTPS : voir docker/certs/README.md).")
    installes = [l.split("Installed from version")[-1].strip() for l in execution.sortie.splitlines() if "Installed from" in l]
    print(f"  paquets dbt installés ({', '.join(installes) or 'à jour'})")


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    nouveaux: list[tuple[str, str]] = []

    print("1. Rôles et comptes")
    with connecter("postgres") as conn:
        cur = conn.cursor()
        for groupe in ("engineer", "analyst"):
            assurer_groupe(cur, groupe)
        for compte in COMPTES_SERVICE:
            assurer_compte_service(cur, *compte)
        for groupe, var in (("engineer", "ENGINEERS"), ("analyst", "ANALYSTS")):
            for prenom in prenoms(var):
                nom, mot_de_passe = assurer_nominatif(cur, prenom, groupe)
                if mot_de_passe:
                    nouveaux.append((nom, mot_de_passe))

        print("2. Bases")
        for base in BASES:
            assurer_base(cur, base)
        cur.execute("GRANT CONNECT ON DATABASE olap TO analyst, svc_backup")
        print("  CONNECT sur olap accordé à analyst et svc_backup ; oltp réservée à engineer")

    print("3. Objets (bootstrap/sql)")
    executer_scripts()

    print("4. Fichier .pgpass du conteneur de sauvegarde")
    ecrire_pgpass()

    print("5. Paquets dbt (dbt deps)")
    installer_paquets_dbt()

    if nouveaux:
        # Jamais affichés dans la console (elle peut être journalisée) : écrits dans secrets/, hors de git
        with FICHIER_MDP_INITIAUX.open("a", encoding="utf-8") as fichier:
            for nom, mot_de_passe in nouveaux:
                fichier.write(f"{nom} {mot_de_passe}\n")
        print(f"\n{len(nouveaux)} nouvel(s) utilisateur(s) : {', '.join(nom for nom, _ in nouveaux)}.")
        print("Mots de passe initiaux dans secrets/mots_de_passe_initiaux.txt : les transmettre à chacun,")
        print("puis supprimer ce fichier. Chacun change le sien à la première connexion avec \\password.")
    print("\nBootstrap terminé.")


if __name__ == "__main__":
    main()
