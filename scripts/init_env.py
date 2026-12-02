#!/usr/bin/env python3
"""Prépare le poste de travail NovaShop : fichier .env et dossiers de travail.

    python scripts/init_env.py           # crée .env s'il n'existe pas ; sinon y ajoute seulement
                                         # les clés apparues depuis dans .env.example
    python scripts/init_env.py --force   # régénère .env avec de nouveaux secrets
                                         # (repartir alors de bases vides : docker compose down -v)

Bibliothèque standard uniquement : fonctionne sous Windows, WSL, Linux et macOS.
"""
from __future__ import annotations

import argparse
import base64
import os
import secrets
import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
MODELE = RACINE / ".env.example"
CIBLE = RACINE / ".env"

# Dossiers montés dans les conteneurs : ils doivent exister avant `docker compose up`,
# sinon Docker les crée au nom de root et les conteneurs ne peuvent pas y écrire (Linux).
DOSSIERS = (
    "dags", "logs", "config", "novashop", "sources", "rejects", "logs_etl",
    "backups/full", "backups/partial", "backups/logs", "secrets", "exports_rgpd",
)


def mot_de_passe() -> str:
    """48 caractères hexadécimaux : rien à échapper dans une URI de connexion ni dans un .pgpass."""
    return secrets.token_hex(24)


def uid_airflow() -> str:
    """Sous Linux/WSL, l'UID courant (les fichiers créés par les conteneurs restent à son nom) ; sinon 50000."""
    uid = os.getuid() if hasattr(os, "getuid") else 0
    return str(uid) if uid > 0 else "50000"


def valeurs_generees() -> dict[str, str]:
    valeurs = {
        "AIRFLOW_UID": uid_airflow(),
        # Clé Fernet : 32 octets aléatoires encodés en base64 « url-safe » (format exigé par Airflow)
        "FERNET_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
        "AIRFLOW_JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW_METADB_PASSWORD": mot_de_passe(),
        "_AIRFLOW_WWW_USER_PASSWORD": mot_de_passe(),
        "POSTGRES_ADMIN_PASSWORD": mot_de_passe(),
        "SVC_AIRFLOW_PASSWORD": mot_de_passe(),
        "SVC_BACKUP_PASSWORD": mot_de_passe(),
        "SVC_RESTORE_PASSWORD": mot_de_passe(),
        "SVC_GRAFANA_PASSWORD": mot_de_passe(),
        "GRAFANA_ADMIN_PASSWORD": mot_de_passe(),
    }
    for base in ("oltp", "olap"):
        valeurs[f"AIRFLOW_CONN_NOVASHOP_{base.upper()}"] = (
            f"postgresql://svc_airflow:{valeurs['SVC_AIRFLOW_PASSWORD']}@postgres-data:5432/{base}"
        )
    return valeurs


def ecrire_env() -> None:
    """Recopie .env.example en remplissant chaque clé vide qui a une valeur générée."""
    generees = valeurs_generees()
    lignes = []
    for ligne in MODELE.read_text(encoding="utf-8").splitlines():
        cle, egal, valeur = ligne.partition("=")
        if egal and not ligne.lstrip().startswith("#") and cle in generees and not valeur.strip():
            ligne = f"{cle}={generees[cle]}"
        lignes.append(ligne)
    CIBLE.write_text("\n".join(lignes) + "\n", encoding="utf-8", newline="\n")


def completer_env() -> list[str]:
    """Ajoute à un .env existant les clés du modèle qui lui manquent (nouvelle étape du projet),
    avec une valeur générée ou celle du modèle. Les valeurs existantes ne sont jamais touchées."""
    presentes = {ligne.partition("=")[0].strip() for ligne in CIBLE.read_text(encoding="utf-8").splitlines()
                 if "=" in ligne and not ligne.lstrip().startswith("#")}
    generees = valeurs_generees()
    ajouts = []
    for ligne in MODELE.read_text(encoding="utf-8").splitlines():
        cle, egal, valeur = ligne.partition("=")
        if egal and not ligne.lstrip().startswith("#") and cle not in presentes:
            ajouts.append(f"{cle}={generees.get(cle) if cle in generees and not valeur.strip() else valeur}")
    if ajouts:
        contenu = CIBLE.read_text(encoding="utf-8").rstrip("\n")
        contenu += "\n\n# --- Ajouté par scripts/init_env.py (clés apparues dans .env.example) ---\n"
        CIBLE.write_text(contenu + "\n".join(ajouts) + "\n", encoding="utf-8", newline="\n")
    return [ajout.partition("=")[0] for ajout in ajouts]


def main() -> None:
    # Accents lisibles aussi quand la sortie passe par un tube (Git Bash, redirection)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Crée .env (secrets générés) et les dossiers de travail.")
    parser.add_argument("--force", action="store_true", help="régénère .env avec de nouveaux secrets")
    args = parser.parse_args()

    for dossier in DOSSIERS:
        (RACINE / dossier).mkdir(parents=True, exist_ok=True)
    # Le conteneur de sauvegarde monte secrets/pgpass dès le premier démarrage : fichier vide
    # en attendant que le bootstrap l'écrive (sinon docker compose up échoue)
    (RACINE / "secrets" / "pgpass").touch(exist_ok=True)
    print("Dossiers de travail prêts.")

    if CIBLE.exists() and not args.force:
        ajoutees = completer_env()
        if ajoutees:
            print(f".env existe déjà : conservé, clé(s) ajoutée(s) : {', '.join(ajoutees)}.")
        else:
            print(".env existe déjà et il est complet : conservé (--force pour le régénérer).")
        return
    ecrire_env()
    print(".env créé, secrets générés. Ne le versionnez pas et ne le partagez pas.")
    print("Interface Airflow : utilisateur admin, mot de passe = _AIRFLOW_WWW_USER_PASSWORD dans .env")
    print("Grafana : utilisateur admin, mot de passe = GRAFANA_ADMIN_PASSWORD dans .env")


if __name__ == "__main__":
    main()
