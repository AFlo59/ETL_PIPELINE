#!/usr/bin/env python3
"""Restauration RÉELLE de l'entrepôt (base olap) après un incident, à partir des sauvegardes.

    python scripts/restaurer_entrepot.py                 # dernière complète + partielle plus récente
    python scripts/restaurer_entrepot.py --complete backups/full/olap_complete_20261202_023000.dump
    python scripts/restaurer_entrepot.py --sans-partielle --oui

1. vérifie les empreintes SHA-256 des fichiers choisis ;
2. arrête ce qui lit ou écrit l'entrepôt (scheduler, triggerer, Grafana, sauvegardes) ;
3. restaure la complète dans une base neuve, olap_restauree, puis la partielle par-dessus
   (historique plus récent, jusqu'à 6 h de perte au lieu de 24 h) ;
4. contrôle les volumes, puis échange les bases : l'ancienne devient olap_avant_restauration_<date>,
   conservée tant que la restauration n'est pas validée ;
5. relance le bootstrap (droits de connexion) et redémarre les services ;
6. réapplique les effacements RGPD du registre : une sauvegarde plus ancienne qu'un effacement
   contient encore l'identité du client (le registre, lui, est dans la production) ;
7. relance l'ETL 2 : l'entrepôt est recalculé à partir de la production, qui n'a pas été touchée.

Ce qui est perdu : les versions d'historique créées entre la sauvegarde et l'incident.
Le superutilisateur n'agit qu'à l'intérieur du conteneur postgres-data (socket local) : aucun
mot de passe ne passe par la ligne de commande. Code de sortie 0 si tout a réussi.
"""
from __future__ import annotations

import argparse
import hashlib
import subprocess
import sys
from datetime import datetime
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SAUVEGARDES = RACINE / "backups"
SERVICES_ARRETES = ["airflow-scheduler", "airflow-triggerer", "grafana", "backup"]
REPERES = ("marts.fct_ventes", "marts.dim_client", "snapshots.snap_clients", "snapshots.snap_produits", "ops.lots")


def executer(*commande: str, verifier: bool = True, entree: str | None = None) -> str:
    resultat = subprocess.run(commande, cwd=RACINE, capture_output=True, text=True, encoding="utf-8", input=entree)
    if verifier and resultat.returncode != 0:
        sys.exit(f"ÉCHEC : {' '.join(commande[:6])} …\n{(resultat.stderr or resultat.stdout).strip()[-1500:]}")
    return resultat.stdout


def psql(base: str, requete: str) -> str:
    return executer("docker", "compose", "exec", "-T", "postgres-data", "psql", "-U", "postgres", "-d", base,
                    "-X", "-v", "ON_ERROR_STOP=1", "-At", "-c", requete).strip()


def derniere(dossier: Path, motif: str) -> Path | None:
    fichiers = sorted(dossier.glob(motif))
    return fichiers[-1] if fichiers else None


def verifier_empreinte(fichier: Path) -> None:
    empreinte = fichier.with_name(fichier.name + ".sha256")
    if not empreinte.is_file():
        sys.exit(f"ÉCHEC : empreinte absente pour {fichier.name}")
    attendue = empreinte.read_text(encoding="utf-8").split()[0]
    if hashlib.sha256(fichier.read_bytes()).hexdigest() != attendue:
        sys.exit(f"ÉCHEC : {fichier.name} ne correspond pas à son empreinte (fichier altéré ou incomplet)")
    print(f"  empreinte conforme : {fichier.relative_to(RACINE).as_posix()}")


def volumes(base: str) -> dict[str, str]:
    return {relation: psql(base, f"SELECT count(*) FROM {relation}") for relation in REPERES}


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)   # ordre des messages
    parser = argparse.ArgumentParser(description="Restauration réelle de la base olap à partir des sauvegardes.")
    parser.add_argument("--complete", type=Path, help="sauvegarde complète (défaut : la plus récente)")
    parser.add_argument("--partielle", type=Path, help="sauvegarde partielle (défaut : la plus récente, si plus récente que la complète)")
    parser.add_argument("--sans-partielle", action="store_true", help="restaurer la complète seule")
    parser.add_argument("--sans-etl2", action="store_true", help="ne pas relancer l'ETL 2 à la fin")
    parser.add_argument("--oui", action="store_true", help="ne pas demander de confirmation")
    args = parser.parse_args()

    complete = (RACINE / args.complete) if args.complete else derniere(SAUVEGARDES / "full", "olap_complete_*.dump")
    if not complete or not complete.is_file():
        sys.exit("ÉCHEC : aucune sauvegarde complète trouvée dans backups/full/")
    partielle = None
    if not args.sans_partielle:
        partielle = (RACINE / args.partielle) if args.partielle else derniere(SAUVEGARDES / "partial", "olap_snapshots_*.dump")
        horodatage = lambda f: f.stem.rsplit("_", 2)[-2] + f.stem.rsplit("_", 2)[-1]      # AAAAMMJJ + HHMMSS
        if partielle and not args.partielle and horodatage(partielle) <= horodatage(complete):
            partielle = None                     # pas plus récente que la complète : inutile

    print("== Fichiers")
    for fichier in filter(None, (complete, partielle)):
        verifier_empreinte(fichier)
    print(f"  complète  : {complete.name}\n  partielle : {partielle.name if partielle else '(aucune plus récente)'}")
    if not args.oui:
        reponse = input("Remplacer la base olap par cette sauvegarde (l'actuelle est conservée sous un autre nom) ? [o/N] ")
        if reponse.strip().lower() != "o":
            sys.exit("Abandon : rien n'a été modifié.")

    ancienne = f"olap_avant_restauration_{datetime.now():%Y%m%d_%H%M%S}"
    print("== Arrêt des services qui lisent ou écrivent l'entrepôt")
    executer("docker", "compose", "stop", *SERVICES_ARRETES)
    try:
        print("== Restauration dans olap_restauree")
        psql("postgres", "DROP DATABASE IF EXISTS olap_restauree")
        psql("postgres", "CREATE DATABASE olap_restauree OWNER engineer")
        for fichier, options in ((complete, []), (partielle, ["--clean", "--if-exists"])):
            if fichier is None:
                continue
            # chemin relatif : un chemin Windows (D:\…) serait pris pour un nom de conteneur
            executer("docker", "compose", "cp", fichier.relative_to(RACINE).as_posix(), "postgres-data:/tmp/restauration.dump")
            executer("docker", "compose", "exec", "-T", "postgres-data", "pg_restore", "-U", "postgres",
                     "-d", "olap_restauree", "--exit-on-error", *options, "/tmp/restauration.dump")
            executer("docker", "compose", "exec", "-T", "postgres-data", "rm", "-f", "/tmp/restauration.dump")
            print(f"  {fichier.name} restauré")
        restauree = volumes("olap_restauree")
        print("  volumes : " + ", ".join(f"{r}={n}" for r, n in restauree.items()))
        if int(restauree["snapshots.snap_clients"]) == 0:
            sys.exit("ÉCHEC : historique vide après restauration ; la base olap n'a pas été remplacée")

        print(f"== Échange des bases : olap → {ancienne}, olap_restauree → olap")
        psql("postgres", "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                         "WHERE datname IN ('olap', 'olap_restauree') AND pid <> pg_backend_pid()")
        psql("postgres", f"ALTER DATABASE olap RENAME TO {ancienne}")
        psql("postgres", "ALTER DATABASE olap_restauree RENAME TO olap")
    finally:
        print("== Redémarrage des services")
        executer("docker", "compose", "up", "-d", "--wait", verifier=False)

    print("== Bootstrap : droits de connexion et objets du dépôt")
    executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "bootstrap/bootstrap.py")
    print("== RGPD : effacements du registre réappliqués (avant l'ETL 2, pour l'historique)")
    print("  " + executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "-m", "novashop.rgpd",
                          "reappliquer").strip().splitlines()[-1])
    if not args.sans_etl2:
        print("== ETL 2 : entrepôt recalculé à partir de la production")
        sortie = subprocess.run([sys.executable, "scripts/lancer_dag.py", "novashop_etl2_oltp_olap"], cwd=RACINE)
        if sortie.returncode != 0:
            sys.exit("ÉCHEC : l'ETL 2 a échoué après la restauration (voir l'interface Airflow)")
    print("  volumes : " + ", ".join(f"{r}={n}" for r, n in volumes("olap").items()))
    print(f"\nRestauration terminée. Après validation, supprimer l'ancienne base :\n"
          f"  docker compose exec postgres-data psql -U postgres -c \"DROP DATABASE {ancienne}\"")


if __name__ == "__main__":
    main()
