#!/usr/bin/env python3
"""Test de bout en bout de la chaîne : données vidées → lot 1 → lot 2 → relance du lot 2
→ droits du brief → sauvegardes complète et partielle → restauration de chacune → refus d'un fichier altéré
→ supervision (journaux rechargés, indicateurs mesurés) → tableau de bord Grafana
→ effacement RGPD d'un client, puis relance du lot 2 → maintenance hebdomadaire.

    python scripts/e2e.py          # demande confirmation : les données de la chaîne sont vidées
    python scripts/e2e.py --oui
    python scripts/e2e.py --oui --sans-sauvegarde --sans-supervision --sans-rgpd

Chaque lot passe par la vraie chaîne : arrivée dans sources/, DAG de l'ETL 1, qui déclenche
l'ETL 2 et attend sa fin. Après chaque étape, les volumes de l'OLTP et de l'entrepôt sont
comparés aux résultats attendus par le brief (§6). Les sauvegardes passent ensuite par le
conteneur backup : la base restaurée doit contenir les volumes du lot 2. Code de sortie 0 si
tout est conforme. Les sauvegardes produites restent dans backups/ (rétention habituelle).
Enfin, la supervision recharge les deux journaux dans ops : la table des sauvegardes doit
contenir toutes les lignes du fichier, et les objectifs propres à la chaîne de données
(réconciliation, tests dbt, fraîcheur, réussite, rejets) doivent être tenus. Grafana doit
servir le tableau de bord novashop-sla.
L'effacement RGPD anonymise le client 14 (deux versions dans l'historique) : son identité ne doit
plus être lisible nulle part, même après une relance du lot 2 qui la contient encore, et les
volumes du brief ne doivent pas bouger. La maintenance doit réussir toutes ses tâches.
"""
from __future__ import annotations

import argparse
import base64
import json
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
LOT1 = {"oltp.categories": 8, "oltp.produits": 80, "oltp.clients": 500, "oltp.ventes": 0,
        "marts.dim_client": 500, "marts.dim_produit": 80, "marts.dim_categorie": 8,
        "marts.fct_ventes": 0, "marts.dim_date": 0, "versions_courantes_clients": 500}
LOT2 = {"oltp.categories": 9, "oltp.produits": 85, "oltp.clients": 550, "oltp.ventes": 5000,
        "marts.dim_client": 595, "marts.dim_produit": 95, "marts.dim_categorie": 9,
        "marts.fct_ventes": 5000, "marts.dim_date": 655, "versions_courantes_clients": 550}
SCENARIO = [   # (étape, lot qui arrive, lot imposé au DAG, volumes attendus)
    ("lot 1", "lot1", None, LOT1),
    ("lot 2", "lot2", None, LOT2),
    ("relance du lot 2", None, "lot2", LOT2),     # rien ne doit changer
]
SAUVEGARDES = [   # (étape, script du conteneur backup, type, repères attendus dans la base restaurée)
    ("sauvegarde complète", "sauvegarde.sh", "complete", {}),
    ("sauvegarde partielle", "sauvegarde.sh", "partielle", {}),
    ("restauration complète", "test_restauration.sh", "complete",
     {"marts.fct_ventes": 5000, "marts.dim_client": 595, "snapshots.snap_clients": 595}),
    ("restauration partielle", "test_restauration.sh", "partielle",
     {"snapshots.snap_clients": 595, "snapshots.snap_produits": 95}),
    ("fichier altéré refusé", "verifier_alteration.sh", "", {}),
]


def executer(*commande: str, afficher: bool = True) -> subprocess.CompletedProcess:
    resultat = subprocess.run(commande, cwd=RACINE, capture_output=True, text=True, encoding="utf-8")
    if afficher:
        for ligne in resultat.stdout.splitlines():
            if ligne.strip() and not ligne.lstrip().startswith("Container "):
                print(f"    {ligne}")
    return resultat


def volumes() -> dict[str, int | None]:
    sortie = executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "-m",
                      "novashop.verification", afficher=False).stdout
    return json.loads([l for l in sortie.splitlines() if l.startswith("{")][-1])


def lignes_csv(chemin: Path) -> int:
    """Lignes de données d'un journal CSV (en-tête exclu ; aucun champ ne contient de saut de ligne)."""
    return max(0, len(chemin.read_text(encoding="utf-8").splitlines()) - 1) if chemin.is_file() else 0


def supervision() -> tuple[bool, int, dict, str]:
    """Supervision : DAG, puis journaux dans ops et objectifs propres à la chaîne de données."""
    attendu_sauvegardes = lignes_csv(RACINE / "backups" / "backup_log.csv")
    run = executer(sys.executable, "scripts/lancer_dag.py", "novashop_supervision_sla")
    sortie = executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "-m",
                      "novashop.supervision", "--json", afficher=False).stdout
    etat = json.loads([l for l in sortie.splitlines() if l.startswith("{")][-1])
    indicateurs, volumes = etat["indicateurs"], etat["volumes"]
    for code, mesure in indicateurs.items():
        print(f"    {'tenu    ' if mesure['respecte'] else 'NON TENU'} {code} = {mesure['valeur']}")
    ecarts = {}
    if volumes["ops.backup_log"] != attendu_sauvegardes:
        ecarts["ops.backup_log"] = (volumes["ops.backup_log"], attendu_sauvegardes)
    if volumes["ops.etl_log"] < 40:          # 3 lots : environ 80 étapes journalisées
        ecarts["ops.etl_log"] = (volumes["ops.etl_log"], "au moins 40")
    for code in ("reconciliation", "tests_dbt", "fraicheur_lots", "reussite_etapes", "taux_rejet"):
        if not indicateurs[code]["respecte"]:
            ecarts[code] = (indicateurs[code]["valeur"], "objectif tenu")
    return run.returncode == 0 and not ecarts, run.returncode, ecarts, "journaux dans ops, objectifs de la chaîne tenus"


def tableau_de_bord() -> tuple[bool, int, dict, str]:
    """Grafana répond, sa base est saine, et le tableau de bord provisionné est servi."""
    env = dict(l.split("=", 1) for l in (RACINE / ".env").read_text(encoding="utf-8").splitlines()
               if "=" in l and not l.lstrip().startswith("#"))
    jeton = base64.b64encode(f"admin:{env.get('GRAFANA_ADMIN_PASSWORD', '')}".encode()).decode()
    port = env.get("GRAFANA_HOST_PORT") or "3000"
    ecarts = {}
    for chemin, cle in (("/api/health", "database"), ("/api/dashboards/uid/novashop-sla", "dashboard")):
        requete = urllib.request.Request(f"http://127.0.0.1:{port}{chemin}", headers={"Authorization": f"Basic {jeton}"})
        try:
            with urllib.request.urlopen(requete, timeout=15) as reponse:
                contenu = json.loads(reponse.read())
            if cle not in contenu:
                ecarts[chemin] = ("réponse inattendue", cle)
            elif cle == "dashboard":
                print(f"    {contenu['dashboard']['title']} : {len(contenu['dashboard']['panels'])} panneaux")
        except Exception as exc:             # Grafana arrêté, mot de passe changé, tableau absent
            ecarts[chemin] = (type(exc).__name__, "HTTP 200")
    return not ecarts, 0, ecarts, f"tableau de bord servi sur http://localhost:{port}/d/novashop-sla"


CLIENT_EFFACE = 14      # deux versions (déménagement au lot 2) ; ni 3 ni 213, cités dans le guide


def cli_json(*arguments: str) -> dict:
    sortie = executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "-m", *arguments,
                      afficher=False).stdout
    return json.loads([l for l in sortie.splitlines() if l.startswith("{")][-1])


def effacement_rgpd() -> tuple[bool, int, dict, str]:
    """Anonymise un client, relance le lot 2 (qui contient encore son identité), puis contrôle."""
    effacement = executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "-m", "novashop.rgpd",
                          "anonymiser", str(CLIENT_EFFACE), "--reference", "E2E", "--oui")
    relance = executer(sys.executable, "scripts/lancer_dag.py", "novashop_etl1_csv_oltp", "--lot", "lot2")
    reste = cli_json("novashop.rgpd", "controler", str(CLIENT_EFFACE))
    print(f"    identité encore lisible : {reste}")
    obtenus = volumes()
    ecarts = {cle: (obtenus.get(cle), attendu) for cle, attendu in LOT2.items() if obtenus.get(cle) != attendu}
    ecarts.update({f"identité dans {cle}": (n, 0) for cle, n in reste.items() if n})
    code = effacement.returncode or relance.returncode
    return code == 0 and not ecarts, code, ecarts, "identité effacée partout, même après relance ; volumes inchangés"


def maintenance_hebdomadaire() -> tuple[bool, int, dict, str]:
    run = executer(sys.executable, "scripts/lancer_dag.py", "novashop_maintenance")
    return run.returncode == 0, run.returncode, {}, "7 tâches réussies (VACUUM, rétention, documentation, capacité)"


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Test de bout en bout (vide les données de la chaîne).")
    parser.add_argument("--oui", action="store_true", help="ne pas demander de confirmation")
    parser.add_argument("--sans-sauvegarde", action="store_true", help="ne pas tester les sauvegardes")
    parser.add_argument("--sans-supervision", action="store_true", help="ne pas tester la supervision ni Grafana")
    parser.add_argument("--sans-rgpd", action="store_true", help="ne pas tester l'effacement RGPD ni la maintenance")
    args = parser.parse_args()
    if not args.oui and input("Vider les données de la chaîne et tout rejouer ? [o/N] ").strip().lower() != "o":
        sys.exit("Abandon : rien n'a été modifié.")

    debut = time.monotonic()
    print("== Remise à zéro des données")
    executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "bootstrap/vider_donnees.py", "--oui")

    bilan = []
    for etape, arrivee, lot_impose, attendus in SCENARIO:
        print(f"== {etape}")
        if arrivee:
            executer(sys.executable, "scripts/arrive.py", arrivee)
        commande = [sys.executable, "scripts/lancer_dag.py", "novashop_etl1_csv_oltp"]
        run = executer(*commande, *(["--lot", lot_impose] if lot_impose else []))
        obtenus = volumes()
        ecarts = {cle: (obtenus.get(cle), attendu) for cle, attendu in attendus.items() if obtenus.get(cle) != attendu}
        bilan.append((etape, run.returncode == 0 and not ecarts, run.returncode, ecarts, "volumes du brief"))

    print("== droits du brief")            # §8 : l'analyst lit l'entrepôt, sans écrire ni voir la production
    droits = executer("docker", "compose", "run", "--rm", "-T", "airflow-cli", "python", "bootstrap/verifier_droits.py")
    bilan.append(("droits du brief", droits.returncode == 0, droits.returncode, {}, "8 contrôles conformes"))

    for etape, script, type_sauvegarde, reperes in ([] if args.sans_sauvegarde else SAUVEGARDES):
        print(f"== {etape}")
        run = executer("docker", "compose", "exec", "-T", "backup", "bash", f"/opt/backup/{script}",
                       *([type_sauvegarde] if type_sauvegarde else []))
        trouves = {cle: int(valeur) for cle, valeur in re.findall(r"([a-z_]+\.[a-z_]+)=(\d+)", run.stdout)}
        ecarts = {cle: (trouves.get(cle), attendu) for cle, attendu in reperes.items() if trouves.get(cle) != attendu}
        succes = ("volumes du lot 2 restaurés" if reperes
                  else "fichier horodaté produit" if script == "sauvegarde.sh" else "le test de restauration l'a rejeté")
        bilan.append((etape, run.returncode == 0 and not ecarts, run.returncode, ecarts, succes))

    if not args.sans_supervision:
        for etape, controle in (("supervision", supervision), ("tableau de bord Grafana", tableau_de_bord)):
            print(f"== {etape}")
            conforme, code, ecarts, succes = controle()
            bilan.append((etape, conforme, code, ecarts, succes))

    if not args.sans_rgpd:
        for etape, controle in (("effacement RGPD", effacement_rgpd), ("maintenance", maintenance_hebdomadaire)):
            print(f"== {etape}")
            conforme, code, ecarts, succes = controle()
            bilan.append((etape, conforme, code, ecarts, succes))

    print(f"\n== Bilan ({time.monotonic() - debut:.0f} s)")
    for etape, conforme, code, ecarts, succes in bilan:
        detail = succes if conforme else (f"échec (code {code}) ; " if code else "") + \
            ", ".join(f"{cle} = {obtenu} au lieu de {attendu}" for cle, (obtenu, attendu) in ecarts.items())
        print(f"  [{'OK' if conforme else 'KO'}] {etape:<24} {detail}")
    sys.exit(0 if all(ligne[1] for ligne in bilan) else 1)


if __name__ == "__main__":
    main()
