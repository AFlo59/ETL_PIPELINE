# NovaShop — chaîne de données

Chaîne de données de l'e-commerce fictif NovaShop. Des fichiers CSV arrivent par lots : ils sont chargés dans une base de production (OLTP), puis historisés et modélisés dans un entrepôt (OLAP). Airflow orchestre l'ensemble. Le cahier des charges est `Brief_NovaShop.pdf` ; l'architecture et ses choix sont détaillés dans [docs/PLAN_ARCHITECTURE.md](docs/PLAN_ARCHITECTURE.md).

## Avancement

| Étape | Contenu | État |
|---|---|---|
| 1 | Socle : Docker (PostgreSQL 18, Airflow 3.4), bootstrap des bases, des rôles et des droits | ✅ terminée |
| 2 | ETL 1 : CSV → OLTP (règles du brief, rejets, journal, DAG, alerte) | ✅ terminée |
| 3 | dbt : snapshots, dimensions, faits, tests | ✅ terminée |
| 4 | ETL 2 : OLTP → OLAP automatisé, enchaînement des lots, test de bout en bout | ✅ terminée |
| 5 | Sauvegardes : conteneur cron + `pg_dump` 18, complète et partielle, restauration testée | ✅ terminée |
| 6 | SLA : indicateurs, objectifs, supervision, incidents et tableau de bord Grafana | ✅ terminée |
| 7 | RGPD (accès, effacement, conservation) et maintenance hebdomadaire | ✅ terminée |
| 8 | Documentation finale (runbook, décisions), restauration réelle testée, démonstration | ✅ terminée |

## Prérequis

- Docker Desktop (moteur WSL2 sous Windows). La stack utilise environ 1,5 Go de RAM.
- Python 3.10 ou plus sur le poste, pour les scripts de `scripts/` (aucune dépendance).

## Démarrage

Depuis la racine du dépôt, dans PowerShell, WSL ou un terminal Linux :

```bash
python scripts/init_env.py                                               # 1. .env et secrets générés
docker compose build                                                     # 2. images du projet (Airflow, sauvegarde)
docker compose up -d --wait                                              # 3. PostgreSQL, Airflow, sauvegardes, Grafana
docker compose run --rm airflow-cli python bootstrap/bootstrap.py        # 4. rôles, bases, tables, droits, .pgpass, paquets dbt
docker compose run --rm airflow-cli python bootstrap/verifier_droits.py  # 5. contrôle des droits
```

Sous WSL ou Linux, écrire `python3` au lieu de `python`, ou utiliser `make` (voir plus bas).

Interface Airflow : <http://localhost:8080>, utilisateur `admin`, mot de passe `_AIRFLOW_WWW_USER_PASSWORD` du fichier `.env`.
Tableau de bord Grafana : <http://localhost:3000>, utilisateur `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` du fichier `.env`.

Sur un poste déjà installé, après une mise à jour du dépôt : relancer `python scripts/init_env.py`. Il garde le `.env` existant et y ajoute seulement les clés nouvelles, avec des secrets générés.

### Si la construction échoue avec `CERTIFICATE_VERIFY_FAILED`

Un antivirus ou un proxy inspecte le trafic HTTPS : c'est le cas de Norton sur le poste où le projet a été monté. Exporter son autorité racine, puis reconstruire :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\exporter_ca_windows.ps1
docker compose build
```

Détails dans [docker/certs/README.md](docker/certs/README.md).

## Documentation

| Document | Pour qui, pour quoi |
|---|---|
| [docs/Guide_NovaShop.pdf](docs/Guide_NovaShop.pdf) | Mise en place pas à pas, aide-mémoire des commandes, fonctionnement, vérifications de chaque étape, démonstration |
| [docs/RUNBOOK.md](docs/RUNBOOK.md) | Exploitation : lots, alertes, sauvegardes, restauration après incident, comptes, tâches périodiques |
| [docs/SLA.md](docs/SLA.md) | Définitions SLA / SLO / SLI, indicateurs et cibles, lecture du tableau de bord |
| [docs/RGPD.md](docs/RGPD.md) | Registre du traitement, données personnelles, droits d'accès et d'effacement, conservation |
| [docs/DECISIONS.md](docs/DECISIONS.md) | Les 13 choix structurants, avec leur contexte et leurs conséquences |
| [docs/PLAN_ARCHITECTURE.md](docs/PLAN_ARCHITECTURE.md) | Architecture détaillée, et écarts constatés à l'implémentation, étape par étape |
| `dbt/novashop/documentation/index.html` | Documentation de l'entrepôt (tables, colonnes, tests, lignage), régénérée chaque semaine |

Le guide PDF a pour source `docs/guide/guide_novashop.html` ; on le régénère avec `python scripts/generer_guide_pdf.py`.

## Faire passer un lot de bout en bout

```bash
python scripts/arrive.py lot1                              # le lot arrive dans sources/lot1/ (+ témoin _READY)
python scripts/lancer_dag.py novashop_etl1_csv_oltp        # ETL 1 puis ETL 2 pour le plus ancien lot prêt
python scripts/lancer_dag.py novashop_etl1_csv_oltp --lot lot2   # impose un lot (retraitement)
```

Le DAG `novashop_etl1_csv_oltp` tourne aussi tout seul, toutes les heures, une fois activé dans l'interface. À chaque exécution, il traite **un** lot, le plus ancien qui n'est pas terminé :

1. `valider_fichiers` contrôle l'encodage et l'en-tête de chaque fichier, avant tout chargement ;
2. `charger_*` applique les règles du brief (§4), écrit les rejets à part et charge l'OLTP ;
3. `declencher_etl2` lance l'ETL 2 (`novashop_etl2_oltp_olap`) et attend sa fin. L'ETL 2 copie l'OLTP vers `raw`, puis enchaîne les tests des sources, le snapshot, les modèles et les tests de l'entrepôt ;
4. `cloturer_lot` marque alors le lot `ok` dans `ops.lots`. Si une étape échoue, dans l'ETL 1 ou l'ETL 2, c'est `signaler_echec_lot` qui le marque `erreur` : il sera repris au run suivant, et les lots suivants l'attendront.

Le lot suivant ne passe donc jamais avant que l'entrepôt ait photographié le précédent : c'est la condition pour obtenir les 595 versions de clients. Compter environ une minute par lot.

Où regarder :

| Quoi | Où |
|---|---|
| Une ligne par fichier, table copiée ou nœud dbt, et par étape (brief §7) | `logs_etl/etl_log.csv` |
| Lignes rejetées, avec leur motif et leurs valeurs d'origine | `rejects/<lot>/<fichier>_rejets_<horodatage>.csv` |
| État de chaque lot | table `ops.lots` de la base `olap` |
| Détail d'une tâche | interface Airflow, ou `logs/` |

Relancer un lot déjà chargé ne change rien : les lignes identiques ne sont pas réécrites, les ventes déjà présentes sont ignorées, et le snapshot ne crée aucune version.

### Test de bout en bout

```bash
python scripts/e2e.py        # ⚠ vide les données de la chaîne (demande confirmation)
```

Ce test rejoue toute la chaîne depuis des données vides : lot 1, lot 2, puis relance forcée du lot 2. Après chaque étape, il compare les volumes de l'OLTP et de l'entrepôt aux résultats attendus par le brief. Il contrôle ensuite les droits du brief (8 contrôles). Il finit par une sauvegarde complète et une partielle, qu'il restaure : la base restaurée doit contenir les volumes du lot 2. Il vérifie qu'un fichier de sauvegarde altéré est refusé. Il lance enfin la supervision : les journaux doivent être rechargés dans `ops`, les objectifs propres à la chaîne de données tenus, et Grafana doit servir le tableau de bord. Il efface enfin un client (RGPD) et relance le lot 2, qui contient encore son identité : elle ne doit réapparaître nulle part, et les volumes ne doivent pas bouger. Puis il lance la maintenance. Il prend environ 6 minutes et se termine en erreur au premier écart. `--sans-sauvegarde`, `--sans-supervision` et `--sans-rgpd` sautent ces parties.

### Alertes Slack

Toute tâche en échec, une fois ses retries épuisés, produit une alerte qui nomme le pipeline (`dag_id`), l'étape (`task_id`) et l'erreur. Pour l'ETL 2, l'erreur nomme aussi les nœuds dbt en échec, par exemple « dbt test : 1 en échec : montant_coherent ». Pour l'envoyer sur Slack, créer un *Incoming Webhook* (application Slack, canal `#novashop-alertes`), coller son URL dans `SLACK_WEBHOOK_URL` du `.env`, puis `docker compose up -d`. Tant que la variable est vide, l'alerte est écrite dans le log de la tâche.

Chaque alerte ouvre aussi un incident numéroté dans `ops.incidents`, et le message donne ce numéro. La personne qui prend l'alerte l'acquitte : c'est ce qui mesure le délai de réaction (voir « Niveaux de service »).

Pour vérifier l'alerte avec un lot corrompu, puis nettoyer :

```bash
python scripts/arrive.py tests/fixtures/lot_entete_casse --sans-temoin
python scripts/lancer_dag.py novashop_etl1_csv_oltp --lot lot_entete_casse    # échoue à valider_fichiers
```

Ensuite, supprimer `sources/lot_entete_casse/` et sa ligne de `ops.lots`.

## Entrepôt (dbt : OLTP → OLAP)

Le projet dbt est dans `dbt/novashop/`. Il construit, dans la base `olap` :

| Schéma | Objets | Rôle |
|---|---|---|
| `raw` | copie conforme de l'OLTP | rechargée par `novashop/etl2/copie.py` (dbt ne lit pas une autre base) |
| `snapshots` | `snap_clients`, `snap_produits` | historique SCD2, stratégie `check` sur les colonnes métier |
| `staging` | `stg_categories`, `stg_ventes` | vues de mise en forme |
| `marts` | `dim_client`, `dim_produit` (type 2), `dim_categorie` (type 1), `dim_date`, `fct_ventes` | schéma en flocon, lisible par l'analyst |

L'ETL 2 (`novashop_etl2_oltp_olap`) met l'entrepôt à jour après chaque lot, déclenché par l'ETL 1. On peut aussi le faire à la main, avec exactement le même enchaînement :

```bash
docker compose run --rm airflow-cli python -m novashop.etl2.entrepot
```

L'ETL 2 copie l'OLTP vers `raw`, puis enchaîne les 4 phases dbt, et s'arrête à la première en échec :

1. **tests des sources**, avant le snapshot : une source douteuse créerait de fausses versions dans l'historique ;
2. **snapshot** ;
3. **modèles** ;
4. **tests de l'entrepôt** : unicité, relations du flocon, une seule version courante, périodes sans chevauchement, montants cohérents, réconciliation OLTP/OLAP.

Volumes obtenus, conformes au brief :

| Table | Après le lot 1 | Après le lot 2 |
|---|---|---|
| `dim_client` | 500 | 595 (45 clients ont 2 versions) |
| `dim_produit` | 80 | 95 (10 produits recatégorisés) |
| `dim_categorie` | 8 | 9 |
| `fct_ventes` | 0 | 5 000 |
| `dim_date` | 0 | 655 |

L'historique n'est juste que si l'entrepôt est mis à jour **après chaque lot**. Si l'on charge les lots 1 et 2 dans l'OLTP puis qu'on lance dbt une seule fois, on obtient 550 versions de clients au lieu de 595. Pour tout rejouer depuis le début :

```bash
docker compose run --rm airflow-cli python bootstrap/vider_donnees.py   # vide les données, garde la structure
```

Puis, pour chaque lot dans l'ordre : `scripts/arrive.py`, puis l'ETL 1 (qui déclenche l'ETL 2). C'est ce que fait `scripts/e2e.py`.

Les 4 phases s'exécutent après la construction des tables. Un défaut de données qui contournerait l'ETL 1 serait donc signalé par les tests (alerte et ligne d'erreur dans le journal), mais seulement une fois déjà présent dans les marts. C'est pourquoi les règles du brief sont appliquées dès l'ETL 1.

Une commande dbt quelconque se lance dans le conteneur avec les identifiants de la connexion Airflow : `docker compose run --rm airflow-cli python -m novashop.etl2.dbt_runner ls --resource-type model`.

## Sauvegardes (cron + `pg_dump`)

Le conteneur `backup` (image `postgres:18`, donc `pg_dump` 18, comme le serveur) sauvegarde l'entrepôt selon la planification de `scripts/backup/crontab`, au fuseau Europe/Paris :

| Opération | Contenu | Quand | Fichier | Conservation |
|---|---|---|---|---|
| Sauvegarde complète | toute la base `olap` | chaque nuit à 02:30 | `backups/full/olap_complete_AAAAMMJJ_HHMMSS.dump` | 14 jours |
| Sauvegarde partielle | schéma `snapshots` : l'historique, qui n'existe nulle part ailleurs | toutes les 6 h (00:45, 06:45, 12:45, 18:45) | `backups/partial/olap_snapshots_AAAAMMJJ_HHMMSS.dump` | 7 jours |
| Test de restauration | dernière complète, puis dernière partielle | le dimanche à 03:30 et 03:45 | ligne dans `backups/backup_log.csv` | — |
| Purge | rétention ; les 3 plus récentes de chaque type sont toujours gardées | chaque nuit à 04:15 | — | — |

- **Mot de passe** : le compte `svc_backup` (lecture seule) s'authentifie par le fichier `.pgpass`. Le bootstrap l'écrit dans `secrets/pgpass`, monté comme secret Docker et recopié en 0600 à chaque sauvegarde. Aucun mot de passe dans les scripts, la crontab ou les commandes.
- **Fichiers** : format *custom* de `pg_dump` (compressé, restauration sélective), avec une empreinte `.sha256`. L'écriture passe par un fichier `.part`, renommé à la fin : un `.dump` est toujours complet.
- **Restauration testée** : `svc_restore` crée une base jetable `olap_restore_test`, y restaure la sauvegarde (`pg_restore --exit-on-error`), vérifie que chaque table contient exactement les lignes du fichier, puis supprime la base. Après le lot 2, il retrouve 595 versions de clients et 5 000 ventes.
- **Horaires** : décalés de l'heure pile, où l'ETL 1 cherche un nouveau lot.
- **Journal** : `backups/backup_log.csv` (une ligne par opération, rechargé chaque heure dans `ops.backup_log` pour les indicateurs), `backups/logs/sauvegardes.log` et `docker compose logs backup`.

```bash
docker compose exec backup crontab -l                                    # planification
docker compose exec backup bash /opt/backup/sauvegarde.sh complete       # sauvegarde immédiate (ou partielle)
docker compose exec backup bash /opt/backup/test_restauration.sh         # restaure la dernière complète (ou partielle)
docker compose exec backup bash /opt/backup/verifier_cron.sh             # prouve que cron déclenche bien (≈ 1 min)
docker compose exec backup bash /opt/backup/verifier_alteration.sh       # prouve qu'un fichier altéré est refusé
docker compose exec backup bash /opt/backup/purge.sh --simulation        # ce que la rétention supprimerait
```

Les sauvegardes restent sur le même disque que les bases. Pour respecter la règle 3-2-1, copier `backups/` ailleurs.

**Restauration réelle après incident** (procédure détaillée dans le [runbook](docs/RUNBOOK.md)) :

```bash
python scripts/restaurer_entrepot.py         # dernière complète + partielle plus récente ; l'ancienne base est conservée
```

Le script vérifie les empreintes et arrête ce qui touche l'entrepôt. Il restaure dans une base neuve, contrôle les volumes, puis échange les bases. Il réapplique ensuite les effacements RGPD, plus récents que la sauvegarde, et relance l'ETL 2. Testé : volumes du brief retrouvés, identité des clients effacés toujours illisible.

## Niveaux de service (SLA) et tableau de bord

Définitions, engagement, indicateurs, cibles et lecture du tableau de bord : [docs/SLA.md](docs/SLA.md).

| # | Indicateur | Objectif | | # | Indicateur | Objectif |
|---|---|---|---|---|---|---|
| 1 | Fraîcheur des lots (dépôt → entrepôt en moins de 2 h) | ≥ 95 % | | 7 | Alertes prises en charge en moins de 4 h ouvrées | 100 % |
| 2 | Réussite des étapes | ≥ 95 % | | 8 | Sauvegardes et restaurations réussies (7 jours) | 100 % |
| 3 | Durée d'un lot (95e centile) | ≤ 10 min | | 9 | Âge de la dernière sauvegarde complète | ≤ 26 h |
| 4 | Lignes rejetées | ≤ 2 % | | 10 | Âge de la dernière sauvegarde de l'historique | ≤ 7 h |
| 5 | Tests dbt réussis | 100 % | | 11 | Âge du dernier test de restauration | ≤ 8 jours |
| 6 | Réconciliation OLTP → entrepôt | 100 % | | | | |

- **Calcul** : des vues SQL du schéma `ops` (`ops.v_sli`), définies avec les cibles dans `bootstrap/sql/50_olap_supervision.sql`. Grafana et la supervision lisent les mêmes chiffres.
- **Supervision** : le DAG `novashop_supervision_sla`, actif dès le démarrage, tourne à HH:50. Il recharge `etl_log.csv` et `backup_log.csv` dans `ops` (`TRUNCATE` + `COPY`, en une transaction), mesure les indicateurs et les historise. Pour chaque objectif qui passe au rouge, il ouvre un incident et envoie une alerte.
- **Prise en charge d'une alerte** : DAG `novashop_acquitter_incident`, depuis son formulaire dans l'interface Airflow ou en ligne de commande. Le délai jusqu'à la prise en charge, en heures ouvrées, est l'indicateur 7.
- **Grafana** (<http://localhost:3000/d/novashop-sla>) : source de données et tableau de bord provisionnés par fichiers (`docker/grafana/`). Grafana lit l'entrepôt avec `svc_grafana` : rôle analyst, transactions en lecture seule, aucun accès à `raw` ni aux données personnelles.

```bash
python scripts/lancer_dag.py novashop_supervision_sla                        # recharge les journaux, mesure les objectifs
docker compose run --rm airflow-cli python -m novashop.supervision            # indicateurs dans le terminal
python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=3 -p par=alice   # prend en charge l'alerte n° 3
```

## RGPD et maintenance

Registre du traitement, inventaire des données personnelles, procédures et durées de conservation : [docs/RGPD.md](docs/RGPD.md).

```bash
docker compose run --rm airflow-cli python -m novashop.rgpd exporter 42                              # droit d'accès → exports_rgpd/
docker compose run --rm airflow-cli python -m novashop.rgpd anonymiser 42 --reference DEM-2026-001    # droit à l'effacement (irréversible)
docker compose run --rm airflow-cli python -m novashop.rgpd controler 42                             # identité encore lisible : 0 partout
docker compose run --rm airflow-cli python -m novashop.rgpd registre                                 # clients anonymisés
```

- **Effacement** : l'identité est anonymisée dans l'OLTP, `raw`, **toutes les versions** de l'historique, `dim_client` et les rejets. Le client est inscrit dans `oltp.public.rgpd_effacements`, que l'ETL 1 consulte : un lot qui renverrait son identité la voit anonymisée avant chargement. Le `client_id` et les ventes restent, donc les chiffres ne changent pas. Les sauvegardes expirent en 14 jours au plus.
- **Minimisation** : `dim_client`, lisible par l'analyst, n'a ni téléphone ni date de naissance ; journaux, erreurs et alertes ne contiennent aucune donnée personnelle.

Le DAG `novashop_maintenance` tourne **chaque dimanche à 05:20**, après les tests de restauration et la purge des sauvegardes :

| Tâche | Rôle |
|---|---|
| `conservation_rgpd` | Anonymise les clients sans achat ni mise à jour depuis 3 ans |
| `vacuum_oltp`, `vacuum_olap` | `VACUUM (ANALYZE)` : place libérée et statistiques à jour |
| `purger_rejets` | Supprime les rejets de plus de 30 jours (données personnelles) |
| `archiver_journal` | Déplace les lignes du journal de plus d'un an vers `logs_etl/archives/etl_log_<année>.csv` |
| `documenter_dbt` | Documentation de l'entrepôt (tables, colonnes, tests, lignage) : `dbt/novashop/documentation/index.html` |
| `mesurer_capacite` | Taille des bases et des dossiers dans `ops.capacite`, affichée dans Grafana |

```bash
python scripts/lancer_dag.py novashop_maintenance       # la lancer tout de suite (environ 10 s)
```

Chaque mois, à la main : purge des anciennes métadonnées d'Airflow, mises à jour de correctifs des images, revue des comptes et des droits (voir le runbook).

## Commandes

| make (WSL, Linux, macOS) | Commande directe (PowerShell) | Rôle |
|---|---|---|
| `make init` | `python scripts/init_env.py` | Crée `.env` et les dossiers de travail |
| `make build` | `docker compose build` | Construit les images (Airflow, sauvegarde) ; Grafana est téléchargé au premier `up` |
| `make up` | `docker compose up -d --wait` | Démarre la stack |
| `make down` | `docker compose down` | Arrête la stack (données conservées) |
| `make ps` | `docker compose ps` | État des services |
| `make logs` | `docker compose logs -f --tail=100` | Journaux des services |
| `make bootstrap` | `docker compose run --rm airflow-cli python bootstrap/bootstrap.py` | Rôles, bases, tables, droits (rejouable) |
| `make droits` | `docker compose run --rm airflow-cli python bootstrap/verifier_droits.py` | Contrôle des droits du brief (§8) |
| `make controle` | `python scripts/lancer_dag.py novashop_controle_connexions` | Test de bout en bout d'Airflow |
| `make arrive LOT=1` | `python scripts/arrive.py lot1` | Simule l'arrivée d'un lot |
| `make etl1` (ou `LOT=2`) | `python scripts/lancer_dag.py novashop_etl1_csv_oltp [--lot lot2]` | Lance l'ETL 1 et attend la fin |
| `make entrepot` | `docker compose run --rm airflow-cli python -m novashop.etl2.entrepot` | Met l'entrepôt à jour (copie + dbt) |
| `make dbt ARGS="…"` | `docker compose run --rm airflow-cli python -m novashop.etl2.dbt_runner …` | Commande dbt quelconque |
| `make test` | `docker compose run --rm airflow-cli python -m pytest tests -p no:cacheprovider -q` | Tests (dans le conteneur) |
| `make e2e` | `python scripts/e2e.py` | ⚠ Test de bout en bout, sauvegardes et supervision comprises (vide les données) |
| `make sauvegarde [TYPE=partielle]` | `docker compose exec backup bash /opt/backup/sauvegarde.sh complete` | Sauvegarde immédiate |
| `make restauration [TYPE=partielle]` | `docker compose exec backup bash /opt/backup/test_restauration.sh complete` | Test de restauration de la dernière sauvegarde |
| `make cron` | `docker compose exec backup bash /opt/backup/verifier_cron.sh` | Prouve que cron déclenche les sauvegardes |
| `make alteration` | `docker compose exec backup bash /opt/backup/verifier_alteration.sh` | Prouve qu'un fichier altéré est refusé |
| `make purge [ARGS=--simulation]` | `docker compose exec backup bash /opt/backup/purge.sh` | Rétention des sauvegardes |
| `make sauvegardes` | `Get-ChildItem backups\full, backups\partial` | Liste les sauvegardes |
| `make supervision` | `python scripts/lancer_dag.py novashop_supervision_sla` | Recharge les journaux dans `ops` et mesure les objectifs |
| `make sli` | `docker compose run --rm airflow-cli python -m novashop.supervision` | Indicateurs de service et cibles |
| `make acquitter INCIDENT=3 PAR=alice` | `python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=3 -p par=alice` | Prend en charge une alerte |
| `make rgpd-export CLIENT=42` | `docker compose run --rm airflow-cli python -m novashop.rgpd exporter 42` | Droit d'accès : export JSON |
| `make rgpd-effacer CLIENT=42 REF=…` | `docker compose run --rm airflow-cli python -m novashop.rgpd anonymiser 42 --reference …` | ⚠ Droit à l'effacement (irréversible) |
| `make rgpd-registre` | `docker compose run --rm airflow-cli python -m novashop.rgpd registre` | Clients anonymisés |
| `make maintenance` | `python scripts/lancer_dag.py novashop_maintenance` | Maintenance hebdomadaire, tout de suite |
| `make restaurer-entrepot` | `python scripts/restaurer_entrepot.py` | ⚠ Restauration réelle de l'entrepôt après incident |
| `make vider` | `docker compose run --rm airflow-cli python bootstrap/vider_donnees.py` | ⚠ Vide les données (structure conservée) |
| — | `python scripts/changer_mot_de_passe.py svc_airflow`, puis `bootstrap` et `up` | Rotation d'un mot de passe de service |
| `make reset` | `docker compose down -v`, puis `up` et `bootstrap` | ⚠ Efface toutes les données |

## Tests

75 tests Python, lancés dans le conteneur pour utiliser les mêmes versions qu'en exécution. Les 32 tests dbt de l'entrepôt tournent, eux, à chaque passage de l'ETL 2. `scripts/e2e.py` teste la chaîne entière, sauvegardes, restaurations, supervision, effacement RGPD et maintenance comprises.

- **règles du brief**, une par une, sur un lot d'anomalies fabriqué (`tests/fixtures/lot_anomalies/`) : les vrais lots ne déclenchent presque aucun rejet ;
- **volumes exacts** sur les vrais lots : lot 1 → 8 / 80 / 500, lot 2 → 9 / 85 / 550 / 5 000 ;
- **lecture des CSV, journal, registre des lots, alerte** ;
- **intégrité des DAG** : import, ordre des tâches, garde-fous. L'ETL 1 déclenche l'ETL 2 et l'attend ; l'ETL 2 lance les tests des sources avant le snapshot ;
- **journal des exécutions dbt** : lignes produites à partir de `run_results.json`, sans donnée personnelle ;
- **chargement réel dans l'OLTP**, dans une transaction annulée à la fin : upsert conditionnel et insertion seule des ventes ;
- **copie OLTP → raw** identique colonne par colonne (empreinte md5), et lanceur dbt ;
- **sauvegardes** : crontab lisible par cron, complète et partielle à des fréquences différentes et jamais à l'heure pile. Aucun mot de passe dans les scripts. Règle de rétention vérifiée sur des fichiers datés de 12 heures à 40 jours.
- **supervision** : rechargement des journaux rejouable et refus d'un en-tête inattendu, heures ouvrées, une alerte par passage au rouge, incident et prise en charge ;
- **tableau de bord** : une tuile par objectif, chaque requête exécutée avec le compte de Grafana, qui ne peut ni écrire ni lire `raw`.
- **RGPD** : export complet (dont l'historique), anonymisation partout puis contrôle à 0, ventes conservées ; un lot ne réintroduit pas un client effacé ; rejets nettoyés ;
- **maintenance** : purge des rejets à 30 jours, archivage du journal au-delà d'un an, structure du DAG.

## Bases, rôles et comptes

| | Base `oltp` | Base `olap` |
|---|---|---|
| Contenu | `public` : categories, produits, clients, ventes | schémas `raw`, `snapshots`, `staging`, `marts`, `ops` |
| Rôle `engineer` | Tous les droits (propriétaire) | Tous les droits (propriétaire) |
| Rôle `analyst` | Aucun accès : connexion refusée | Lecture seule de `marts` et `ops` |

| Compte | Membre de | Usage |
|---|---|---|
| `eng_<prénom>`, `ana_<prénom>` | engineer, analyst | Comptes nominatifs, listés dans `ENGINEERS` et `ANALYSTS` du `.env` |
| `svc_airflow` | engineer | ETL, copie vers l'OLAP, dbt |
| `svc_grafana` | analyst | Tableau de bord : transactions en lecture seule, requêtes limitées à 30 s |
| `svc_backup` | `pg_read_all_data` | Sauvegardes `pg_dump`, lecture seule |
| `svc_restore` | — (droit `CREATEDB`) | Test de restauration dans une base jetable |

Le bootstrap écrit les mots de passe initiaux des comptes nominatifs dans `secrets/mots_de_passe_initiaux.txt` : les transmettre à chacun, puis supprimer le fichier. Chacun change le sien à la première connexion avec `\password`. Les engineers travaillent sous le rôle `engineer` : ce qu'ils créent appartient au groupe, et leur nom reste tracé dans `session_user`.

Connexion depuis le poste (psql, DBeaver…) : hôte `127.0.0.1`, port `5432`, base `oltp` ou `olap`.

## Arborescence

```
bootstrap/     préparation des bases : bootstrap.py, sql/, verifier_droits.py, vider_donnees.py
dags/          DAG Airflow (orchestration seulement)
dbt/novashop/  projet dbt : sources, snapshots, staging, marts, tests
novashop/      code métier Python, testable sans Airflow
  etl1/          lecture, règles du brief, chargement, rejets, tâches Airflow
  etl2/          copie OLTP → raw, lanceur dbt, mise à jour de l'entrepôt
  supervision/   journaux → ops, indicateurs, objectifs, incidents (DAG de supervision et d'acquittement)
  rgpd.py        export, anonymisation, contrôle, conservation ; maintenance.py : rétention, capacité
  journal.py     etl_log.csv ; lots.py : registre des lots ; alertes.py : Slack et incidents
docker/        images Airflow (airflow/) et sauvegarde (backup/), provisionnement Grafana (grafana/), autorités racine (certs/)
scripts/       init_env, arrive, lancer_dag, e2e, restaurer_entrepot, changer_mot_de_passe, exporter_ca_windows, generer_guide_pdf
  backup/        crontab, sauvegarde, test_restauration, purge, verifier_cron, verifier_alteration (conteneur backup)
tests/         unit/, integration/, fixtures/ (lots d'anomalies)
data/          lots fournis : référence, jamais modifiés
sources/       zone d'arrivée des lots, surveillée par le pipeline
backups/       sauvegardes : full/, partial/, logs/, backup_log.csv (non versionné)
exports_rgpd/  exports des demandes d'accès (non versionné)
docs/          guide PDF (source dans docs/guide/), runbook, SLA, RGPD, décisions, plan d'architecture
```
