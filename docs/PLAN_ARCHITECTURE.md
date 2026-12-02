# NovaShop — Plan d'architecture et de pipeline, de A à Z

> **Version 1.0 — 1er décembre 2026.** Établi à partir de `Brief_NovaShop.pdf` et du profilage des lots 1 et 2 (`data/`). Les versions d'outils ont été vérifiées le jour de la rédaction (sources en fin de document).
> **À valider par l'équipe**, en particulier la décision du §1.

**Sommaire** — 0. Décisions en bref · 1. Le point bloquant : Snowflake · 2. Ce que disent les données · 3. Architecture cible · 4. Poste de travail · 5. Arborescence · 6. Bootstrap · 7. ETL 1 · 8. ETL 2 · 9. Journal · 10. Alertes Slack · 11. Sauvegardes · 12. SLA · 13. RGPD · 14. Maintenance · 15. Tests · 16. Extension Snowflake · 17. Plan de réalisation · 18. Démonstration · 19. Check-list des pièges

---

## 0. Décisions en bref

| Sujet | Décision | Pourquoi |
|---|---|---|
| Base OLAP | **PostgreSQL 18**, base `olap` | Imposé par le brief. Les livrables §8 (rôles PostgreSQL) et §9 (`pg_dump`, `.pgpass`) en dépendent. Snowflake : bonus possible (§16) |
| Base OLTP | **PostgreSQL 18**, base `oltp`, même instance que l'OLAP | Rôles communs aux deux bases ; le refus de connexion de l'analyst se démontre proprement |
| Orchestrateur | **Airflow 3.4.0**, `LocalExecutor` | Dernière version stable (6 nov. 2026) ; la 2.x n'est plus maintenue ; Redis et Celery sont inutiles pour 4 DAG |
| Exécution | **Docker Desktop (moteur WSL2)**, commandes et dépôt **dans Ubuntu** | Même environnement pour toute l'équipe ; `/mnt/d` est lent et ignore `chmod` |
| ETL 1 | **Python** : pandas + psycopg 3 (`COPY` + upsert) | Moins de 10 000 lignes : PySpark n'apporte rien |
| ETL 2 | **Python déplace** (OLTP → `olap.raw`), **dbt transforme** (snapshots, dimensions, faits, tests) | dbt exécute du SQL dans **une seule** base : il ne peut pas lire l'OLTP pour écrire dans l'OLAP |
| Historisation | `dbt snapshot`, stratégie `check` | Exigé par le brief (§3 et §6) |
| Bootstrap | **Oui** : `make bootstrap`, idempotent, lancé avant le premier run avec un compte admin | Le pipeline tourne ensuite avec un compte de service sans droits d'administration |
| Sauvegardes | Conteneur `backup` (`postgres:18` + cron) | `pg_dump` de même version majeure que le serveur ; mot de passe uniquement dans `.pgpass` |
| Alertes | Notifier Slack (webhook) en `on_failure_callback` sur toutes les tâches | Le message nomme le `dag_id` et le `task_id` |
| Tableau de bord | Grafana, configuration provisionnée par fichiers | Reproductible et versionné |

---

## 1. Le point bloquant : Snowflake n'est pas autorisé par le brief

Le brief, §1 : *« Contrainte : les deux bases sont des bases PostgreSQL (Docker ou installation locale, au choix de l'équipe). »*

Ce n'est pas une préférence : plusieurs livrables sont écrits pour PostgreSQL et n'ont pas d'équivalent direct sur Snowflake.

| Exigence du brief | Ce qui coince avec Snowflake |
|---|---|
| §8 : « Deux rôles **PostgreSQL** » ; l'analyst « ne peut ni écrire ni **se connecter** à l'OLTP » | Snowflake a ses propres rôles ; la démonstration attendue repose sur le privilège `CONNECT` de PostgreSQL |
| §9 : sauvegarde de l'entrepôt **avec `pg_dump`**, mot de passe dans un **`.pgpass`**, lancée par **cron** | Rien de cela n'existe sur Snowflake (on y parle de Time Travel, de `CLONE`, d'export `COPY INTO` vers un stage) |
| Accès au service | Compte payant ou d'essai limité. Sur un compte standard, l'authentification forte est obligatoire pour tous les utilisateurs depuis la phase août–octobre 2026 : un compte de service passe par une paire de clés |

**Recommandation** : construire le socle 100 % PostgreSQL. Si l'équipe tient à Snowflake, l'ajouter **ensuite**, comme deuxième cible dbt du même projet et avec l'accord du formateur (§16). L'architecture ci-dessous est pensée pour que ce soit un ajout, pas une réécriture.

---

## 2. Ce que disent les données

Les deux lots ont été profilés en simulant les règles du §7.3 et les snapshots du §8.4.

| Fichier | Lot 1 | Lot 2 | Conséquence |
|---|---|---|---|
| `clients.csv` | 502 lignes, 2 doublons exacts (id 5 et 250) → **500** | 553 lignes, 3 doublons exacts (id 33, 410, 520) → **550** | Dédoublonner **avant** l'upsert |
| | 10 téléphones vides | 10 téléphones vides | `''` → `NULL` |
| | 37 codes postaux commençant par 0 | 39 | Tout lire en texte (`dtype=str`) |
| | Noms en casse « Roussel » (502 sur 502) | Idem | `nom` → `ROUSSEL` |
| | Aucun e-mail en majuscules | 10 e-mails en majuscules, dont 9 clients existants identiques au lot 1 après `lower()` | Sans `lower()`, 9 fausses versions dans le snapshot (604 au lieu de 595) |
| Évolution des clients | — | 50 nouveaux, 40 déménagements (adresse ; ville et CP pour 39 d'entre eux), 5 noms corrigés, aucun autre changement | 500 + 50 + 45 = **595 versions** ✓ |
| `categories.csv` | 8 | 9 : id 7 « Sport » → « Sport et loisirs », id 9 « Jardin » | **8 → 9** ✓ (type 1) |
| `produits.csv` | 80, aucun rejet | 85 : 5 nouveaux, 10 recatégorisés, **aucun** changement de prix | 80 + 5 + 10 = **95 versions** ✓ |
| `ventes.csv` | Absent | 5 000 lignes, aucun rejet : clés étrangères valides, montants cohérents, dates du 15/01/2024 au 30/10/2025 | **5 000** ✓ ; `dim_date` = **655** jours |
| Format | UTF-8 sans BOM, **fins de ligne CRLF**, champs courts (e-mail ≤ 33 caractères, montant ≤ 548,52) | | Lire avec pandas ou le module `csv` ; un `split(",")` maison garderait un `\r` collé à `updated_at` ou à `montant` |

Trois enseignements structurent tout le plan :

1. **Les volumes attendus par le brief sont atteignables à l'unité près**, à condition que le snapshot tourne **après chaque lot**. Charger les lots 1 et 2 dans l'OLTP puis lancer dbt une seule fois donnerait 550 clients au lieu de 595 : la version « lot 1 » des 45 clients modifiés n'aurait jamais été photographiée. D'où la règle : **un lot à la fois, de bout en bout** (§7.2).
2. **Presque aucune règle de rejet ne se déclenche sur ces données** (aucun e-mail ou code postal invalide, aucun prix ≤ 0, aucune clé étrangère manquante, aucune vente incohérente). Pour prouver que les règles fonctionnent, il faut un **lot d'anomalies fabriqué** et des tests unitaires (§15).
3. **`date_traitement` change à chaque exécution** : elle ne doit jamais entrer dans la comparaison des snapshots, et l'upsert ne doit la réécrire que si la ligne change réellement (§7.4).

---

## 3. Architecture cible

### 3.1 Vue d'ensemble

```
 data/lotN/            lots fournis : référence, jamais modifiés
     │  make arrive LOT=N   (copie des CSV, puis fichier témoin _READY en dernier)
     ▼
 sources/lotN/*.csv    zone d'arrivée, montée en lecture seule dans Airflow
     │
     │  DAG novashop_etl1_csv_oltp — Python (pandas + psycopg)  ──▶  rejects/lotN/*.csv
     ▼
 base oltp             public.categories · produits · clients · ventes
     │
     │  DAG novashop_etl2_oltp_olap — copie Python (COPY binaire), puis dbt
     ▼
 base olap             raw ──▶ snapshots ──▶ staging ──▶ marts           ops
                             (historique)            (analyst)       (journal, SLI)
                                  │                       │                │
                                  ▼                       └──▶ Grafana ◀───┘
                       backup (cron + pg_dump) ──▶ backups/full · backups/partial

 Transverse : chaque tâche écrit une ligne dans logs_etl/etl_log.csv ; tout échec ──▶ Slack (dag_id + task_id)
```

Cycle de vie d'un lot :

1. `make arrive LOT=2` dépose les CSV dans `sources/lot2/`, puis le fichier témoin `_READY`.
2. Au run horaire suivant, ETL 1 détecte `lot2`, le marque `en_cours`, valide les fichiers, charge l'OLTP et écrit les rejets à part.
3. ETL 1 déclenche ETL 2 et attend sa fin : copie vers `raw`, tests des sources, snapshot, modèles, tests.
4. ETL 1 marque `lot2` à `ok` ; le lot suivant peut passer.
5. Chaque étape a écrit sa ligne dans `etl_log.csv` ; un échec a déclenché une alerte Slack.
6. Toutes les heures, la supervision recharge les journaux dans `olap.ops` ; Grafana affiche les SLI.
7. En parallèle, cron sauvegarde l'OLAP et teste la restauration chaque semaine.

### 3.2 Les conteneurs

| Service | Image | Rôle | Port (poste uniquement) |
|---|---|---|---|
| `postgres-data` | `postgres:18` | Bases `oltp` et `olap` | `127.0.0.1:5432` |
| `airflow-metadb` | `postgres:16` (celle du compose officiel) | Métadonnées d'Airflow, rien d'autre | — |
| `airflow-init` | Image Airflow du projet | Migration de la base Airflow et compte admin (s'exécute une fois) | — |
| `airflow-apiserver` | idem | Interface web et API (dont l'API d'exécution des tâches) | `127.0.0.1:8080` |
| `airflow-scheduler` | idem | Planification ; exécute les tâches (LocalExecutor) | — |
| `airflow-dag-processor` | idem | Analyse des fichiers DAG (service distinct obligatoire en Airflow 3) | — |
| `airflow-triggerer` | idem | Attentes différées (`declencher_etl2`) | — |
| `airflow-cli` | idem | Outil ponctuel : bootstrap, tests, commandes `airflow` | — |
| `backup` | `postgres:18` + cron | Sauvegardes planifiées | — |
| `grafana` | `grafana/grafana-oss` (version épinglée) | Tableau de bord SLA | `127.0.0.1:3000` |

Pourquoi **une** instance PostgreSQL pour les deux bases : les rôles PostgreSQL sont communs à toute l'instance, donc `engineer` et `analyst` n'existent qu'une fois, et l'interdiction faite à l'analyst de se connecter à l'OLTP passe par le privilège `CONNECT` (message d'erreur explicite). En production réelle, on séparerait les serveurs : seul le DSN changerait. La base de métadonnées d'Airflow reste à part, pour qu'une réinitialisation des données métier n'efface pas l'historique d'Airflow.

Ressources : 3 à 4 Go de RAM pour l'ensemble ; la limite WSL configurée sur le poste (10 Go + 4 Go de swap) suffit.

### 3.3 Bases, schémas et responsabilités

| Base.schéma | Contenu | Écrit par | Lu par |
|---|---|---|---|
| `oltp.public` | `categories`, `produits`, `clients`, `ventes` (PK, FK, CHECK) | ETL 1 | Copie de l'ETL 2 |
| `olap.raw` | Copie conforme de l'OLTP + `_el_loaded_at` | ETL 2 (Python) | dbt |
| `olap.snapshots` | `snap_clients`, `snap_produits` : l'historique, **qui n'existe nulle part ailleurs** | `dbt snapshot` | dbt ; sauvegarde partielle |
| `olap.staging` | Vues de mise en forme `stg_*` | dbt | dbt |
| `olap.marts` | `dim_client`, `dim_produit`, `dim_categorie`, `dim_date`, `fct_ventes` | dbt | **analyst**, Grafana |
| `olap.ops` | `lots`, `etl_log`, `backup_log`, `incidents`, vues SLI | Supervision | analyst, Grafana |

L'analyst n'a accès ni à `raw`, ni à `snapshots`, ni à `staging` : ces schémas contiennent les données personnelles complètes et leur historique.

### 3.4 Qui déplace, qui transforme : Python ou dbt ?

dbt compile du SQL et l'exécute **dans l'entrepôt, à travers une seule connexion**. Il ne sait ni appliquer des règles de rejet à un CSV, ni lire une base A pour écrire dans une base B, même quand ce sont deux bases PostgreSQL du même serveur. La règle est donc : **tant que la donnée n'est pas dans l'entrepôt, c'est du Python ; une fois dedans, c'est dbt.** C'est bien « en fonction de la source ».

| Mouvement | Outil | Détail |
|---|---|---|
| CSV → `oltp.public` | Python (pandas + psycopg) | Règles du brief §4, rejets avec motif, upsert |
| `oltp.public` → `olap.raw` | Python (psycopg, `COPY` binaire en flux) | Copie conforme et rapide, sans pandas |
| `olap.raw` → `snapshots` → `staging` → `marts` | dbt | SQL versionné, snapshots SCD2, tests, documentation, lignage |
| (bonus) `oltp` → Snowflake `RAW` | Python (`snowflake-connector-python`, `write_pandas`) | §16 |
| (bonus) Snowflake `RAW` → `MARTS` | dbt-snowflake, même projet dbt | §16 |

`dbt seed` sait charger des CSV, mais il est fait pour de petites tables de référence statiques : pas de rejets, pas de journal, pas d'upsert. Il ne convient pas à l'ETL 1.

### 3.5 Versions retenues (vérifiées le 1er décembre 2026)

| Composant | Version | Remarque |
|---|---|---|
| Apache Airflow | **3.4.0**, image `apache/airflow:3.4.0-python3.12` | Sortie le 6 nov. 2026. La 2.x n'est plus maintenue depuis avril 2026. Les correctifs sortent sur la dernière mineure : monter ensuite en 3.4.x |
| Providers Airflow | postgres, slack, standard | Versions fixées par le fichier de contraintes 3.4.0 (le provider Slack exige Python ≥ 3.11) |
| PostgreSQL, données | **18** (18.7) | Volume monté sur `/var/lib/postgresql` : l'image officielle a changé en 18 |
| PostgreSQL, métadonnées Airflow | 16 | Celle du compose officiel |
| dbt | **dbt-core 1.12.7** + **dbt-postgres 1.11.0** | Dans un venv séparé ; la 1.13 n'est encore qu'en RC |
| psycopg | 3.3 | `COPY` en flux, y compris binaire |
| pandas | Celle des contraintes Airflow | Le poste a pandas 3.0.5 : les tests tournent dans le conteneur (§15) |
| Grafana | `grafana/grafana-oss`, dernière stable épinglée | Jamais `:latest` |
| Bonus Snowflake | dbt-snowflake 1.12.5, snowflake-connector-python 5.2.0 | §16 |

---

## 4. Poste de travail : Docker Desktop + WSL2

**« Docker ou WSL ? » : les deux, chacun à sa place.** Tout tourne dans des conteneurs ; Docker Desktop utilise WSL2 comme moteur ; on tape les commandes et on garde le code **dans Ubuntu**. Installer Airflow directement dans WSL (pip, contraintes, plusieurs processus à superviser, PostgreSQL local) est fragile et difficile à reproduire chez les autres membres de l'équipe.

Mise en place :

1. Docker Desktop → *Settings* → *Resources* → *WSL integration* : activer **Ubuntu**. Dans Ubuntu, `docker version` et `docker compose version` doivent répondre.
2. Dépôt **dans le système de fichiers Linux** :
   ```bash
   mkdir -p ~/projets && cp -r /mnt/d/PROJETS/ETL_PIPELINE ~/projets/novashop
   cd ~/projets/novashop && git init && code .      # extension VS Code « WSL »
   ```
   Ne pas travailler dans `/mnt/d/...` : les montages Docker depuis un disque Windows sont lents et la détection des modifications de DAG y est peu fiable. Surtout, `chmod` y est sans effet : libpq ignore alors le `.pgpass` (*« permissions should be u=rw (0600) or less »*) et les scripts ne sont pas exécutables.
3. `.gitattributes` : `* text=auto eol=lf` (un script `.sh` en CRLF casse dans le conteneur : `/usr/bin/env: 'bash\r': No such file or directory`), **et** `*.csv -text` (on ne modifie jamais une source, même ses fins de ligne).
4. `.env`, jamais versionné (`.env.example` l'est) :
   - `AIRFLOW_UID=$(id -u)`, sinon les fichiers créés par les conteneurs appartiennent à l'UID 50000 ;
   - clé Fernet et secret JWT d'Airflow ;
   - mots de passe générés avec `openssl rand -hex 24` (pas de caractère spécial à encoder dans les URI de connexion) ;
   - URL du webhook Slack.
5. Fuseau horaire unique : `TZ=Europe/Paris` dans tous les conteneurs, `AIRFLOW__CORE__DEFAULT_TIMEZONE=Europe/Paris`, colonnes techniques en `timestamptz`.

> **Ajustements faits à l'implémentation (étape 1).**
> - Le dépôt est resté dans `D:\PROJETS\ETL_PIPELINE`, et la stack se lance aussi bien depuis PowerShell que depuis WSL. Les risques liés à un disque Windows sont traités autrement : le conteneur de sauvegarde recopie le `.pgpass` en 0600, les scripts sont appelés par `bash`, `.gitattributes` impose des fins de ligne LF. `make` n'existant pas sous Windows, le README donne les commandes `docker compose` équivalentes.
> - L'antivirus du poste (Norton Web/Mail Shield) inspecte le HTTPS : pip, `dbt deps` et les appels Slack échouaient dans les conteneurs (`CERTIFICATE_VERIFY_FAILED`). Son autorité racine est exportée par `scripts/exporter_ca_windows.ps1` et ajoutée au magasin de certificats de l'image (`docker/certs/`, non versionné).
> - Mesuré : environ 1,3 Go de RAM pour PostgreSQL et l'ensemble d'Airflow.

```bash
# .env.example — copié en .env par `make init`, qui génère les secrets ; .env n'est jamais versionné
AIRFLOW_UID=1000
FERNET_KEY=
AIRFLOW_JWT_SECRET=
AIRFLOW_METADB_PASSWORD=
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=
POSTGRES_ADMIN_PASSWORD=
SVC_AIRFLOW_PASSWORD=
SVC_BACKUP_PASSWORD=
SVC_RESTORE_PASSWORD=
SVC_GRAFANA_PASSWORD=
GRAFANA_ADMIN_PASSWORD=
ENGINEERS=alice,bob              # utilisateurs nominatifs eng_alice, eng_bob
ANALYSTS=chloe                   # utilisateur nominatif ana_chloe
AIRFLOW_CONN_NOVASHOP_OLTP=postgresql://svc_airflow:${SVC_AIRFLOW_PASSWORD}@postgres-data:5432/oltp
AIRFLOW_CONN_NOVASHOP_OLAP=postgresql://svc_airflow:${SVC_AIRFLOW_PASSWORD}@postgres-data:5432/olap
AIRFLOW_CONN_SLACK_ALERTES='{"conn_type": "slackwebhook", "password": "https://hooks.slack.com/services/..."}'
```

**Partir du `docker-compose.yaml` officiel d'Airflow 3.4.0**, prévu pour CeleryExecutor (`curl -LfO https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml`), et l'adapter :

- `AIRFLOW__CORE__EXECUTOR: LocalExecutor` ; supprimer les services `redis`, `airflow-worker`, `flower` et les variables `AIRFLOW__CELERY__*` ;
- `AIRFLOW__CORE__LOAD_EXAMPLES: 'false'` (le fichier officiel le met à `'true'`) ;
- garder `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` : en Airflow 3, les tâches passent par l'API du serveur au lieu d'accéder directement à la base de métadonnées ;
- remplacer `image:` + `_PIP_ADDITIONAL_REQUIREMENTS` (réinstallation à chaque démarrage) par une image du projet (`build: ./docker/airflow`) ;
- sortir `FERNET_KEY` et `AIRFLOW__API_AUTH__JWT_SECRET` dans `.env` (la valeur par défaut `airflow_jwt_secret` ne doit pas rester) ;
- renommer le service `postgres` en `airflow-metadb`, pour ne pas le confondre avec `postgres-data` ;
- ajouter `postgres-data`, `backup`, `grafana` et les montages du §5.

```dockerfile
# docker/airflow/Dockerfile
FROM apache/airflow:3.4.0-python3.12
COPY requirements.txt /tmp/requirements.txt
# Le fichier de contraintes fixe des versions compatibles avec Airflow 3.4.0
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
# dbt dans son propre environnement virtuel : ses dépendances ne peuvent pas casser celles d'Airflow
RUN python -m venv /opt/airflow/dbt-venv \
 && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.12.7" "dbt-postgres==1.11.0"
```

`requirements.txt` : `apache-airflow-providers-postgres`, `apache-airflow-providers-slack`, `psycopg[binary]`, `pandas`, sans numéro de version (le fichier de contraintes les fixe).

Ce qui change dans le `docker-compose.yml` :

```yaml
x-airflow-common: &airflow-common
  build: { context: ./docker, dockerfile: airflow/Dockerfile }   # le contexte inclut docker/certs/
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__CORE__AUTH_MANAGER: airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg://airflow:${AIRFLOW_METADB_PASSWORD}@airflow-metadb/airflow
    AIRFLOW__CORE__FERNET_KEY: ${FERNET_KEY}
    AIRFLOW__API_AUTH__JWT_SECRET: ${AIRFLOW_JWT_SECRET}
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-apiserver:8080/execution/
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"
    AIRFLOW__CORE__DEFAULT_TIMEZONE: Europe/Paris
    AIRFLOW__CORE__PARALLELISM: "8"
    AIRFLOW_CONN_NOVASHOP_OLTP: ${AIRFLOW_CONN_NOVASHOP_OLTP}
    AIRFLOW_CONN_NOVASHOP_OLAP: ${AIRFLOW_CONN_NOVASHOP_OLAP}
    AIRFLOW_CONN_SLACK_ALERTES: ${AIRFLOW_CONN_SLACK_ALERTES}
    PYTHONPATH: /opt/airflow                 # rend le package novashop importable
    TZ: Europe/Paris
  user: "${AIRFLOW_UID}:0"
  volumes:
    - ./dags:/opt/airflow/dags
    - ./novashop:/opt/airflow/novashop
    - ./dbt:/opt/airflow/dbt
    - ./bootstrap:/opt/airflow/bootstrap
    - ./sources:/opt/airflow/sources:ro
    - ./rejects:/opt/airflow/rejects
    - ./logs_etl:/opt/airflow/logs_etl
    - ./logs:/opt/airflow/logs
    - ./config:/opt/airflow/config

services:
  postgres-data:
    image: postgres:18
    environment: { POSTGRES_PASSWORD: "${POSTGRES_ADMIN_PASSWORD}", TZ: Europe/Paris }
    volumes: [ "pgdata:/var/lib/postgresql" ]        # PostgreSQL 18 : plus /var/lib/postgresql/data
    ports: [ "127.0.0.1:5432:5432" ]                 # accessible depuis le poste seulement
    healthcheck: { test: ["CMD", "pg_isready", "-U", "postgres"], interval: 5s, retries: 10 }
  backup:
    build: ./docker/backup
    environment: { TZ: Europe/Paris }
    secrets: [ pgpass ]
    volumes: [ "./backups:/backups", "./scripts/backup:/opt/backup:ro" ]
    depends_on: { postgres-data: { condition: service_healthy } }
  grafana:
    image: grafana/grafana-oss:X.Y.Z                 # dernière stable, épinglée
    environment:
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD}
      GRAFANA_DB_PASSWORD: ${SVC_GRAFANA_PASSWORD}    # lu par le fichier de provisioning
    volumes: [ "./docker/grafana/provisioning:/etc/grafana/provisioning:ro" ]
    ports: [ "127.0.0.1:3000:3000" ]
  # airflow-metadb (postgres:16), airflow-init, airflow-apiserver (127.0.0.1:8080), airflow-scheduler,
  # airflow-dag-processor, airflow-triggerer, airflow-cli : repris du fichier officiel, avec <<: *airflow-common
secrets:
  pgpass: { file: ./secrets/pgpass }
volumes:
  pgdata:
```

---

## 5. Arborescence du dépôt

```
novashop/                              racine du dépôt (dans ~/projets sous Ubuntu)
├── README.md                          démarrage en 5 commandes
├── Makefile
├── docker-compose.yml
├── .env.example                       modèle sans secrets
├── .gitignore  .gitattributes
├── docker/
│   ├── airflow/   Dockerfile  requirements.txt
│   ├── backup/    Dockerfile  entrypoint.sh
│   └── grafana/provisioning/   datasources/  dashboards/
├── bootstrap/
│   ├── bootstrap.py                   rôles, bases, exécution des SQL, .pgpass (idempotent)
│   ├── sql/   20_oltp.sql  30_olap_schemas.sql  40_olap_tables.sql
│   └── verifier_droits.py
├── novashop/                          code métier Python
│   ├── config.py  db.py  journal.py  lots.py  alertes.py
│   ├── etl1/   lecture.py  regles.py  chargement.py  rejets.py  taches.py
│   └── etl2/   copie.py  dbt_runner.py  taches.py
├── dags/
│   ├── novashop_etl1_csv_oltp.py
│   ├── novashop_etl2_oltp_olap.py
│   ├── novashop_supervision_sla.py
│   └── novashop_maintenance.py
├── dbt/novashop/                      projet dbt (§8.3)
├── scripts/
│   ├── backup/   crontab  sauvegarde.sh  test_restauration.sh  purge.sh
│   └── rgpd/     export_client.sql  anonymiser_client.sql
├── tests/   unit/  integration/  fixtures/lot_anomalies/  fixtures/lot_entete_casse/
├── data/    lot1/  lot2/              lots fournis : référence, jamais modifiés
├── sources/                           zone d'arrivée surveillée                 (non versionné)
├── rejects/                           lignes rejetées avec leur motif           (non versionné)
├── logs_etl/etl_log.csv               journal des traitements                   (non versionné)
├── backups/  full/  partial/  logs/  backup_log.csv                             (non versionné)
├── secrets/                           pgpass, clé Snowflake éventuelle          (non versionné)
└── docs/                              architecture, décisions, runbook, SLA, RGPD
```

Principe : **les DAG ne contiennent que l'orchestration**. La logique (lecture, règles, chargement, journal) vit dans le package `novashop/`, testable avec pytest sans Airflow ; seules les fines couches `taches.py` et `alertes.py` importent Airflow. Un DAG se lit en une minute, et l'analyse des fichiers DAG reste rapide.

| Commande | Action |
|---|---|
| `make init` | Crée `.env` à partir de `.env.example` et génère les secrets |
| `make build` · `make up` · `make down` | Construit les images · démarre · arrête |
| `make bootstrap` | §6, rejouable |
| `make arrive LOT=N` | Simule l'arrivée d'un lot (copie depuis `data/`, puis `_READY`) |
| `make run` | Déclenche ETL 1 |
| `make test` · `make e2e` | Tests unitaires · test de bout en bout (§15) |
| `make backup-full` · `make backup-partial` · `make restore-test` | Sauvegardes et restauration à la demande |
| `make reset` | ⚠ Supprime les volumes (données **et** historique), puis redémarre |

---

## 6. Bootstrap : préparer les environnements avant le premier run

### 6.1 Principes

- Lancé **une fois avant le premier run**, puis **rejouable à volonté** (idempotent) : `IF NOT EXISTS`, vérification dans `pg_roles` / `pg_database` avant toute création, jamais de `DROP`.
- Lancé avec le superutilisateur `postgres`. **Le pipeline ne crée jamais de rôle, de base ni de schéma** : il tourne avec `svc_airflow`, membre de `engineer`, non superutilisateur.
- Aucun mot de passe dans les scripts : `bootstrap.py` lit ceux des comptes de service dans l'environnement et les injecte avec `psycopg.sql.Literal`. Chaque utilisateur nominatif reçoit à sa création un mot de passe initial aléatoire, affiché une seule fois, qu'il change avec `\password`.
- Pourquoi ne pas tout mettre dans `/docker-entrypoint-initdb.d` : ces scripts ne s'exécutent **qu'au premier démarrage, sur un volume vide**. Un bootstrap explicite peut être relancé après chaque évolution.
- Toutes les tables (OLTP, `raw`, `ops`) existent **avant** le premier run : dbt ne plante jamais sur une relation absente, même au lot 1 où `ventes` est vide.
- Une évolution de schéma = un nouveau fichier numéroté (`50_….sql`), jamais la modification d'un fichier déjà appliqué.

### 6.2 Étapes de `make bootstrap`

`docker compose run --rm airflow-cli python /opt/airflow/bootstrap/bootstrap.py`, puis `dbt deps` et `dbt debug`.

| # | Étape | Où | Contenu |
|---|---|---|---|
| 1 | Rôles et utilisateurs (`bootstrap.py`) | base `postgres` | `engineer`, `analyst`, utilisateurs nominatifs, comptes de service |
| 2 | Bases (`bootstrap.py`) | base `postgres` | `oltp` et `olap` (propriétaire `engineer`), `REVOKE … FROM PUBLIC` |
| 3 | `sql/20_oltp.sql` | `oltp` | 4 tables, contraintes, index |
| 4 | `sql/30_olap_schemas.sql` | `olap` | Schémas, droits, privilèges par défaut |
| 5 | `sql/40_olap_tables.sql` | `olap` | Tables `raw.*` et `ops.*`, vues SLI |
| 6 | Secrets (`bootstrap.py`) | — | Génère `secrets/pgpass` (0600) pour le conteneur `backup` |
| 7 | `verifier_droits.py` | les deux bases | Les 6 contrôles du §6.6, résultat OK/KO |
| 8 | `dbt deps` puis `dbt debug` | `olap` | Paquet `dbt_utils` et test de connexion |

### 6.3 Rôles et droits

Ce que `bootstrap.py` exécute, chaque instruction seulement si l'objet n'existe pas déjà :

```sql
-- Rôles « groupe » : on ne s'y connecte pas directement
CREATE ROLE engineer NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE analyst  NOLOGIN;

-- Utilisateurs nominatifs, un par membre de l'équipe (listes ENGINEERS / ANALYSTS du .env)
CREATE ROLE eng_alice LOGIN PASSWORD '…' IN ROLE engineer;
CREATE ROLE ana_chloe LOGIN PASSWORD '…' IN ROLE analyst;

-- Comptes de service, au moindre privilège
CREATE ROLE svc_airflow LOGIN PASSWORD '…' IN ROLE engineer;   -- ETL 1, copie, dbt
CREATE ROLE svc_grafana LOGIN PASSWORD '…' IN ROLE analyst;    -- tableau de bord, lecture seule
CREATE ROLE svc_backup  LOGIN PASSWORD '…';
GRANT pg_read_all_data TO svc_backup;                          -- lit tout, n'écrit rien
CREATE ROLE svc_restore LOGIN PASSWORD '…' CREATEDB;           -- restaure dans une base jetable

-- Les objets créés par les engineers appartiennent au groupe, pas à la personne :
-- n'importe quel engineer peut ensuite les modifier ou les supprimer
ALTER ROLE eng_alice   SET role = 'engineer';
ALTER ROLE svc_airflow SET role = 'engineer';

-- Bases : engineer en est propriétaire (tous les droits, sans être superutilisateur)
CREATE DATABASE oltp OWNER engineer;
CREATE DATABASE olap OWNER engineer;
REVOKE ALL ON DATABASE oltp FROM PUBLIC;      -- personne d'autre ne peut s'y connecter
REVOKE ALL ON DATABASE olap FROM PUBLIC;
GRANT CONNECT ON DATABASE olap TO analyst, svc_backup;
```

```sql
-- sql/30_olap_schemas.sql (base olap)
SET ROLE engineer;                            -- tout ce qui suit appartient à engineer
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS ops;
GRANT USAGE ON SCHEMA marts, ops TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA marts, ops TO analyst;
ALTER DEFAULT PRIVILEGES IN SCHEMA marts, ops GRANT SELECT ON TABLES TO analyst;   -- tables futures
RESET ROLE;
```

Le projet dbt déclare aussi `+grants: {select: ['analyst']}` sur les marts : le droit est documenté dans le code et réappliqué à chaque reconstruction.

### 6.4 Tables de l'OLTP

```sql
-- sql/20_oltp.sql (base oltp)
SET ROLE engineer;
CREATE TABLE IF NOT EXISTS public.categories (
    categorie_id     integer      PRIMARY KEY,
    libelle          varchar(100) NOT NULL CHECK (btrim(libelle) <> ''),
    updated_at       timestamp    NOT NULL,      -- valeur source, conservée telle quelle
    date_traitement  timestamptz  NOT NULL       -- instant du traitement qui a écrit la ligne
);
CREATE TABLE IF NOT EXISTS public.produits (
    produit_id       integer       PRIMARY KEY,
    libelle          varchar(150)  NOT NULL,
    categorie_id     integer       NOT NULL REFERENCES public.categories (categorie_id),
    prix             numeric(10,2) NOT NULL CHECK (prix > 0),
    updated_at       timestamp     NOT NULL,
    date_traitement  timestamptz   NOT NULL
);
CREATE TABLE IF NOT EXISTS public.clients (
    client_id        integer      PRIMARY KEY,
    nom              varchar(100) NOT NULL,
    prenom           varchar(100) NOT NULL,
    email            varchar(254) NOT NULL,
    telephone        varchar(20),                -- NULL autorisé
    adresse          varchar(255) NOT NULL,
    ville            varchar(100) NOT NULL,
    code_postal      char(5)      NOT NULL CHECK (code_postal ~ '^[0-9]{5}$'),
    date_naissance   date         NOT NULL,
    updated_at       timestamp    NOT NULL,
    date_traitement  timestamptz  NOT NULL
);
CREATE TABLE IF NOT EXISTS public.ventes (
    vente_id         bigint        PRIMARY KEY,
    date_vente       date          NOT NULL,
    client_id        integer       NOT NULL REFERENCES public.clients (client_id),
    produit_id       integer       NOT NULL REFERENCES public.produits (produit_id),
    quantite         integer       NOT NULL CHECK (quantite > 0),
    montant          numeric(12,2) NOT NULL CHECK (montant > 0),
    date_traitement  timestamptz   NOT NULL
);
-- PostgreSQL n'indexe pas automatiquement les clés étrangères
CREATE INDEX IF NOT EXISTS ix_produits_categorie ON public.produits (categorie_id);
CREATE INDEX IF NOT EXISTS ix_ventes_client      ON public.ventes (client_id);
CREATE INDEX IF NOT EXISTS ix_ventes_produit     ON public.ventes (produit_id);
CREATE INDEX IF NOT EXISTS ix_ventes_date        ON public.ventes (date_vente);
```

- `code_postal` en `char(5)` avec contrôle : jamais un entier.
- `updated_at` en `timestamp` (valeur source sans fuseau, conservée telle quelle) ; `date_traitement` en `timestamptz` (instant réel).
- Les contraintes sont un **filet de sécurité** : le Python rejette avant. Sinon, une seule ligne invalide ferait échouer tout le fichier, puisque la transaction est par fichier.

### 6.5 Tables `raw` et `ops` (base `olap`)

- `raw.categories`, `raw.produits`, `raw.clients`, `raw.ventes` : **mêmes colonnes, mêmes types, même ordre** que dans l'OLTP (indispensable pour la copie binaire), clé primaire conservée, aucune clé étrangère (les tests dbt vérifient), plus `_el_loaded_at timestamptz NOT NULL DEFAULT now()`.
- `ops` :

```sql
CREATE TABLE IF NOT EXISTS ops.lots (
    lot         text PRIMARY KEY,                    -- 'lot1', 'lot2'…
    arrivee     timestamptz NOT NULL,                -- date du fichier _READY
    debut       timestamptz NOT NULL,
    fin         timestamptz,
    statut      text NOT NULL CHECK (statut IN ('en_cours', 'ok', 'erreur')),
    dag_run_id  text
);
CREATE TABLE IF NOT EXISTS ops.etl_log (                -- copie de etl_log.csv, rechargée par la supervision
    date_traitement timestamptz, pipeline text, etape text, fichier_entree text, cible text,
    heure_debut timestamptz, heure_fin timestamptz, duree_s numeric(10,3),
    lignes_traitees integer, lignes_rejetees integer, statut text, message text
);
-- + ops.backup_log (copie de backups/backup_log.csv), ops.incidents (alerte, prise en charge), vues ops.v_sli_* (§12)
```

### 6.6 Vérification des droits (exigée par le brief §8)

| # | Test lancé par `verifier_droits.py` | Résultat attendu |
|---|---|---|
| 1 | `ana_…` se connecte à `olap` et lit `marts.fct_ventes` | OK |
| 2 | `ana_…` : `INSERT INTO marts.dim_categorie …` | `ERROR: permission denied for table dim_categorie` |
| 3 | `ana_…` se connecte à `oltp` | `FATAL: permission denied for database "oltp"` (*User does not have CONNECT privilege*) |
| 4 | `ana_…` lit `snapshots.snap_clients` | `ERROR: permission denied for schema snapshots` |
| 5 | `eng_…` crée puis supprime une table dans `oltp` et dans `olap` | OK |
| 6 | `rolsuper` de `engineer` et des `eng_…` dans `pg_roles` | `false` partout |

---

## 7. ETL 1 — CSV → OLTP (`novashop_etl1_csv_oltp`)

### 7.1 Le DAG

```
detecter_lot             @task.short_circuit : aucun lot prêt → tout le run passe en « skipped »
 └─▶ valider_fichiers    en-têtes exacts, UTF-8, fichiers obligatoires présents
      ├─▶ charger_categories ─▶ charger_produits ─┐
      └─▶ charger_clients ────────────────────────┴─▶ charger_ventes            « skip » au lot 1
                                                       └─▶ declencher_etl2      lance ETL 2 et attend sa fin
                                                            └─▶ cloturer_lot    ops.lots.statut = 'ok'
```

```python
# dags/novashop_etl1_csv_oltp.py — orchestration seulement ; la logique est dans novashop/
from datetime import timedelta
import pendulum
from airflow.sdk import Param, dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from novashop.alertes import alerte_slack
from novashop.etl1 import taches

@dag(
    dag_id="novashop_etl1_csv_oltp",
    schedule="0 * * * *",                      # toutes les heures : traite le prochain lot prêt
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,                         # jamais deux lots en même temps
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2),
                  "on_failure_callback": alerte_slack},
    params={"lot": Param(None, type=["null", "string"], description="Ex. lot2 : retraiter ce lot")},
    tags=["novashop", "etl1"],
)
def novashop_etl1_csv_oltp():
    @task.short_circuit
    def detecter_lot(params=None):
        return taches.detecter_lot(params["lot"])   # nom du lot, ou None : le run entier est « skipped »

    @task
    def valider_fichiers(lot): taches.valider_fichiers(lot)

    @task
    def charger(fichier, lot): taches.charger(fichier, lot)

    @task
    def cloturer_lot(lot): taches.cloturer_lot(lot)

    lot = detecter_lot()
    valides = valider_fichiers(lot)
    categories = charger.override(task_id="charger_categories")("categories", lot)
    produits = charger.override(task_id="charger_produits")("produits", lot)
    clients = charger.override(task_id="charger_clients")("clients", lot)
    ventes = charger.override(task_id="charger_ventes")("ventes", lot)

    valides >> [categories, clients]
    categories >> produits                      # la clé étrangère des produits vise les catégories du lot
    [produits, clients] >> ventes

    etl2 = TriggerDagRunOperator(
        task_id="declencher_etl2",
        trigger_dag_id="novashop_etl2_oltp_olap",
        conf={"lot": "{{ ti.xcom_pull(task_ids='detecter_lot') }}"},
        wait_for_completion=True, poke_interval=15,
        trigger_rule="none_failed",            # ventes « skipped » au lot 1 ne doit pas bloquer la suite
        retries=0, on_failure_callback=None,   # l'alerte utile vient d'ETL 2, qui nomme l'étape fautive
    )
    ventes >> etl2 >> cloturer_lot(lot)

novashop_etl1_csv_oltp()
```

### 7.2 Lots : détection, sérialisation, reprise

- `data/` contient les lots fournis (référence). `sources/` est la **zone d'arrivée** surveillée. `make arrive LOT=2` copie `data/lot2` vers `sources/lot2`, puis crée le fichier témoin `_READY` **en dernier** : un lot en cours de copie n'est jamais lu.
- `detecter_lot` : si le paramètre `lot` est fourni, ce lot (retraitement forcé) ; sinon, le plus ancien lot avec `_READY` dont le statut dans `ops.lots` n'est pas `ok` (tri naturel : `lot10` après `lot9`). Aucun lot : le run entier est « skipped » et une ligne `skip` est journalisée.
- **Sérialisation** : `max_active_runs=1` sur les deux DAG, et `declencher_etl2` attend la fin d'ETL 2. Le lot N+1 ne peut pas commencer avant que le snapshot du lot N soit pris (§2).
- **Reprise** : en cas d'échec, le lot reste `en_cours` ou `erreur` et sera repris au run suivant. C'est sans risque, car toute la chaîne est idempotente : upsert conditionnel, `ON CONFLICT DO NOTHING`, snapshot qui ne crée une version que s'il y a un changement.

### 7.3 Règles de transformation

| Fichier | Règle | Mise en œuvre | Si la règle échoue |
|---|---|---|---|
| Tous | Lecture | `pd.read_csv(f, dtype=str, keep_default_na=False, encoding="utf-8")` ; en-tête comparé à la liste attendue | En-tête faux : échec de `valider_fichiers`, alerte |
| Tous | Espaces | `strip()` et espaces multiples réduits sur toutes les colonnes texte | — |
| Tous | Traçabilité | `date_traitement = datetime.now(ZoneInfo("Europe/Paris"))`, **une valeur par fichier traité** | — |
| clients | Doublons | Conversion d'`updated_at`, tri décroissant, `drop_duplicates("client_id", keep="first")` | Lignes écartées : rejet « doublon client_id » |
| clients | Téléphone | `""` → `None` | Jamais rejeté |
| clients | E-mail | `lower()` **puis** `^[a-z0-9._%+-]+@[a-z0-9-]+(\.[a-z0-9-]+)*\.[a-z]{2,}$` | Rejet « email invalide » |
| clients | Noms | `nom.upper()`, `prenom.title()` (« jean-pierre » → « Jean-Pierre ») | — |
| clients | Code postal | Texte, `^\d{5}$`, jamais de conversion en entier | Rejet « code_postal invalide » |
| clients | Types | `date_naissance` en date (`%Y-%m-%d`), `updated_at` en timestamp (`%Y-%m-%d %H:%M:%S`) | Rejet « date invalide » |
| catégories | Libellé | Nettoyé, non vide | Rejet « libellé vide » |
| produits | Prix | `Decimal`, arrondi à 2 décimales, strictement positif | Rejet « prix invalide » |
| produits | Clé étrangère | `categorie_id` présent dans `oltp.public.categories`, lue **après** le chargement des catégories du lot | Rejet « catégorie inexistante » |
| ventes | Clés étrangères | `client_id` et `produit_id` présents dans l'OLTP, après le chargement du lot | Rejet « client inexistant » / « produit inexistant » |
| ventes | Quantité | Entier strictement positif (`"0"`, `"-1"`, `"1.5"`, `"abc"` rejetés) | Rejet « quantité invalide » |
| ventes | Date | Date valide et pas après aujourd'hui (Europe/Paris) | Rejet « date invalide » / « date future » |
| ventes | Montant | `abs(montant - quantite × prix) <= 0.01` en `Decimal`, avec le prix OLTP du produit | Rejet « montant incohérent » |
| ventes | Doublon dans le fichier | `vente_id` présent deux fois | Rejet « doublon vente_id » |
| ventes | Relance | `INSERT … ON CONFLICT (vente_id) DO NOTHING` | Ignorée : comptée dans le message, pas dans les rejets |

Les règles sont des fonctions pures (`DataFrame` → lignes valides + rejets avec motif) : faciles à tester une par une.

### 7.4 Chargement : `COPY`, puis upsert conditionnel

Un fichier, une transaction : `COPY` des lignes valides dans une table temporaire, puis un seul `INSERT … ON CONFLICT` vers la table cible.

```sql
INSERT INTO public.clients AS c
SELECT * FROM tmp_clients
ON CONFLICT (client_id) DO UPDATE SET
    nom = EXCLUDED.nom, prenom = EXCLUDED.prenom, email = EXCLUDED.email,
    telephone = EXCLUDED.telephone, adresse = EXCLUDED.adresse, ville = EXCLUDED.ville,
    code_postal = EXCLUDED.code_postal, date_naissance = EXCLUDED.date_naissance,
    updated_at = EXCLUDED.updated_at, date_traitement = EXCLUDED.date_traitement
WHERE (c.nom, c.prenom, c.email, c.telephone, c.adresse, c.ville, c.code_postal, c.date_naissance, c.updated_at)
      IS DISTINCT FROM
      (EXCLUDED.nom, EXCLUDED.prenom, EXCLUDED.email, EXCLUDED.telephone, EXCLUDED.adresse, EXCLUDED.ville,
       EXCLUDED.code_postal, EXCLUDED.date_naissance, EXCLUDED.updated_at)
RETURNING (xmax = 0) AS inseree;                 -- true : insertion, false : mise à jour
```

```python
# novashop/etl1/chargement.py (extrait)
with conn.transaction():                                     # un fichier = une transaction
    conn.execute("CREATE TEMP TABLE tmp_clients (LIKE public.clients) ON COMMIT DROP")
    with conn.cursor().copy("COPY tmp_clients FROM STDIN") as cp:
        for ligne in lignes_valides:                         # tuples dans l'ordre des colonnes de la table
            cp.write_row(ligne)
    resultat = conn.execute(UPSERT_CLIENTS).fetchall()
inserees = sum(1 for (ins,) in resultat if ins)
mises_a_jour = len(resultat) - inserees
inchangees = len(lignes_valides) - len(resultat)
```

Pourquoi le `WHERE … IS DISTINCT FROM` :

1. relancer un lot ne modifie rien (idempotence : 0 mise à jour) ;
2. `date_traitement` garde le lot qui a réellement écrit la ligne, ce que demande le brief (« elle indique dans quel lot chaque ligne est entrée ») ;
3. pas de versions de lignes inutiles, donc moins de travail pour `VACUUM`.

Pourquoi dédoublonner avant : un même `client_id` présent deux fois dans un seul `INSERT … ON CONFLICT DO UPDATE` provoque `ERROR: ON CONFLICT DO UPDATE command cannot affect row a second time`. Tout le fichier échouerait, ce que le brief interdit.

Ventes : `INSERT INTO public.ventes SELECT * FROM tmp_ventes ON CONFLICT (vente_id) DO NOTHING;`. Le nombre de lignes affectées donne les ventes insérées ; les autres sont « ignorées (déjà présentes) ».

### 7.5 Rejets et compteurs

- `rejects/<lot>/<fichier>_rejets_<horodatage>.csv` : colonnes d'origine (valeurs brutes), `num_ligne`, `motif_rejet`, `date_traitement`.
- `lignes_traitees` = lignes valides envoyées en base (insérées + mises à jour + inchangées ou ignorées) ; `lignes_rejetees` = lignes écartées avec motif. Le code vérifie `traitees + rejetees = lignes lues`, sinon il lève une erreur.
- Les rejets contiennent des données personnelles : purge à 30 jours (§13).

> **Ajustements faits à l'implémentation (étape 2).**
> - **Doublons :** ils sont départagés parmi les lignes *valides*. On garde la version valide la plus récente : une version récente mais invalide ne fait donc jamais perdre une version plus ancienne correcte.
> - **Lots en échec :** une tâche `signaler_echec_lot` (règle `one_failed`) marque le lot `erreur` dans `ops.lots`. Le run suivant le reprend en premier, et les lots suivants attendent qu'il soit corrigé, ce qui préserve l'ordre des snapshots.
> - **Lot imposé par le paramètre `lot` :** il n'a pas besoin du témoin `_READY`. On peut ainsi rejouer un lot, ou tester un lot corrompu sans qu'il soit pris automatiquement.
> - **Colonnes :** une colonne en trop est ignorée et signalée dans le journal. Une colonne attendue qui manque fait échouer `valider_fichiers`, avant tout chargement.
> - **Connexions :** psycopg se connecte à partir des champs de la connexion Airflow, jamais d'une URI. Le hook Postgres renvoie une URI SQLAlchemy (`postgresql+psycopg://`) que psycopg refuse, et psycopg recopie l'URI, mot de passe compris, dans ses messages d'erreur. Le journal et Slack masquent tout mot de passe et n'utilisent jamais le DETAIL des erreurs PostgreSQL.
> - **Comptage :** insertions et mises à jour sont distinguées par `RETURNING old.<clé> IS NULL` (nouveauté de PostgreSQL 18), plutôt que par l'astuce `xmax = 0`.
> - **Vérifié sur les vrais lots :**
>   - lot 1 : 8 catégories, 80 produits, 500 clients, 0 vente ;
>   - lot 2 : 9, 85, 550 et 5 000 ventes. Côté clients : 50 insérés, 45 mis à jour, 455 inchangés ;
>   - relance du lot 2 : aucun changement, 5 000 ventes ignorées ;
>   - lot à l'en-tête cassé : refusé avant chargement, marqué `erreur`, alerte produite.

---

## 8. ETL 2 — OLTP → OLAP (`novashop_etl2_oltp_olap`)

### 8.1 Le DAG

```
copier_categories ─┐
copier_produits  ──┤
copier_clients   ──┼─▶ dbt_test_sources ─▶ dbt_snapshot ─▶ dbt_run ─▶ dbt_test
copier_ventes    ──┘
```

```python
@dag(dag_id="novashop_etl2_oltp_olap", schedule=None,           # déclenché par ETL 1, ou à la main
     start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"), catchup=False, max_active_runs=1,
     default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "on_failure_callback": alerte_slack},
     params={"lot": Param(None, type=["null", "string"])}, tags=["novashop", "etl2"])
def novashop_etl2_oltp_olap():
    @task
    def copier(table): taches.copier_vers_raw(table)

    @task
    def dbt(commande): taches.executer_dbt(commande)

    copies = [copier.override(task_id=f"copier_{t}")(t) for t in ("categories", "produits", "clients", "ventes")]
    (copies
     >> dbt.override(task_id="dbt_test_sources")("test --select source:oltp --indirect-selection cautious")
     >> dbt.override(task_id="dbt_snapshot")("snapshot")
     >> dbt.override(task_id="dbt_run")("run")
     >> dbt.override(task_id="dbt_test")("test --select path:snapshots path:models/marts path:tests"))

novashop_etl2_oltp_olap()
```

`dbt_test_sources` passe **avant** `dbt_snapshot` : une source douteuse créerait de fausses versions dans l'historique, la seule donnée irremplaçable de l'entrepôt.

### 8.2 Copie OLTP → `olap.raw`

```python
# novashop/etl2/copie.py — copie en flux d'une base à l'autre, sans pandas
from psycopg import sql

def copier_table(dsn_oltp: str, dsn_olap: str, table: str, colonnes: list[str]) -> int:
    cols = sql.SQL(", ").join(map(sql.Identifier, colonnes))
    t = sql.Identifier(table)
    with psycopg.connect(dsn_oltp) as src, psycopg.connect(dsn_olap) as dst:
        with dst.transaction():                                   # TRUNCATE + COPY atomiques
            dst.execute(sql.SQL("TRUNCATE raw.{}").format(t))
            with src.cursor().copy(sql.SQL("COPY (SELECT {} FROM public.{}) TO STDOUT (FORMAT BINARY)").format(cols, t)) as sortie, \
                 dst.cursor().copy(sql.SQL("COPY raw.{} ({}) FROM STDIN (FORMAT BINARY)").format(t, cols)) as entree:
                for bloc in sortie:
                    entree.write(bloc)
        return dst.execute(sql.SQL("SELECT count(*) FROM raw.{}").format(t)).fetchone()[0]
```

- Rechargement complet de chaque table, en une transaction : idempotent, et 5 000 lignes se copient en une fraction de seconde.
- Si les volumes grossissent : chargement incrémental avec `date_traitement` comme repère. Grâce à l'upsert conditionnel, elle ne change que pour les lignes réellement modifiées.
- Les identifiants viennent des connexions Airflow `novashop_oltp` et `novashop_olap`, transmis au code métier sous forme de DSN.

### 8.3 Projet dbt

```
dbt/novashop/
├── dbt_project.yml
├── profiles.yml                   secrets via env_var(), jamais en clair
├── packages.yml                   dbt-labs/dbt_utils
├── macros/            generate_schema_name.sql  outils.sql (date_id, fin_de_validite)
├── models/
│   ├── staging/   _sources.yml  stg_categories.sql  stg_ventes.sql
│   └── marts/     _marts.yml  dim_categorie.sql  dim_client.sql  dim_produit.sql  dim_date.sql  fct_ventes.sql
├── snapshots/     snapshots.yml   (snap_clients, snap_produits)
└── tests/         une_version_courante.sql  periodes_sans_chevauchement.sql  montant_coherent.sql  reconciliation_oltp_olap.sql
```

```yaml
# dbt_project.yml (extrait)
name: novashop
profile: novashop
models:
  novashop:
    staging:
      +schema: staging
      +materialized: view
    marts:
      +schema: marts
      +materialized: table
      +grants:
        select: ["analyst"]
```

```yaml
# profiles.yml — versionné, car il ne contient aucun secret
novashop:
  target: postgres
  outputs:
    postgres:
      type: postgres
      host: "{{ env_var('OLAP_HOST', 'postgres-data') }}"
      port: 5432
      dbname: olap
      user: "{{ env_var('DBT_USER') }}"
      password: "{{ env_var('DBT_PASSWORD') }}"
      role: engineer             # les objets créés par dbt appartiennent au groupe engineer
      schema: marts
      threads: 4
```

```yaml
# models/staging/_sources.yml
sources:
  - name: oltp                   # tables copiées par ETL 2 depuis oltp.public
    schema: raw
    tables: [{name: categories}, {name: produits}, {name: clients}, {name: ventes}]
```

```sql
-- macros/generate_schema_name.sql : sans elle, dbt crée marts_staging, marts_marts…
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
```

`stg_categories` et `stg_ventes` sont de simples vues de sélection des sources ; les snapshots lisent directement les sources.

### 8.4 Snapshots (historisation SCD2)

```yaml
# snapshots/snapshots.yml (syntaxe YAML, dbt ≥ 1.9)
snapshots:
  - name: snap_clients
    relation: source('oltp', 'clients')
    config:
      schema: snapshots
      unique_key: client_id
      strategy: check
      check_cols: [nom, prenom, email, telephone, adresse, ville, code_postal, date_naissance]
      dbt_valid_to_current: "cast('9999-12-31' as timestamp)"
  - name: snap_produits
    relation: source('oltp', 'produits')
    config:
      schema: snapshots
      unique_key: produit_id
      strategy: check
      check_cols: [libelle, categorie_id, prix]
      dbt_valid_to_current: "cast('9999-12-31' as timestamp)"
```

- `check_cols` = colonnes métier uniquement. Ni `date_traitement` (elle change à chaque lot), ni `updated_at` (colonne technique de la source ; le brief demande une historisation par comparaison des valeurs).
- Toutes les colonnes métier sont comparées : sinon un e-mail modifié seul ne serait jamais mis à jour dans le snapshot.
- `dbt_valid_to_current` : la version courante porte `9999-12-31` au lieu de `NULL`. À fixer **dès le premier snapshot** : l'ajouter plus tard ne réécrit pas les lignes existantes.
- `hard_deletes` reste à sa valeur par défaut (`ignore`) : un client absent d'un lot n'est pas supprimé, le brief ne prévoit pas de suppression.
- Résultats attendus : `snap_clients` 500 puis 595 ; `snap_produits` 80 puis 95.

### 8.5 Dimensions et table de faits

```sql
-- models/marts/dim_client.sql : une ligne par version de client
select
    dbt_scd_id                                      as client_sk,   -- hachage stable (client_id + début de version)
    client_id,
    nom, prenom, email,
    adresse, ville, code_postal,
    dbt_valid_from                                  as valide_du,
    dbt_valid_to                                    as valide_au,   -- 9999-12-31 pour la version courante
    dbt_valid_to = cast('9999-12-31' as timestamp)  as est_courant
from {{ ref('snap_clients') }}
```

```sql
-- models/marts/dim_produit.sql : même logique ; categorie_id rattache le produit à dim_categorie (flocon)
select
    dbt_scd_id                                      as produit_sk,
    produit_id, libelle, prix, categorie_id,
    dbt_valid_from                                  as valide_du,
    dbt_valid_to                                    as valide_au,
    dbt_valid_to = cast('9999-12-31' as timestamp)  as est_courant
from {{ ref('snap_produits') }}
```

```sql
-- models/marts/dim_categorie.sql : type 1, l'état courant écrase le précédent
select categorie_id, libelle from {{ ref('stg_categories') }}
```

```sql
-- models/marts/dim_date.sql : un jour par ligne entre la première et la dernière vente (0 ligne au lot 1, 655 au lot 2)
with bornes as (
    select min(date_vente) as debut, max(date_vente) as fin from {{ ref('stg_ventes') }}
)
select
    cast(to_char(j, 'YYYYMMDD') as integer)  as date_id,
    cast(j as date)                          as date_complete,
    extract(year from j)::int                as annee,
    extract(quarter from j)::int             as trimestre,
    extract(month from j)::int               as mois,
    (array['lundi','mardi','mercredi','jeudi','vendredi','samedi','dimanche'])
        [extract(isodow from j)::int]        as jour_semaine     -- ne dépend pas de la langue du serveur
from bornes,
     generate_series(bornes.debut::timestamp, bornes.fin::timestamp, interval '1 day') as j
```

```sql
-- models/marts/fct_ventes.sql : une ligne par vente, insertion seule
{{ config(materialized='incremental', incremental_strategy='append', on_schema_change='fail') }}

with nouvelles_ventes as (
    select v.*
    from {{ ref('stg_ventes') }} as v
    {% if is_incremental() %}
    where not exists (select 1 from {{ this }} as f where f.vente_id = v.vente_id)
    {% endif %}
)
select
    v.vente_id,
    c.client_sk,
    p.produit_sk,
    cast(to_char(v.date_vente, 'YYYYMMDD') as integer) as date_id,
    v.quantite,
    v.montant
from nouvelles_ventes as v
left join {{ ref('dim_client') }}  as c on c.client_id  = v.client_id  and c.est_courant
left join {{ ref('dim_produit') }} as p on p.produit_id = v.produit_id and p.est_courant
```

Choix à savoir défendre :

- **Clés de substitution** : `dbt_scd_id` est un hachage stable de la clé et du début de version. Jamais `row_number()` : les dimensions sont reconstruites à chaque run, alors que `fct_ventes`, incrémentale, garde les clés déjà écrites.
- **`dim_client` inclut `adresse`**, en plus des colonnes du schéma du brief : un des 40 déménagements du lot 2 se fait dans la même ville, et sa nouvelle version serait sinon indiscernable de l'ancienne.
- **Insertion seule** (`append` + `not exists`), jamais `merge` : une vente déjà chargée n'est ni modifiée ni rattachée à une version plus récente.
- **Liaison à la version courante** au moment du chargement, comme le demande le brief §6. Avec la stratégie `check`, `valide_du` est l'heure du snapshot et non une date métier : une jointure sur la date de la vente ne trouverait aucune version pour des ventes de 2024.
- **`left join` + tests `not_null`** sur les clés : une vente orpheline fait échouer `dbt_test` au lieu de disparaître en silence.
- **Contrats dbt** (`contract: {enforced: true}` dans `_marts.yml`) : les noms et types de colonnes exposés aux analystes sont figés, et un changement de source casse la construction au lieu de changer l'interface. Avec la couche `staging` et les snapshots, c'est la réponse à « que les changements de la source soient absorbés ».

### 8.6 Tests dbt

| Niveau | Tests | Pourquoi |
|---|---|---|
| Sources (`raw`) | `unique` et `not_null` sur les clés ; `relationships` produits → catégories, ventes → clients et produits ; `dbt_utils.expression_is_true` (`prix > 0`, `quantite > 0`) | Ne jamais photographier une source douteuse |
| Snapshots | `unique` sur `dbt_scd_id` ; test singulier « une seule version courante par clé » | Intégrité de l'historique |
| Marts | `unique` et `not_null` sur `client_sk`, `produit_sk`, `categorie_id`, `date_id`, `vente_id` ; `relationships` des faits vers les dimensions et de `dim_produit` vers `dim_categorie` | Flocon cohérent |
| Règles métier | Pas de chevauchement de périodes de validité ; `montant` ≈ `quantite × prix` de la version liée (± 0,01) | Ce que l'ETL 1 garantit reste vrai dans l'entrepôt |
| Réconciliation | `count(fct_ventes) = count(raw.ventes)` ; clients courants de `dim_client` = lignes de `raw.clients` | OLTP et OLAP racontent la même histoire |

Les versions récentes de dbt attendent les paramètres des tests génériques sous une clé `arguments:` ; l'ancienne forme produit un avertissement de dépréciation.

### 8.7 Lancer dbt depuis Airflow

```python
# novashop/etl2/dbt_runner.py (principe)
DBT = "/opt/airflow/dbt-venv/bin/dbt"
PROJET = "/opt/airflow/dbt/novashop"

def executer_dbt(commande: str, run_id: str, identifiants: dict) -> None:
    cible = Path("/tmp/dbt") / run_id                         # artefacts isolés par exécution
    proc = subprocess.run(
        [DBT, *shlex.split(commande), "--project-dir", PROJET, "--profiles-dir", PROJET, "--target-path", str(cible)],
        env={**os.environ, **identifiants, "DBT_LOG_PATH": str(cible / "logs")},
        capture_output=True, text=True,
    )
    print(proc.stdout)                                        # visible dans les logs Airflow
    resultats = lire_run_results(cible / "run_results.json")  # absent si dbt échoue à la compilation
    journaliser_noeuds(resultats)                             # une ligne etl_log par nœud (§9)
    if proc.returncode != 0:
        en_echec = [r["unique_id"] for r in resultats if r["status"] in ("error", "fail")]
        raise RuntimeError(f"dbt {commande} : échec sur {en_echec or proc.stderr[-500:]}")
```

- Les identifiants viennent de la connexion Airflow `novashop_olap` (`DBT_USER`, `DBT_PASSWORD`) : une seule source de vérité.
- Pour chaque nœud de `run_results.json` : statut, durée, et nombre de lignes (`rows_affected` quand dbt le fournit, sinon `count(*)` de la relation cible).
- Si le projet grossit, `astronomer-cosmos` crée une tâche Airflow par modèle dbt. Pour une dizaine de modèles, quatre tâches et la lecture de `run_results.json` donnent la même traçabilité sans dépendance supplémentaire.

> **Ajustements faits à l'implémentation (étape 3).**
> - **Sélection des tests :** les 32 tests dbt se répartissent en deux phases sans recouvrement. Avant le snapshot : `test --select source:oltp --indirect-selection cautious` (18 tests). Le mode `cautious` ne garde que les tests dont tous les parents sont des sources : la réconciliation OLTP/OLAP, qui dépend aussi du fait, attend la phase suivante. Après les modèles : `test --select path:snapshots path:models/marts path:tests` (14 tests). Ces commandes sont définies une seule fois, dans `novashop/etl2/dbt_runner.py` (`PHASES_DBT`).
> - **Contrats :** les colonnes texte des marts sont typées `text`. Les contrats créent de vraies contraintes `PRIMARY KEY` et `NOT NULL` dans PostgreSQL. Il n'y a pas de clé étrangère physique, car les dimensions sont reconstruites à chaque run.
> - **`dim_client` garde `adresse` :** c'est confirmé par les données. Le client 213 déménage dans Reims, et sans l'adresse ses deux versions seraient identiques.
> - **Réconciliation :** elle vérifie aussi que la version courante de chaque client porte les mêmes valeurs que l'OLTP.
> - **Identifiants dbt :** dbt les reçoit de la connexion Airflow `novashop_olap`, par variables d'environnement. Les artefacts et les logs vont dans un dossier propre à chaque exécution (`DBT_TARGET_PATH`, `DBT_LOG_PATH`).
> - **Copie OLTP → raw :** elle prend l'ordre des colonnes dans `information_schema`. Lancée à la main, elle lit les 4 tables dans une même transaction `REPEATABLE READ`, donc sur une photo cohérente de l'OLTP.
> - **Remise à zéro :** `bootstrap/vider_donnees.py` vide les données (OLTP, raw, registre, historique dbt, lots, rejets) et archive le journal, sans toucher aux rôles, aux tables ni à Airflow.
> - **Vérifié en rejouant depuis des bases vides :**
>   - lot 1 : 500 / 80 / 8 / 0 ;
>   - lot 2 : 595 / 95 / 9 / 5 000 et 655 jours dans `dim_date` ; 45 clients et 10 produits ont 2 versions, toutes les ventes sont rattachées aux versions courantes ;
>   - rejeu sans nouveau lot : aucun changement.

> **Ajustements faits à l'implémentation (étape 4).**
> - **DAG de l'ETL 2 créé actif :** `novashop_etl2_oltp_olap` est créé avec `is_paused_upon_creation=False`. En pause, l'ETL 1 qui l'attend attendrait sans fin. Par sécurité, `declencher_etl2` a aussi un délai maximal d'une heure.
> - **Retries :** les copies en ont un ; les phases dbt n'en ont pas, car un test en échec ne se répare pas tout seul.
> - **Journal dbt :** une ligne par snapshot ou modèle. `lignes_traitees` y vaut le volume de la cible après l'exécution, et le message reprend ce que dbt a écrit : `INSERT 0 95` sur `snap_clients` au lot 2, soit 50 nouveaux clients et 45 nouvelles versions. Pour les tests, une ligne de synthèse, puis une ligne par test en échec. Le DETAIL de PostgreSQL n'y figure jamais.
> - **Artefacts dbt :** ceux d'une phase en échec restent dans le dossier temporaire de la tâche pour l'analyse ; ils sont supprimés en cas de succès.
> - **Limite assumée :** les tests de l'entrepôt passent après la construction des tables. Vérifié en glissant dans l'OLTP une vente incohérente qui contourne l'ETL 1 : `dbt_test` échoue, l'alerte nomme `novashop_etl2_oltp_olap`, l'étape `dbt_test` et le test `montant_coherent`. Mais la vente était déjà dans `fct_ventes`. C'est pourquoi les règles du brief sont appliquées dès l'ETL 1.
> - **Test de bout en bout :** `scripts/e2e.py` vide les données, puis passe le lot 1, le lot 2 et une relance du lot 2 par la vraie chaîne (ETL 1, qui déclenche l'ETL 2 et l'attend). Il compare l'OLTP et l'entrepôt aux volumes du brief, et dure environ 4 minutes.

---

## 9. Journal des traitements (`etl_log.csv`)

- Colonnes exactement celles du brief (§7), dans cet ordre : `date_traitement, pipeline, etape, fichier_entree, cible, heure_debut, heure_fin, duree_s, lignes_traitees, lignes_rejetees, statut, message`.
- `pipeline` = `dag_id`, `etape` = `task_id` : lus dans le contexte Airflow, jamais écrits en dur.
- `date_traitement` = **le même horodatage** que celui écrit dans les lignes chargées : on relie ainsi une ligne du journal aux données qu'elle a produites.
- `fichier_entree` en chemin relatif (`sources/lot2/clients.csv`) ; `cible` complète (`oltp.public.clients`, `olap.snapshots.snap_clients`).
- Une ligne par fichier (ETL 1), par table copiée (copie), par snapshot ou modèle (dbt). Pour `dbt_test` : une ligne de synthèse (`lignes_traitees` = tests réussis, `lignes_rejetees` = tests en échec) et une ligne par test en échec.
- `statut` : `ok`, `skip` (fichier absent, aucun lot prêt, nœud dbt sauté) ou `error`.
- Messages sans données personnelles (§13).

Un seul gestionnaire de contexte, utilisé par toutes les tâches :

```python
# novashop/journal.py — indépendant d'Airflow : pipeline et etape sont fournis par la couche taches.py
@contextmanager
def etape_journalisee(pipeline, etape, fichier_entree, cible, date_traitement):
    e = LigneJournal(date_traitement, pipeline, etape, fichier_entree, cible, heure_debut=maintenant())
    try:
        yield e                                   # la tâche renseigne lignes_traitees, lignes_rejetees, message
        e.statut = "ok"
    except EtapeIgnoree as exc:                   # ex. ventes.csv absent au lot 1
        e.statut, e.message = "skip", str(exc)
        raise
    except Exception as exc:
        e.statut, e.message = "error", resume_erreur(exc)   # type + message tronqué, sans valeurs de lignes
        raise                                     # tâche en échec → retries → alerte Slack
    finally:
        e.heure_fin = maintenant()
        ajouter_ligne(CHEMIN_JOURNAL, e)          # verrou fcntl.flock : des tâches tournent en parallèle
```

La couche `taches.py` transforme `EtapeIgnoree` en `AirflowSkipException`, pour que la tâche apparaisse « skipped » dans l'interface. Avec les retries, une tentative ratée laisse une ligne `error`, puis la tentative réussie une ligne `ok` : le journal reflète ce qui s'est réellement passé.

```csv
date_traitement,pipeline,etape,fichier_entree,cible,heure_debut,heure_fin,duree_s,lignes_traitees,lignes_rejetees,statut,message
2026-12-02T10:00:04+01:00,novashop_etl1_csv_oltp,charger_clients,sources/lot1/clients.csv,oltp.public.clients,2026-12-02T10:00:04+01:00,2026-12-02T10:00:05+01:00,0.84,500,2,ok,"inserees=500 maj=0 inchangees=0"
2026-12-02T10:00:06+01:00,novashop_etl1_csv_oltp,charger_ventes,sources/lot1/ventes.csv,oltp.public.ventes,2026-12-02T10:00:06+01:00,2026-12-02T10:00:06+01:00,0.01,0,0,skip,"fichier absent (ventes à partir du lot 2)"
2026-12-02T11:00:29+01:00,novashop_etl2_oltp_olap,dbt_snapshot,olap.raw.clients,olap.snapshots.snap_clients,2026-12-02T11:00:29+01:00,2026-12-02T11:00:31+01:00,1.92,595,0,ok,"+45 versions, +50 clients"
```

Toutes les heures, la supervision recharge ce fichier dans `ops.etl_log` (`TRUNCATE` + `COPY`) pour Grafana.

---

## 10. Alertes Slack

1. Dans Slack : créer une application → *Incoming Webhooks* → canal `#novashop-alertes` → copier l'URL.
2. Connexion Airflow `slack_alertes`, déclarée dans `.env` (§4), jamais dans le code.
3. Notifier commun, posé dans les `default_args` de chaque DAG :

```python
# novashop/alertes.py
from airflow.providers.slack.notifications.slack_webhook import send_slack_webhook_notification

alerte_slack = send_slack_webhook_notification(
    slack_webhook_conn_id="slack_alertes",
    text=(":rotating_light: *NovaShop — échec*\n"
          "• pipeline : `{{ dag.dag_id }}`\n"
          "• étape : `{{ ti.task_id }}`\n"
          "• exécution : `{{ run_id }}`"),
)
```

4. Règles :
   - l'alerte part **après épuisement des retries** : un incident passager ne dérange personne ;
   - pas d'alerte sur `declencher_etl2` : l'alerte utile vient d'ETL 2, qui nomme l'étape fautive ;
   - jamais de données personnelles dans le message.
5. Test : copier `tests/fixtures/lot_entete_casse/` dans `sources/`, puis déclencher ETL 1 avec le paramètre `lot` = `lot_entete_casse`. `valider_fichiers` échoue et le message nomme le pipeline `novashop_etl1_csv_oltp` et l'étape `valider_fichiers`.
6. Les dépassements de SLO (§12) passent par le même canal, préfixés `:warning:`.

> **Implémentation (étape 2).** L'URL du webhook se colle dans `SLACK_WEBHOOK_URL` du `.env`, et docker-compose en construit la connexion Airflow `slack_alertes`. Tant que la variable est vide, le message est écrit dans le log de la tâche. Le callback `novashop.alertes.alerte_slack` remplace le notifier générique : il ajoute l'erreur, résumée sans secret ni donnée personnelle.

---

## 11. Sauvegardes (cron + `pg_dump`)

| Sauvegarde | Contenu | Fréquence (cron) | Fichier | Rétention |
|---|---|---|---|---|
| Complète | Toute la base `olap` | Tous les jours à 02:00 | `backups/full/olap_complete_AAAAMMJJ_HHMMSS.dump` | 14 jours |
| Partielle | Schéma `snapshots` seul : l'historique | Toutes les 6 h | `backups/partial/olap_snapshots_AAAAMMJJ_HHMMSS.dump` | 7 jours |
| Test de restauration | Dernière complète restaurée dans `olap_restore_test`, puis comptages | Dimanche 03:30, et avant chaque démo | Ligne dans `backups/backup_log.csv` | — |

Pourquoi ces fréquences : l'OLTP se recharge depuis les CSV et les marts se reconstruisent avec dbt, mais **l'historique des snapshots n'existe nulle part ailleurs**, donc on le sauvegarde plus souvent. Perte maximale acceptée (RPO) : 6 h pour l'historique, 24 h pour le reste. Le test de restauration mesure aussi la durée d'une reprise (RTO).

```dockerfile
# docker/backup/Dockerfile
FROM postgres:18                       # pg_dump 18 : même version majeure que le serveur, obligatoire
RUN apt-get update && apt-get install -y --no-install-recommends cron \
 && rm -rf /var/lib/apt/lists/* \
 && ln -snf /usr/share/zoneinfo/Europe/Paris /etc/localtime
COPY --chmod=755 entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
```

```bash
#!/usr/bin/env bash
# docker/backup/entrypoint.sh
set -euo pipefail
install -m 600 /run/secrets/pgpass /root/.pgpass   # libpq exige 0600, quelle que soit la source du secret
mkdir -p /backups/full /backups/partial /backups/logs
crontab /opt/backup/crontab
exec cron -f                                       # cron au premier plan : processus principal du conteneur
```

```
# scripts/backup/crontab — cron ne transmet pas les variables du conteneur : on les déclare ici
SHELL=/bin/bash
PATH=/usr/lib/postgresql/18/bin:/usr/bin:/bin
# min heure jour mois jsem  commande
0    2     *    *    *     /opt/backup/sauvegarde.sh complete  >> /backups/logs/cron.log 2>&1
0    */6   *    *    *     /opt/backup/sauvegarde.sh partielle >> /backups/logs/cron.log 2>&1
30   3     *    *    0     /opt/backup/test_restauration.sh    >> /backups/logs/cron.log 2>&1
0    4     *    *    *     /opt/backup/purge.sh                >> /backups/logs/cron.log 2>&1
# (le fichier doit se terminer par un saut de ligne)
```

```bash
#!/usr/bin/env bash
# scripts/backup/sauvegarde.sh complete|partielle — aucun mot de passe ici : libpq lit /root/.pgpass
set -euo pipefail
TYPE="$1"; TS="$(date +%Y%m%d_%H%M%S)"; DEBUT=$(date +%s)
case "$TYPE" in
  complete)  OUT="/backups/full/olap_complete_${TS}.dump";     OPTS=() ;;
  partielle) OUT="/backups/partial/olap_snapshots_${TS}.dump"; OPTS=(--schema=snapshots) ;;
  *) echo "type inconnu : $TYPE" >&2; exit 2 ;;
esac
if pg_dump --host=postgres-data --username=svc_backup --dbname=olap --no-password \
           --format=custom --compress=6 "${OPTS[@]}" --file="${OUT}.part"; then
  mv "${OUT}.part" "$OUT" && sha256sum "$OUT" > "${OUT}.sha256" && STATUT=ok
else
  rm -f "${OUT}.part"; STATUT=error
fi
echo "$(date -Iseconds),${TYPE},${OUT},$(stat -c %s "$OUT" 2>/dev/null || echo 0),$(( $(date +%s) - DEBUT )),${STATUT}" \
  >> /backups/backup_log.csv
[ "$STATUT" = ok ]
```

```
# secrets/pgpass — généré par make bootstrap à partir du .env, jamais versionné
# hôte:port:base:utilisateur:mot_de_passe
postgres-data:5432:olap:svc_backup:<mot de passe>
postgres-data:5432:*:svc_restore:<mot de passe>
```

Test de restauration (`test_restauration.sh`, avec `PGHOST=postgres-data`, `PGUSER=svc_restore` et `--no-password` partout) :

1. prendre le dernier dump complet et vérifier son empreinte (`sha256sum --check`) ;
2. `dropdb --if-exists olap_restore_test`, puis `createdb olap_restore_test` ;
3. `pg_restore --exit-on-error --no-owner --no-acl -d olap_restore_test <dump>` ;
4. compter `marts.fct_ventes` et `snapshots.snap_clients` dans la base restaurée, comparer aux volumes attendus ;
5. `dropdb olap_restore_test` et écrire une ligne `ok`, ou `error` via un `trap ERR`, dans `backup_log.csv`.

Faire de même avec une sauvegarde partielle (`pg_restore -n snapshots`). `purge.sh` applique la rétention (`find … -mtime +14 -delete` pour les complètes, `+7` pour les partielles). En option, copier les dumps hors du disque WSL (vers `D:\` par exemple), pour se rapprocher de la règle 3-2-1.

> **Ajustements faits à l'implémentation (étape 5).**
> - **Horaires :** ils sont décalés de l'heure pile, où l'ETL 1 cherche un lot. Complète à 02:30, partielle toutes les 6 h à HH:45, tests de restauration le dimanche à 03:30 (complète) et 03:45 (partielle), purge à 04:15.
> - **Contrôle de la restauration :** il ne compare pas la base restaurée à des volumes attendus, qui changent à chaque lot, mais au fichier lui-même. Le nombre de lignes de chaque table, compté dans les blocs `COPY` du dump, doit être égal au `count(*)` de la table restaurée. Le contrôle reste exact quel que soit le moment de la sauvegarde. Le message cite aussi les repères du brief : après le lot 2, `fct_ventes` = 5 000 et `snap_clients` = 595. La base jetable est fermée à `PUBLIC`, puis supprimée.
> - **Rétention :** les 3 sauvegardes les plus récentes de chaque type sont toujours gardées, même au-delà de la durée de conservation. Si les sauvegardes s'arrêtent, la purge n'efface donc pas les dernières bonnes copies. `purge.sh --simulation` affiche ce qui serait supprimé.
> - **`.pgpass` :** il est recopié en 0600 depuis le secret Docker **à chaque exécution**, pas seulement au démarrage. Un mot de passe changé (bootstrap) est pris en compte sans redémarrer le conteneur. Avant le premier bootstrap, `init_env.py` crée un `secrets/pgpass` vide : sans lui, `docker compose up` échouerait.
> - **cron ne transmet pas l'environnement :** l'entrypoint recopie les variables utiles dans `/etc/novashop/backup.env`, que `commun.sh` recharge. `verifier_cron.sh` le prouve : il confie une sauvegarde partielle à cron pour la minute suivante, attend sa ligne dans le journal, puis remet la planification d'origine.
> - **Conteneur :** `init: true` (tini en PID 1, arrêt propre de cron). Un `tmpfs` est monté sur `/var/lib/postgresql`, volume déclaré par l'image `postgres` alors qu'aucun serveur ne tourne ici. Les fichiers produits sont en 0600 et appartiennent à `AIRFLOW_UID` sous Linux et WSL. Les tâches livrées avec le paquet cron sont retirées.
> - **Journal :** `backups/backup_log.csv` a les colonnes `horodatage, operation, type, fichier, taille_octets, duree_s, statut, message`, avec une ligne par sauvegarde, restauration ou purge. Le détail est dans `backups/logs/sauvegardes.log` et `docker compose logs backup`.
> - **Contre-épreuve :** `verifier_alteration.sh` tronque une copie de la dernière sauvegarde et vérifie que le test de restauration la refuse. Le journal de l'essai reste dans un dossier temporaire, et le vrai journal n'est pas touché.
> - **Commandes :** `make sauvegarde [TYPE=partielle]`, `make restauration`, `make cron`, `make alteration`, `make purge`, `make sauvegardes` (au lieu de `backup-full`, `backup-partial`, `restore-test`). `scripts/e2e.py` se termine par une sauvegarde et une restauration de chaque type, puis par le refus d'un fichier altéré.
> - **Vérifié :**
>   - complète : 15 tables, 270 Ko ; restauration de 12 690 lignes identiques au fichier, en moins d'une seconde ;
>   - partielle : 2 tables, 690 lignes ;
>   - un fichier tronqué, une empreinte absente ou l'absence de sauvegarde font échouer le test, qui écrit sa ligne `error` ;
>   - `svc_backup` ne peut ni créer ni supprimer, et `svc_restore` n'a pas accès à `olap` ;
>   - cron a déclenché une sauvegarde à l'heure demandée ;
>   - la règle de rétention est vérifiée par un test automatique.
> - **Restaurer réellement l'entrepôt après un incident** (remplacer `olap` par une sauvegarde) : c'est une procédure distincte, à écrire dans le runbook (étape 8). Le test hebdomadaire prouve que les fichiers sont restaurables.

---

## 12. SLA, SLO, SLI et tableau de bord

Définitions (proposition, à reformuler par l'équipe comme le demande le brief) :

- **SLI** (*indicateur de niveau de service*) : une **mesure** objective du service, calculée à partir de données. Exemple : le pourcentage d'étapes réussies sur 30 jours.
- **SLO** (*objectif de niveau de service*) : la **cible interne** fixée pour un SLI. Exemple : au moins 95 % d'étapes réussies sur 30 jours glissants. L'écart toléré (ici 5 %) est le *budget d'erreur*.
- **SLA** (*accord de niveau de service*) : l'**engagement** pris envers les utilisateurs du service (ici les analystes et la direction commerciale), bâti sur un ou plusieurs SLO, avec ce qui se passe s'il n'est pas tenu : communication, priorité de correction, post-mortem. Il est en général moins exigeant que le SLO, pour garder une marge.

Proposition de SLA : *« Les ventes d'un lot sont consultables dans l'entrepôt au plus tard 2 h après le dépôt du lot, pour 95 % des lots d'un mois. Toute panne est signalée sur Slack et prise en charge sous 4 h ouvrées. L'historique des clients et des produits est sauvegardé au moins toutes les 6 h, et sa restauration est testée chaque semaine. »*

| SLI | Calcul (source) | SLO |
|---|---|---|
| Fraîcheur | `fin − arrivee` par lot (`ops.lots`) | ≤ 2 h pour 95 % des lots |
| Taux de réussite | Étapes `ok` / étapes `ok` + `error`, 30 jours glissants (`ops.etl_log`) | ≥ 95 % |
| Durée de la chaîne | `fin − debut` par lot, 95e centile (`ops.lots`) | ≤ 10 min |
| Qualité : rejets | Σ `lignes_rejetees` / Σ (`lignes_traitees` + `lignes_rejetees`), par fichier (`ops.etl_log`) | ≤ 2 % (constaté : 0,4 % et 0,5 % sur les clients) |
| Qualité : tests dbt | Tests réussis / tests exécutés (ligne de synthèse de `dbt_test`) | 100 % |
| Réconciliation | `count(raw.ventes) = count(marts.fct_ventes)` ; clients courants de `dim_client` = lignes de `raw.clients` | 100 % |
| Délai de réaction | Prise en charge − alerte (`ops.incidents`) | ≤ 4 h ouvrées |
| Sauvegardes | Sauvegardes `ok` / planifiées sur 7 jours ; âge du dernier test de restauration réussi (`ops.backup_log`) | 100 % ; test de moins de 7 jours |

```sql
-- Exemple : ops.v_sli_taux_reussite
CREATE OR REPLACE VIEW ops.v_sli_taux_reussite AS
SELECT round(100.0 * count(*) FILTER (WHERE statut = 'ok')
             / nullif(count(*) FILTER (WHERE statut IN ('ok', 'error')), 0), 1) AS valeur_pct,
       95.0 AS cible_pct
FROM ops.etl_log
WHERE heure_debut > now() - interval '30 days';
```

Mise en œuvre :

- DAG `novashop_supervision_sla` (toutes les heures) : `ingerer_etl_log` et `ingerer_backup_log` (CSV → `ops`, `TRUNCATE` + `COPY`, idempotent), puis `verifier_slo` (alerte `:warning:` si un SLO est dépassé).
- Les SLI sont des **vues SQL** (`ops.v_sli_*`) : toujours à jour, versionnées avec le bootstrap, lues par Grafana avec `svc_grafana` (lecture seule).
- Délai de réaction : un petit DAG `novashop_acquitter_alerte`, déclenché depuis son formulaire par la personne qui prend l'alerte, écrit l'heure de prise en charge dans `ops.incidents`.
- Grafana : source de données PostgreSQL et tableau de bord **provisionnés par fichiers** (`docker/grafana/provisioning/`, mot de passe lu dans une variable d'environnement). Une tuile par SLI avec sa cible (vert ou rouge), la durée des lots dans le temps, les rejets par fichier, les dernières erreurs. On construit le tableau une fois dans l'interface, puis on exporte son JSON et on le versionne.

**Ajustements faits à l'implémentation (étape 6)** — détail dans [SLA.md](SLA.md) :

- **SLA moins exigeant que les SLO**, comme annoncé plus haut : 4 h et 90 % des lots dans l'engagement, 2 h et 95 % dans l'objectif ; prise en charge sous un jour ouvré dans l'engagement, 4 h ouvrées dans l'objectif.
- **Onze indicateurs au lieu de huit** : le SLI « sauvegardes » est éclaté en quatre. Le taux de réussite sur 7 jours ne voit pas un cron arrêté (aucune ligne, donc aucun échec) ; l'âge de la dernière complète (≤ 26 h), de la dernière partielle (≤ 7 h) et du dernier test de restauration (≤ 8 jours) le voient. Dès le premier jour, l'indicateur partiel a d'ailleurs signalé une vraie absence : la stack était arrêtée pendant la nuit.
- **Cibles en données** : table `ops.slo`, remplie par `bootstrap/sql/50_olap_supervision.sql`, plutôt que des constantes dans chaque vue. Une vue `ops.v_sli` rend, pour chaque indicateur, la valeur, la cible, l'état et le budget d'erreur consommé ; Grafana et la supervision la lisent toutes deux.
- **Aucune vue ne dépend d'une table de dbt** : dbt et `vider_donnees.py` suppriment ces tables avec `CASCADE`, ce qui emporterait les vues. La réconciliation passe par la fonction `ops.reconciliation()` (SQL dynamique, `SECURITY DEFINER`) : Grafana obtient quatre comptages sans aucun droit sur `raw`.
- **`ops.backup_log` réaligné** sur les colonnes réelles de `backup_log.csv` (dont `operation`), puis chargé par `COPY … HEADER MATCH`, qui refuse un fichier dont l'en-tête aurait changé. La table créée au §6.5, toujours vide, est recréée par le bootstrap.
- **Lecture des journaux** : `etl_log.csv` sous le même verrou que ses écrivains ; `backup_log.csv`, écrit par un autre conteneur, est lu jusqu'à sa dernière ligne complète. Les conteneurs Airflow montent `backups/` en lecture seule.
- **Incidents** : l'alerte d'échec de tâche ouvre aussi un incident (`origine = tache`) ; un objectif qui passe au rouge en ouvre un (`origine = slo`). Une seule alerte par passage au rouge, grâce à `ops.slo_historique`. Le DAG s'appelle `novashop_acquitter_incident` ; un double acquittement est ignoré (`skip`), il n'est pas compté comme une erreur.
- **Heures ouvrées** : fonction `ops.duree_ouvree()` (lundi-vendredi, 9 h-18 h, Europe/Paris), jours fériés non déduits.
- **Image Grafana** : `grafana/grafana:13.3.2`. `grafana/grafana-oss` n'est plus publiée depuis la 13.0.2 (juin 2026) ; `grafana/grafana` est l'édition libre. Téléchargement des extensions désactivé (`GF_PLUGINS_PREINSTALL_DISABLED`), aucune donnée d'usage envoyée.
- **Compte `svc_grafana`** : `default_transaction_read_only = on` et `statement_timeout = 30s`, en plus du rôle analyst.
- **Tableau de bord** : écrit en JSON et versionné directement (`docker/grafana/dashboards/novashop_sla.json`, non modifiable dans l'interface), plutôt que construit à la main puis exporté.
- **`init_env.py`** complète un `.env` existant avec les clés apparues depuis (ici `GRAFANA_ADMIN_PASSWORD`), sans toucher aux autres valeurs.
- **`lancer_dag.py -p CLE=VALEUR`** pour passer des paramètres : plus simple que du JSON, que PowerShell 5.1 abîme.
- **Test de bout en bout** : deux contrôles de plus. La supervision doit recharger tout `backup_log.csv` et tenir les objectifs de la chaîne de données ; Grafana doit servir le tableau de bord.

---

## 13. RGPD

| Mesure | Mise en œuvre |
|---|---|
| Inventaire | `clients` : nom, prénom, e-mail, téléphone, adresse, ville, code postal, date de naissance (identifiants directs). `ventes` : rattachées à une personne par `client_id` |
| Registre du traitement | Fiche dans `docs/RGPD.md` : finalité (pilotage des ventes), base légale (intérêt légitime), destinataires (engineers, analysts), durées de conservation, mesures de sécurité |
| Minimisation | `dim_client` sans téléphone ni date de naissance (au besoin, une `tranche_age`) ; `raw` et `snapshots` réservés aux engineers |
| Accès | Rôles du §6, comptes nominatifs (traçabilité), ports liés à `127.0.0.1`, authentification SCRAM |
| Secrets | `.env` et `secrets/` hors de git ; `.pgpass` en 0600 ; aucun secret dans le code ni dans les journaux |
| Journaux et alertes | Aucune donnée personnelle dans `etl_log.csv`, les messages d'erreur ou Slack. Les erreurs PostgreSQL citent les valeurs en cause (`Key (email)=(…)`) : ne garder que le code SQLSTATE et le nom de la contrainte |
| Rejets | Contiennent des données personnelles : dossier réservé, purge à 30 jours |
| Conservation | Clients sans achat depuis 3 ans : anonymisation (référentiel CNIL sur la gestion commerciale) ; sauvegardes 14 jours ; journal 1 an |
| Droit d'accès | `scripts/rgpd/export_client.sql` : toutes les données d'un `client_id`, OLTP et historique |
| Droit à l'effacement | `scripts/rgpd/anonymiser_client.sql` : anonymiser dans l'OLTP **et dans toutes les versions de `snapshots.snap_clients`**, sinon l'historique garde l'ancienne identité. `raw` et les marts suivent au run suivant ; les sauvegardes expirent sous 14 jours (à dire dans la réponse à la personne). Les ventes gardent leur `client_id` : les statistiques restent justes |
| Sauvegardes | Contiennent des données personnelles : fichiers en 0600, chiffrement possible (`age` ou `gpg`) |
| Données de test | Fictives (`example.com`), donc versionnables ; de vraies données ne le seraient jamais |

**Ajustements faits à l'implémentation (étape 7)** — détail dans [RGPD.md](RGPD.md) :

- **Module Python au lieu de deux scripts SQL** : `python -m novashop.rgpd exporter | anonymiser | controler | registre`, dans le conteneur `airflow-cli`. L'export (JSON) va dans `exports_rgpd/`, monté seulement dans ce conteneur et exclu de git.
- **Anonymisation plutôt que suppression**, partout où l'identité est copiée : OLTP, `raw`, toutes les versions de `snap_clients`, `dim_client` (sans attendre dbt), et les lignes de `rejects/`. Valeurs neutres qui respectent les contraintes (`00000`, e-mail `anonyme-<id>@anonyme.invalid`, unique par client). L'entrepôt est traité avant la production : une opération interrompue se termine en la relançant.
- **Registre `oltp.public.rgpd_effacements`, lu par l'ETL 1** : ajout par rapport au plan. Sans lui, le lot suivant, qui contient encore l'identité, la réécrirait dans la production, et le snapshot créerait une nouvelle version identifiable. Vérifié : après effacement, la relance du lot 2 garde 595 versions et 0 ligne lisible.
- **Contrôle `controler`** : compte les lignes où l'identité est encore lisible, emplacement par emplacement ; 0 partout attendu.
- **`vider_donnees.py`** vide aussi le registre des effacements : il fait partie des données de la chaîne.

---

## 14. Maintenance et exploitation

DAG `novashop_maintenance` (le dimanche à 05:00) :

- `VACUUM (ANALYZE)` des deux bases : après des `TRUNCATE` + `COPY` répétés, les statistiques comptent ;
- purge des rejets de plus de 30 jours, archivage du journal de plus d'un an ;
- `dbt docs generate --static` : documentation et dictionnaire de données dans un seul fichier HTML ;
- taille des bases et du dossier `backups/` enregistrée dans `ops`, pour suivre la capacité.

Chaque mois, à la main : `airflow db clean` (purge des anciennes métadonnées d'Airflow), mises à jour de correctifs des images (3.4.x, 18.x), revue des droits (membres partis, mots de passe).

**Ajustements faits à l'implémentation (étape 7)** :

- **Horaire : dimanche 05:20** au lieu de 05:00 : l'ETL 1 cherche un lot à l'heure pile, et les anonymisations de conservation touchent la table des clients.
- **Tâche `conservation_rgpd`** ajoutée (clients sans achat ni mise à jour depuis 3 ans), avant les `VACUUM`.
- **Documentation dbt** copiée dans `dbt/novashop/documentation/index.html` (non versionnée, régénérée chaque semaine), car chaque exécution de dbt a son propre dossier `target/` temporaire.
- **Capacité** : `ops.capacite` et la vue `ops.v_capacite` (dernière taille et évolution), affichées dans un panneau de Grafana.
- **Archivage du journal** sous le verrou de ses écrivains, avec réécriture atomique (fichier temporaire, puis remplacement).
- **`mesurer_capacite`** tourne même si une autre tâche a échoué (`all_done`).

Documentation à livrer (`docs/`) :

| Document | Contenu |
|---|---|
| `README.md` | Démarrage en 5 commandes |
| `ARCHITECTURE.md` | Ce plan, tenu à jour au fil du projet |
| `DECISIONS.md` | Une fiche par choix structurant : PostgreSQL plutôt que Snowflake, LocalExecutor, snapshots `check`, liaison à la version courante… |
| `RUNBOOK.md` | Exploitation : démarrer, ajouter un lot, retraiter un lot, réagir à une alerte, restaurer, changer un mot de passe, ajouter un membre |
| `SLA.md` | Définitions, indicateurs, cibles, lecture du tableau de bord |
| `RGPD.md` | Registre du traitement, durées de conservation, procédures d'accès et d'effacement |
| Documentation dbt | Description de chaque table et colonne (YAML) et lignage |

**Ajustements faits à l'implémentation (étape 8)** :

- **Documents livrés** : `RUNBOOK.md`, `DECISIONS.md` (13 fiches), `SLA.md`, `RGPD.md`, le guide PDF et ce plan, qui tient lieu d'`ARCHITECTURE.md`. Le README les référence tous.
- **Restauration réelle outillée et testée** : `scripts/restaurer_entrepot.py`. Il restaure dans une base neuve (`olap_restauree`), contrôle les volumes, puis échange les noms ; l'ancienne base est gardée. Le superutilisateur n'agit que dans le conteneur, par le socket local. Testé le 2 décembre 2026 : 5 000 ventes, 595 versions de clients, droits et indicateurs conformes après coup.
- **RGPD et restauration** : une sauvegarde plus ancienne qu'un effacement ramène l'identité dans l'entrepôt. Le registre, lui, est dans la production, non restaurée : le script rejoue les effacements (`python -m novashop.rgpd reappliquer`) **avant** l'ETL 2, sinon le snapshot créerait une version anonyme tout en gardant l'ancienne. Vérifié sur les clients 14 et 56.
- **Production perdue** : pas de sauvegarde de l'OLTP. On la reconstruit en rechargeant le **dernier** lot, qui contient l'état complet. Testé : volumes exacts, aucune fausse version dans l'historique, effacements RGPD respectés. Rejouer les anciens lots, au contraire, créerait de fausses versions.
- **Régression trouvée et corrigée** : depuis l'étape 6, `svc_grafana` ouvre ses transactions en lecture seule. Le contrôle « l'analyst ne peut pas écrire » échouait donc sur ce verrou, et ne testait plus le privilège. Il repasse sa transaction en lecture-écriture avant d'essayer d'écrire. `verifier_droits.py` fait désormais partie de `scripts/e2e.py`.

---

## 15. Stratégie de tests

| Niveau | Outil | Contenu |
|---|---|---|
| Unitaires | pytest | Un test par règle du §7.3 sur `tests/fixtures/lot_anomalies/` : e-mail invalide, code postal « 6000 » ou « 75A01 », téléphone vide, doublon, prix « 0 » et « abc », catégorie 99, vente datée de demain, quantité « 0 » et « 1.5 », montant faux, vente en double |
| DAG | pytest + `DagBag` | Import sans erreur, callback Slack présent, `max_active_runs=1`, aucun accès base pendant l'analyse du fichier |
| Données | dbt | §8.6 |
| Droits | pytest + psycopg | Les 6 contrôles du §6.6 |
| Bout en bout | `make e2e` | Bases vides → lot 1 : 500 / 80 / 8 / 0 → lot 2 : 595 / 95 / 9 / 5 000, `dim_date` = 655 → relance du lot 2 : volumes identiques, 0 insertion, 5 000 ventes ignorées |
| Sauvegarde | `test_restauration.sh` | Restauration réelle et comptages |
| Qualité du code | ruff, sqlfluff (dialecte postgres), pre-commit | Style homogène, erreurs simples bloquées avant le commit |

Les tests tournent **dans le conteneur** (`docker compose run --rm airflow-cli pytest`), avec les mêmes versions qu'en exécution : le poste a pandas 3.0.5, l'image aura celle des contraintes Airflow.

---

## 16. Extension optionnelle : Snowflake

À n'entreprendre qu'une fois le socle PostgreSQL validé (volumes attendus, droits, sauvegardes), et avec l'accord du formateur.

### 16.1 Ce qui change

- L'ETL 1 et l'OLTP ne bougent pas. La base `olap` PostgreSQL reste : c'est elle qui répond au brief.
- Une tâche supplémentaire copie l'OLTP vers Snowflake `NOVASHOP.RAW`.
- Le **même** projet dbt reçoit une deuxième cible (`--target snowflake`). Les quelques différences de dialecte passent par des macros : `dbt_utils.date_spine` pour `dim_date`, une macro `adapter.dispatch` pour le jour de la semaine en français.

### 16.2 Python connector ou dbt ?

Les deux, chacun son rôle : **Python charge, dbt transforme.**

- Chargement : `snowflake-connector-python` avec `write_pandas`, qui dépose un fichier Parquet dans un stage temporaire puis lance un `COPY INTO` (chargement en masse). Jamais d'insertion ligne à ligne (`executemany`) : lent et coûteux en crédits.
- Transformation : `dbt-snowflake`, avec le même code que pour PostgreSQL.

```python
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

with snowflake.connector.connect(
    account=os.environ["SF_ACCOUNT"], user="SVC_AIRFLOW",
    private_key_file="/run/secrets/sf_rsa_key.p8", private_key_file_pwd=os.environ["SF_KEY_PASSPHRASE"],
    role="ENGINEER", warehouse="NOVASHOP_WH", database="NOVASHOP", schema="RAW",
) as cnx:
    cnx.cursor().execute("TRUNCATE TABLE RAW.CLIENTS")
    write_pandas(cnx, df_clients, table_name="CLIENTS", quote_identifiers=False)
```

### 16.3 Bootstrap Snowflake

Même principe qu'au §6 : un script SQL idempotent, lancé une fois par un administrateur avant tout run (`snow sql -f bootstrap/snowflake/00_setup.sql` avec Snowflake CLI, ou via le connecteur). Le pipeline n'utilise ensuite que `SVC_AIRFLOW`.

```sql
USE ROLE SYSADMIN;
CREATE WAREHOUSE IF NOT EXISTS NOVASHOP_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS NOVASHOP;
CREATE SCHEMA IF NOT EXISTS NOVASHOP.RAW;
CREATE SCHEMA IF NOT EXISTS NOVASHOP.SNAPSHOTS;
CREATE SCHEMA IF NOT EXISTS NOVASHOP.STAGING;
CREATE SCHEMA IF NOT EXISTS NOVASHOP.MARTS;

USE ROLE USERADMIN;
CREATE ROLE IF NOT EXISTS ENGINEER;
CREATE ROLE IF NOT EXISTS ANALYST;
CREATE USER IF NOT EXISTS SVC_AIRFLOW
  TYPE = SERVICE DEFAULT_ROLE = ENGINEER DEFAULT_WAREHOUSE = NOVASHOP_WH
  RSA_PUBLIC_KEY = '<contenu de sf_rsa_key.pub, sans les lignes BEGIN/END>';

USE ROLE SECURITYADMIN;
GRANT ROLE ENGINEER TO ROLE SYSADMIN;                  -- rattacher les rôles personnalisés à SYSADMIN
GRANT ROLE ENGINEER TO USER SVC_AIRFLOW;
GRANT USAGE ON WAREHOUSE NOVASHOP_WH TO ROLE ENGINEER;
GRANT USAGE ON WAREHOUSE NOVASHOP_WH TO ROLE ANALYST;
GRANT USAGE, CREATE SCHEMA ON DATABASE NOVASHOP TO ROLE ENGINEER;
GRANT ALL ON ALL SCHEMAS IN DATABASE NOVASHOP TO ROLE ENGINEER;
GRANT USAGE ON DATABASE NOVASHOP TO ROLE ANALYST;
GRANT USAGE ON SCHEMA NOVASHOP.MARTS TO ROLE ANALYST;
GRANT SELECT ON FUTURE TABLES IN SCHEMA NOVASHOP.MARTS TO ROLE ANALYST;
GRANT SELECT ON FUTURE VIEWS  IN SCHEMA NOVASHOP.MARTS TO ROLE ANALYST;

USE ROLE ACCOUNTADMIN;                                  -- garde-fou budgétaire
CREATE RESOURCE MONITOR IF NOT EXISTS NOVASHOP_RM WITH CREDIT_QUOTA = 10 FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE NOVASHOP_WH SET RESOURCE_MONITOR = NOVASHOP_RM;
```

Paire de clés du compte de service (2048 bits minimum), clé privée dans `secrets/`, jamais versionnée :

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 des3 -inform PEM -out secrets/sf_rsa_key.p8
openssl rsa -in secrets/sf_rsa_key.p8 -pubout -out secrets/sf_rsa_key.pub
```

Deuxième cible dans `profiles.yml` :

```yaml
    snowflake:
      type: snowflake
      account: "{{ env_var('SF_ACCOUNT') }}"
      user: SVC_AIRFLOW
      private_key_path: /run/secrets/sf_rsa_key.p8
      private_key_passphrase: "{{ env_var('SF_KEY_PASSPHRASE') }}"
      role: ENGINEER
      warehouse: NOVASHOP_WH
      database: NOVASHOP
      schema: MARTS
      threads: 4
```

### 16.4 Ce que Snowflake ne couvre pas dans le brief

| Exigence | PostgreSQL (socle) | Snowflake (bonus) |
|---|---|---|
| Rôles engineer / analyst | Rôles PostgreSQL, privilège `CONNECT` | Rôles Snowflake et privilèges sur les objets futurs : équivalent, mais pas ce qui est demandé |
| Sauvegarde `pg_dump` + `.pgpass` + cron | ✓ | ✗ : Time Travel, `CLONE` planifié (TASK) ou export `COPY INTO @stage`, à justifier |
| Coût | 0 € | Crédits (entrepôt XS, arrêt après 60 s d'inactivité, plafond mensuel) |
| Authentification | Mot de passe (SCRAM) | Paire de clés pour un compte de service |

---

## 17. Plan de réalisation

| Phase | Contenu | Terminé quand | Charge |
|---|---|---|---|
| 0. Poste et dépôt | WSL, Docker, dépôt dans `~/projets`, git, `.gitignore`, `.gitattributes`, `Makefile`, `.env.example` | `make init` produit un `.env` complet | 0,5 j |
| 1. Infrastructure | Compose : `postgres-data`, Airflow 3.4 (image du projet avec venv dbt), `grafana`, `backup` | `make up` : interface Airflow accessible, services sains | 1 j |
| 2. Bootstrap | Rôles, bases, schémas, tables, droits, `.pgpass` | `make bootstrap` lancé deux fois sans erreur ; 6 contrôles de droits verts | 1 j |
| 3. ETL 1 (code) | Package `novashop` : lecture, règles, rejets, upsert, journal | Tests unitaires verts ; lots 1 et 2 chargés en ligne de commande | 2 j |
| 4. DAG ETL 1 | Tâches, lots, paramètres, retries, Slack | Alerte Slack reçue sur le lot corrompu | 0,5 j |
| 5. dbt | Sources, snapshots, staging, marts, tests, droits | 500 / 80 / 8 / 0, puis 595 / 95 / 9 / 5 000, en lançant dbt à la main | 1,5 j |
| 6. DAG ETL 2 et chaînage | Copie vers `raw`, tâches dbt, journal depuis `run_results.json`, sérialisation des lots | `make e2e` vert, relance idempotente | 1 j |
| 7. Sauvegardes | Conteneur cron, scripts, `.pgpass`, restauration | Fichiers horodatés produits par cron ; restauration réussie | 0,5 j |
| 8. SLA | Définitions, ingestion des journaux, vues SLI, Grafana | Tableau de bord avec les cibles | 1 j |
| 9. RGPD et maintenance | Registre, scripts d'accès et d'effacement, DAG de maintenance | Procédures testées sur un client | 0,5 j |
| 10. Documentation et démo | README, runbook, décisions, documentation dbt, répétition | Démo de 15 min sans accroc | 1 j |

Total : environ 10,5 jours-personne. Répartition possible à quatre : **A** infrastructure, bootstrap, sauvegardes (phases 0, 1, 2, 7) ; **B** ETL 1 (3, 4) ; **C** dbt et ETL 2 (5, 6) ; **D** SLA, RGPD, documentation (8, 9, 10).

À figer ensemble le premier jour, car ce sont les contrats entre les personnes : DDL de l'OLTP et de `raw`, format du journal, conventions de nommage. Ensuite, B et C avancent en parallèle : C peut tester dbt sur quelques lignes insérées à la main dans `raw`.

---

## 18. Scénario de démonstration (environ 15 minutes)

1. `make reset && make up && make bootstrap` : environnement vierge, contrôles de droits verts.
2. `make arrive LOT=1`, puis lancement d'ETL 1 : graphe Airflow, `etl_log.csv` (dont la ligne `skip` des ventes), 2 rejets « doublon », volumes **500 / 80 / 8 / 0**.
3. `make arrive LOT=2` : au run suivant, **595 / 95 / 9 / 5 000**. Montrer un client qui a déménagé (ancienne version avec `valide_au` renseigné, nouvelle avec `est_courant = true`) et la catégorie 7 renommée sans historique.
4. Relancer le lot 2 : volumes identiques, 0 insertion, 5 000 ventes ignorées (idempotence).
5. Lot corrompu : alerte Slack qui nomme le DAG et l'étape.
6. Droits : `ana_…` lit `marts`, échoue à écrire, se voit refuser la connexion à `oltp`.
7. Sauvegardes : fichiers horodatés, puis `make restore-test` en direct.
8. Grafana : les SLI et leurs cibles, lecture du budget d'erreur.

---

## 19. Check-list des pièges

- [ ] Snapshot après **chaque** lot, sinon 550 clients au lieu de 595 (§7.2)
- [ ] `trigger_rule="none_failed"` sur `declencher_etl2`, sinon ETL 2 n'est jamais lancé au lot 1, où les ventes sont « skipped » (§7.1)
- [ ] CSV lus en texte (`dtype=str`, `keep_default_na=False`) : codes postaux « 06000 » (§7.3)
- [ ] `lower()` des e-mails **avant** l'upsert, sinon 9 fausses versions (§2)
- [ ] Dédoublonnage avant `ON CONFLICT DO UPDATE`, sinon « cannot affect row a second time » (§7.4)
- [ ] `date_traitement` hors des `check_cols`, et réécrite seulement si la ligne change (§7.4, §8.4)
- [ ] Clés de substitution déterministes (`dbt_scd_id`), jamais `row_number()` (§8.5)
- [ ] `fct_ventes` en `append` + `not exists`, jamais `merge` (§8.5)
- [ ] `dbt_valid_to_current` fixé dès le premier snapshot (§8.4)
- [ ] Macro `generate_schema_name`, sinon des schémas `marts_staging`, `marts_marts` (§8.3)
- [ ] Volume PostgreSQL 18 monté sur `/var/lib/postgresql` (§4)
- [ ] `pg_dump` de même version majeure que le serveur (§11)
- [ ] `.pgpass` en 0600, copié au démarrage du conteneur (§11)
- [ ] Variables déclarées en tête de crontab : cron ne transmet pas celles du conteneur (§11)
- [ ] Dépôt dans le disque WSL, scripts en LF, CSV intacts (§4)
- [ ] Verrou sur `etl_log.csv`, car des tâches tournent en parallèle (§9)
- [ ] Aucune donnée personnelle dans les journaux, les erreurs et Slack (§13)
- [ ] `LOAD_EXAMPLES=false`, secrets hors du code, ports liés à `127.0.0.1` (§4)

---

## Sources

- Apache Airflow, annonces de versions : <https://airflow.apache.org/announcements/>
- Airflow 3.4.0, `docker-compose.yaml` officiel : <https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml>
- Image Docker PostgreSQL (PGDATA et volume à partir de la 18, scripts d'initialisation) : <https://github.com/docker-library/docs/blob/master/postgres/content.md>
- PostgreSQL 18.7 : <https://www.postgresql.org/docs/18/release-18-7.html>
- Provider Slack d'Airflow, notifier webhook : <https://airflow.apache.org/docs/apache-airflow-providers-slack/stable/notifications/slackwebhook_notifier_howto_guide.html>
- Snowflake, fin des connexions par mot de passe seul : <https://docs.snowflake.com/en/user-guide/security-mfa-rollout>
- Snowflake, authentification par paire de clés : <https://docs.snowflake.com/en/user-guide/key-pair-auth>
- Versions PyPI au 1er décembre 2026 (`pip index versions`) : apache-airflow 3.4.0, dbt-core 1.12.7, dbt-postgres 1.11.0, dbt-snowflake 1.12.5, snowflake-connector-python 5.2.0, psycopg 3.3.9, apache-airflow-providers-postgres 7.1.2, apache-airflow-providers-slack 9.11.1
