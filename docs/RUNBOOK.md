# NovaShop : runbook d'exploitation

Les gestes de l'exploitation courante et de l'incident, dans l'ordre où on les fait. Commandes à taper depuis la racine du dépôt, dans PowerShell (sous WSL ou Linux : `python3`, ou les raccourcis `make`). Le détail de chaque vérification est dans le guide (`docs/Guide_NovaShop.pdf`, section 7).

| Où regarder | Adresse ou commande |
|---|---|
| Airflow (DAG, tâches, logs) | <http://localhost:8080> · `admin` / `_AIRFLOW_WWW_USER_PASSWORD` du `.env` |
| Grafana (indicateurs, alertes ouvertes, erreurs, sauvegardes) | <http://localhost:3000/d/novashop-sla> · `admin` / `GRAFANA_ADMIN_PASSWORD` |
| État des services | `docker compose ps` |
| Journal des traitements | `logs_etl/etl_log.csv` |
| Journal des sauvegardes | `backups/backup_log.csv` |
| Indicateurs dans le terminal | `docker compose run --rm airflow-cli python -m novashop.supervision` |

## 1. Démarrer, arrêter, mettre à jour

```bash
docker compose up -d --wait                  # démarrer (ou appliquer un .env modifié) : 8 services healthy
docker compose down                          # arrêter ; les données sont conservées
python scripts/init_env.py                   # après une mise à jour du dépôt : ajoute les nouvelles clés du .env
docker compose build                         # après une modification d'une image (docker/)
docker compose run --rm airflow-cli python bootstrap/bootstrap.py   # après une modification de bootstrap/sql/
```

Planifications actives dès le démarrage : supervision (HH:50), sauvegardes (02:30, toutes les 6 h à HH:45, restaurations le dimanche à 03:30 et 03:45, purge à 04:15), maintenance (dimanche 05:20). L'ETL 1 (HH:00) est créé en pause : l'activer dans l'interface une fois la mise en place validée.

Après une nuit poste éteint, cron n'a pas tourné : lancer les deux sauvegardes à la main (§ 4), puis la supervision.

## 2. Passer ou retraiter un lot

```bash
python scripts/arrive.py lot3                                        # dépose le lot (copie, puis témoin _READY)
python scripts/lancer_dag.py novashop_etl1_csv_oltp                  # plus ancien lot prêt : ETL 1 puis ETL 2
python scripts/lancer_dag.py novashop_etl1_csv_oltp --lot lot3       # retraiter un lot précis
```

Un lot en erreur bloque les suivants (voulu : l'historique doit suivre l'ordre des lots). Corriger, puis relancer avec `--lot`. Pour abandonner un lot : supprimer `sources/<lot>/`, puis sa ligne de `ops.lots` (`DELETE FROM ops.lots WHERE lot = '<lot>'` dans la base `olap`).

## 3. Réagir à une alerte

1. **Lire l'alerte** (Slack, ou log de la tâche) : pipeline, étape, erreur, **numéro d'incident**.
2. **La prendre en charge** dans les 4 heures ouvrées (objectif de service) :

   ```bash
   python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=12 -p par=alice -p "commentaire=fichier clients mal formé, renvoi demandé"
   ```

3. **Diagnostiquer** selon l'étape :

   | Étape ou indicateur en cause | Cause probable | Action |
   |---|---|---|
   | `valider_fichiers` | Fichier mal formé : colonne manquante, encodage | Demander un fichier corrigé ; le déposer, puis relancer avec `--lot` |
   | `charger_*` | Base injoignable, contrainte violée (le message donne la contrainte) | `docker compose ps` ; lire le log de la tâche |
   | `copier_*`, `dbt_*` (ETL 2) | Test dbt en échec (le message nomme le test), base injoignable | `python -m novashop.etl2.dbt_runner test --select <test>` ; corriger la source, relancer le lot |
   | `ingerer_*`, `verifier_slo` | Journal illisible (en-tête modifié), base injoignable | Lire le log de la tâche ; relancer la supervision |
   | Indicateurs 9 à 11 (sauvegardes) | Conteneur `backup` arrêté, poste éteint la nuit, mot de passe changé | `docker compose ps backup` ; `docker compose logs backup` ; sauvegarde à la main (§ 4) |
   | Fraîcheur, durée d'un lot | Lot bloqué en erreur, ou ETL 1 en pause | Interface Airflow ; table `ops.lots` |
   | Réconciliation | ETL 2 interrompu entre la copie et dbt | Relancer l'ETL 2 : `python scripts/lancer_dag.py novashop_etl2_oltp_olap` |

4. **Vérifier** : la tâche relancée réussit ; après le passage suivant de la supervision (`python scripts/lancer_dag.py novashop_supervision_sla`), la tuile redevient verte.
5. **Si l'engagement (SLA) est manqué** : prévenir les analystes le jour même ; post-mortem écrit sous une semaine (chronologie, cause, correction, prévention).

## 4. Sauvegardes

```bash
docker compose exec backup bash /opt/backup/sauvegarde.sh complete        # ou partielle
docker compose exec backup bash /opt/backup/test_restauration.sh          # prouve que la dernière se restaure
Get-ChildItem backups\full, backups\partial
```

**Copie hors du poste (règle 3-2-1)** : les sauvegardes sont sur le même disque que les bases. Les copier chaque semaine sur un autre support, par exemple `robocopy backups E:\sauvegardes_novashop /MIR /XD logs`. Elles contiennent des données personnelles : support chiffré, accès restreint.

## 5. Restaurer après un incident

### Entrepôt (base `olap`) perdu ou corrompu

```bash
python scripts/restaurer_entrepot.py          # dernière complète + dernière partielle plus récente ; demande confirmation
```

Le script :

1. vérifie les empreintes SHA-256 ;
2. arrête le scheduler, le triggerer, Grafana et les sauvegardes ;
3. restaure la complète dans une base neuve, puis la partielle par-dessus ;
4. contrôle les volumes ;
5. échange les bases : l'ancienne devient `olap_avant_restauration_<date>`, **conservée** ;
6. relance le bootstrap (droits) et les services ;
7. relance l'ETL 2, qui recalcule l'entrepôt à partir de la production.

Perte maximale : les versions d'historique créées depuis la dernière sauvegarde partielle (6 h au plus). Les ventes et l'état courant des clients reviennent de la production. Vérifier ensuite (`python -m novashop.verification`, supervision, Grafana), puis supprimer l'ancienne base avec la commande affichée à la fin.

### Production (base `oltp`) perdue

La production n'est pas sauvegardée : elle se reconstruit à partir des lots, car chaque lot contient l'état complet de chaque fichier.

```bash
docker compose run --rm airflow-cli python bootstrap/bootstrap.py      # recrée les tables si la base a disparu
python scripts/lancer_dag.py novashop_etl1_csv_oltp --lot lot2         # le DERNIER lot traité
```

Ne recharger que le **dernier** lot. Rejouer les lots plus anciens ferait croire au snapshot que les clients reviennent à d'anciennes valeurs : il créerait de fausses versions. Le registre des effacements RGPD (`public.rgpd_effacements`) est dans cette base : s'il est perdu, le reconstituer à partir des demandes traitées **avant** de recharger le lot.

## 6. Comptes et secrets

| Besoin | Geste |
|---|---|
| Ajouter un membre | Ajouter son prénom à `ENGINEERS` ou `ANALYSTS` dans `.env`, puis le bootstrap. Son mot de passe initial est dans `secrets/mots_de_passe_initiaux.txt` : le lui transmettre, puis supprimer le fichier. Il le change avec `\password` |
| Retirer un membre | `docker compose exec postgres-data psql -U postgres -c "DROP ROLE eng_bob"`, puis retirer son prénom du `.env`. Les objets appartiennent au rôle de groupe : rien à réattribuer |
| Changer un mot de passe de service | `python scripts/changer_mot_de_passe.py svc_airflow`, puis le bootstrap, puis `docker compose up -d --wait` |
| Changer le mot de passe admin de Grafana | `docker compose exec grafana grafana cli admin reset-admin-password <nouveau>` |
| Revoir les droits | `docker compose run --rm airflow-cli python bootstrap/verifier_droits.py` ; liste des membres : `\du` dans `psql` |

## 7. Demandes RGPD

Procédures complètes dans [RGPD.md](RGPD.md).

```bash
docker compose run --rm airflow-cli python -m novashop.rgpd exporter 42                             # droit d'accès
docker compose run --rm airflow-cli python -m novashop.rgpd anonymiser 42 --reference DEM-2026-001   # effacement
docker compose run --rm airflow-cli python -m novashop.rgpd controler 42                            # 0 partout
```

Répondre à la personne sous un mois. Pour un effacement, préciser que les sauvegardes déjà faites expirent sous 14 jours, et transmettre la demande au système source de NovaShop.

## 8. Tâches périodiques

| Fréquence | Tâche | Commande ou geste |
|---|---|---|
| Chaque semaine (automatique) | Maintenance : conservation RGPD, `VACUUM`, rétention, documentation dbt, capacité | DAG `novashop_maintenance`, dimanche 05:20 ; à la main : `python scripts/lancer_dag.py novashop_maintenance` |
| Chaque semaine | Copie des sauvegardes hors du poste | § 4 |
| Chaque semaine | Coup d'œil au tableau de bord : tuiles rouges, alertes en attente, capacité | Grafana |
| Chaque mois | Purge des métadonnées d'Airflow de plus de 90 jours | `docker compose exec airflow-apiserver airflow db clean --clean-before-timestamp 2026-09-01 --skip-archive --yes` (d'abord avec `--dry-run`) |
| Chaque mois | Correctifs des images (Airflow 3.4.x, PostgreSQL 18.x, Grafana 13.x) | Changer l'étiquette dans `docker-compose.yml` ou `docker/`, `docker compose build`, `up`, puis les tests et `scripts/e2e.py` |
| Chaque mois | Revue des comptes et des droits | § 6 |
| Chaque trimestre | Restauration complète sur un poste de secours | `scripts/restaurer_entrepot.py`, chronométrée (temps de reprise réel) |
