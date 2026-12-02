# NovaShop : niveaux de service (SLA, SLO, SLI)

Ce document répond au §10 du brief : définitions, indicateurs choisis, cibles, et lecture du tableau de bord. Les chiffres viennent du journal des traitements, du journal des sauvegardes et des bases. Ils sont calculés par des vues SQL (`ops.v_sli`) que lisent à la fois Grafana et la supervision.

## 1. Définitions, avec nos mots

- **SLI** (*Service Level Indicator*, indicateur de niveau de service) : une **mesure** du service, calculée à partir de données. Elle ne juge rien. Exemple : « 97 % des étapes ont réussi sur les 30 derniers jours ».
- **SLO** (*Service Level Objective*, objectif de niveau de service) : la **cible interne** que l'équipe se fixe pour un SLI. Exemple : « au moins 95 % d'étapes réussies sur 30 jours glissants ». L'écart toléré, ici 5 %, est le **budget d'erreur** : tant qu'il n'est pas consommé, on peut se permettre des incidents ; quand il l'est, la fiabilité passe avant les nouveautés.
- **SLA** (*Service Level Agreement*, accord de niveau de service) : l'**engagement** pris envers les utilisateurs du service, ici les analystes et la direction commerciale. Il repose sur des SLO et dit ce qui se passe s'il n'est pas tenu. Il est volontairement **moins exigeant** que les SLO : la différence est la marge qui permet de réagir avant de manquer à l'engagement.

En résumé : le SLI mesure, le SLO fixe le but interne, le SLA promet aux utilisateurs.

## 2. Notre SLA

> **Données disponibles.** Les ventes d'un lot sont consultables dans l'entrepôt au plus tard **4 h** après le dépôt du lot, pour **90 %** des lots du mois.
>
> **Réaction.** Toute panne de la chaîne est signalée automatiquement et **prise en charge sous un jour ouvré**.
>
> **Données protégées.** L'historique des clients et des produits est sauvegardé au moins **toutes les 12 h**, l'entrepôt complet **chaque jour**, et une restauration est testée **chaque semaine**.
>
> **Si l'engagement n'est pas tenu.** Les analystes sont prévenus le jour même ; la correction passe avant toute évolution ; un post-mortem écrit est partagé sous une semaine.

Les SLO ci-dessous sont plus stricts (2 h au lieu de 4 h, 95 % au lieu de 90 %, 4 h ouvrées au lieu d'un jour) : une alerte arrive avant que l'engagement soit menacé.

## 3. Indicateurs et objectifs

| # | Indicateur (SLI) | Calcul et source | Objectif (SLO) | Pourquoi |
|---|---|---|---|---|
| 1 | Fraîcheur des lots | Lots disponibles dans l'entrepôt moins de 2 h après leur dépôt (`_READY`), sur les lots des 30 derniers jours (`ops.lots`). Un lot non terminé depuis plus de 2 h compte comme en retard | ≥ 95 % | C'est ce que voient les analystes |
| 2 | Réussite des étapes | Étapes `ok` / étapes `ok` ou `error`, 30 jours (`ops.etl_log`). Les étapes `skip` (rien à faire) ne comptent pas | ≥ 95 % | Fiabilité de la chaîne |
| 3 | Durée d'un lot | 95e centile de la durée ETL 1 + ETL 2, lots terminés sur 30 jours (`ops.lots`) | ≤ 10 min | Détecte une dérive (volumes, index, verrous) bien avant qu'elle menace la fraîcheur |
| 4 | Lignes rejetées | Lignes rejetées / lignes lues par l'ETL 1, 30 jours (`ops.etl_log`) | ≤ 2 % | Qualité des fichiers reçus (constaté : 0,07 %) |
| 5 | Tests dbt réussis | Tests réussis / exécutés, sources et entrepôt, 30 jours (ligne de synthèse des tests dans `ops.etl_log`) | 100 % | Qualité de l'entrepôt : aucun test ne doit échouer |
| 6 | Réconciliation | Volumes identiques entre la copie de l'OLTP (`raw`) et l'entrepôt : ventes, clients courants, produits courants, catégories (`ops.reconciliation()`) | 100 % | Rien n'est perdu ni dupliqué en route |
| 7 | Alertes prises en charge à temps | Alertes prises en charge en moins de 4 h ouvrées (lundi-vendredi, 9 h-18 h), 30 jours (`ops.incidents`). Une alerte ouverte depuis plus de 4 h ouvrées compte comme en retard | 100 % | Délai de réaction |
| 8 | Sauvegardes réussies | Sauvegardes et tests de restauration `ok` / lancés, 7 jours (`ops.backup_log`) | 100 % | Une sauvegarde ratée est un risque de perte |
| 9 | Dernière sauvegarde complète | Âge de la dernière sauvegarde complète réussie | ≤ 26 h | Une par nuit à 02:30, plus 2 h de marge. Détecte aussi un cron arrêté, que l'indicateur 8 ne voit pas |
| 10 | Dernière sauvegarde de l'historique | Âge de la dernière sauvegarde partielle (`snapshots`) réussie | ≤ 7 h | Toutes les 6 h, plus 1 h de marge |
| 11 | Dernier test de restauration | Âge du dernier test de restauration complète réussi | ≤ 8 jours | Chaque dimanche, plus 1 jour de marge |

Cas particuliers :

- **Rien à mesurer** (aucun lot, aucune alerte sur la période) : l'objectif est considéré comme tenu, sauf pour les indicateurs 9 à 11, où l'absence de sauvegarde est justement le problème.
- **Budget d'erreur consommé**, affiché pour les indicateurs en pourcentage dont la cible laisse un écart : pour la fraîcheur (cible 95 %), une valeur de 97 % consomme 60 % du budget ; au-delà de 100 %, l'objectif n'est plus tenu.
- Les **heures ouvrées** ne retirent pas les jours fériés : c'est plus strict, donc sans risque pour l'engagement.

Les cibles sont des données : table `ops.slo`, remplie par `bootstrap/sql/50_olap_supervision.sql`. Pour en changer une, modifier ce fichier, relancer le bootstrap, et mettre ce document à jour.

## 4. Comment c'est mesuré

```
logs_etl/etl_log.csv ──┐   DAG novashop_supervision_sla, toutes les heures à HH:50
backups/backup_log.csv ┴──▶ ingerer_etl_log, ingerer_backup_log : TRUNCATE + COPY (une transaction)
                            ▼
              ops.etl_log · ops.backup_log · ops.lots · ops.incidents · ops.reconciliation()
                            ▼
                      vues ops.v_sli ──▶ Grafana (compte svc_grafana, lecture seule)
                            ▼
              verifier_slo : mesure horaire dans ops.slo_historique
                             objectif qui passe au rouge ──▶ incident + alerte Slack
```

- **Supervision** : le DAG `novashop_supervision_sla` tourne à HH:50, après l'ETL 1 (HH:00) et les sauvegardes (HH:30, HH:45). Il est actif dès le démarrage de la stack.
- **Une alerte par passage au rouge** : un objectif qui reste rouge n'alerte pas à chaque heure. Le retour au vert est visible dans le log de la tâche et dans l'historique.
- **Incidents** : chaque alerte ouvre une ligne dans `ops.incidents` : échec d'une tâche (`origine = tache`) ou objectif non tenu (`origine = slo`). Le message Slack donne son numéro.
- **Prise en charge** : la personne qui prend l'alerte déclenche le DAG `novashop_acquitter_incident`, depuis l'interface Airflow (formulaire) ou en ligne de commande :

  ```bash
  python scripts/lancer_dag.py novashop_acquitter_incident -p incident_id=3 -p par=alice
  ```

  Le délai entre l'alerte et cette prise en charge, en heures ouvrées, alimente l'indicateur 7.

## 5. Lire le tableau de bord

Grafana : <http://localhost:3000/d/novashop-sla>, compte `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` du fichier `.env`. Le tableau s'ouvre aussi par défaut sur la page d'accueil.

| Zone | Ce qu'elle montre | Quoi faire |
|---|---|---|
| 11 tuiles | Un indicateur chacune, avec sa cible dans le titre. Vert : objectif tenu ; rouge : non tenu. « rien à mesurer » : aucune donnée sur la période ; « aucune » en rouge : aucune sauvegarde trouvée | Une tuile rouge a ouvert un incident : le prendre en charge |
| Tuile « Alertes en attente » | Incidents pas encore pris en charge | Orange dès 1 : acquitter avec `novashop_acquitter_incident` |
| Tableau des indicateurs | Valeur, cible, état, budget d'erreur consommé, détail lisible (ex. « 2 lot(s) à temps sur 2 ») | Au-dessus de 50 % de budget consommé : surveiller ; au-dessus de 100 % : l'objectif est manqué |
| Lots | Durée de traitement et délai de mise à disposition de chaque lot | Une durée qui grimpe annonce un problème de performance |
| Rejets par fichier | Lignes rejetées par lot et par fichier | Un pic : regarder `rejects/<lot>/` et prévenir l'émetteur des fichiers |
| Évolution | Indicateurs en pourcentage, mesure horaire | Tendance sur 30 jours |
| Alertes, erreurs, sauvegardes | 20 dernières alertes avec leur délai, dernières étapes en erreur, 15 dernières opérations de sauvegarde | Point de départ du diagnostic, avant les logs d'Airflow |

Les mêmes chiffres en ligne de commande :

```bash
docker compose run --rm airflow-cli python -m novashop.supervision
```

## 6. Limites connues

- Les journaux sont rechargés **toutes les heures** : entre deux passages, Grafana montre l'état du dernier rechargement. `python scripts/lancer_dag.py novashop_supervision_sla` force un passage.
- Si Airflow est arrêté, la supervision l'est aussi : aucune alerte ne part. En production, une sonde externe (ping de santé de l'API Airflow) compléterait le dispositif.
- Les sauvegardes restent sur le même disque que les bases (voir README, règle 3-2-1) : l'indicateur 8 dit qu'elles ont réussi, pas qu'elles survivraient à la perte du poste.
- Le journal `etl_log.csv` archivé par `vider_donnees.py` n'est plus pris en compte : les indicateurs repartent de zéro après une remise à zéro des données.
