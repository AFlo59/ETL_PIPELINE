# NovaShop : décisions structurantes

Une fiche par choix qui engage la suite du projet : le contexte, la décision, ce qu'elle implique. Le raisonnement complet est dans [PLAN_ARCHITECTURE.md](PLAN_ARCHITECTURE.md) ; les écarts constatés pendant l'implémentation y sont notés à la fin de chaque section (« Ajustements faits à l'implémentation »).

## D1. Deux bases PostgreSQL 18, pas Snowflake

- **Contexte** : le brief impose deux bases PostgreSQL. Les livrables d'accès (rôles, privilège `CONNECT`) et de sauvegarde (`pg_dump`, `.pgpass`, cron) n'ont pas d'équivalent direct sur Snowflake.
- **Décision** : `oltp` et `olap` sur une même instance PostgreSQL 18. Snowflake reste un bonus possible, comme deuxième cible du même projet dbt.
- **Conséquences** : coût nul, tout tourne en local. Les rôles `engineer` et `analyst` sont communs aux deux bases ; l'interdiction faite à l'analyst de se connecter à l'OLTP passe par `CONNECT`. En production réelle, on séparerait les serveurs : seule la chaîne de connexion changerait.

## D2. Airflow 3.4 en `LocalExecutor`, dans Docker

- **Contexte** : une poignée de DAG, une seule machine ; Airflow 2.x n'est plus maintenu.
- **Décision** : Airflow 3.4.0, image du projet (providers, pandas, psycopg 3, dbt dans un environnement virtuel séparé), `LocalExecutor`, base de métadonnées à part.
- **Conséquences** : ni Redis ni Celery. Une remise à zéro des données métier ne touche pas à l'historique d'Airflow.

## D3. Python déplace, dbt transforme

- **Contexte** : dbt n'exécute du SQL que dans une base ; il ne sait ni appliquer des règles de rejet à un CSV, ni lire l'OLTP pour écrire dans l'OLAP.
- **Décision** : CSV → OLTP et OLTP → `olap.raw` en Python (pandas + psycopg, `COPY`) ; `raw` → snapshots → staging → marts en dbt.
- **Conséquences** : les règles du brief sont testées en Python, l'entrepôt en SQL versionné, avec ses tests et son lignage.

## D4. Un lot à la fois, de bout en bout

- **Contexte** : l'historique n'est juste que si l'entrepôt photographie la production après chaque lot. Charger les lots 1 et 2 puis lancer dbt une seule fois donne 550 versions de clients au lieu de 595.
- **Décision** : l'ETL 1 traite un lot, déclenche l'ETL 2 et attend sa fin avant de clôturer le lot (`ops.lots`). Un lot en erreur bloque les suivants, puis est repris.
- **Conséquences** : environ une minute par lot ; ordre des lots garanti.

## D5. Chargement rejouable : upsert conditionnel, ventes en insertion seule

- **Contexte** : un lot contient l'état complet de chaque fichier, et un lot peut être relancé.
- **Décision** : une ligne n'est réécrite que si une de ses valeurs change ; les ventes déjà présentes sont ignorées ; `date_traitement` n'est réécrite qu'avec la ligne.
- **Conséquences** : relancer un lot ne change rien (0 insertion, 0 mise à jour), et le snapshot ne crée aucune fausse version.

## D6. Historique par `dbt snapshot`, stratégie `check`

- **Contexte** : le brief demande de garder l'ancienne valeur quand un client déménage ou qu'un produit change de catégorie.
- **Décision** : snapshots `check` sur les seules colonnes métier ; version courante datée du 31/12/9999 ; dimensions de type 2 pour les clients et les produits, de type 1 pour les catégories ; clés de substitution stables (`dbt_scd_id`) ; une vente est rattachée à la version courante au moment de son chargement.
- **Conséquences** : 595 versions de clients et 95 de produits après le lot 2. Les snapshots n'existent nulle part ailleurs : ils sont sauvegardés plus souvent que le reste.

## D7. Tests des sources avant le snapshot

- **Contexte** : une donnée douteuse entrée dans l'historique y reste.
- **Décision** : l'ETL 2 enchaîne tests des sources → snapshot → modèles → tests de l'entrepôt, et s'arrête à la première phase en échec.
- **Conséquences** : un défaut de source n'atteint jamais l'historique ; un défaut détecté après les modèles est signalé, mais déjà présent dans les marts (d'où les règles appliquées dès l'ETL 1).

## D8. Sauvegardes : conteneur cron + `pg_dump` 18, deux fréquences

- **Contexte** : le brief demande `pg_dump`, un mot de passe dans le seul `.pgpass`, cron, deux fréquences et une restauration vérifiée.
- **Décision** : complète chaque nuit (14 jours), partielle du schéma `snapshots` toutes les 6 h (7 jours), test de restauration réel chaque semaine dans une base jetable ; comptes `svc_backup` (lecture seule) et `svc_restore` (sans accès à l'entrepôt).
- **Conséquences** : perte maximale de 6 h d'historique, 24 h pour le reste (reconstructible). Les fichiers restent sur le même disque : la règle 3-2-1 demande une copie ailleurs.

## D9. Les indicateurs de service sont des vues SQL

- **Contexte** : Grafana, la supervision et la ligne de commande doivent donner les mêmes chiffres.
- **Décision** : journaux rechargés chaque heure dans `ops` ; une vue `ops.v_sli` calcule les 11 indicateurs ; les cibles sont des données (`ops.slo`) versionnées avec le bootstrap ; une alerte seulement quand un objectif passe au rouge ; incidents et prise en charge dans `ops.incidents`.
- **Conséquences** : un seul calcul, testable en SQL. Aucune vue ne dépend d'une table de dbt, que dbt recrée à chaque passage.

## D10. Grafana provisionné par fichiers, en lecture seule

- **Contexte** : un tableau de bord construit à la main dans l'interface n'est ni reproductible ni versionné.
- **Décision** : source de données et tableau de bord dans `docker/grafana/`, non modifiables depuis l'interface ; compte `svc_grafana` (analyst, transactions en lecture seule, requêtes limitées à 30 s) ; aucune donnée envoyée à l'extérieur.
- **Conséquences** : le tableau est identique sur chaque poste ; le modifier passe par le dépôt.

## D11. Effacer, c'est anonymiser partout, et s'en souvenir

- **Contexte** : l'identité d'un client est copiée dans la production, `raw`, l'historique, la dimension et les rejets ; le lot suivant la renvoie.
- **Décision** : anonymisation (pas suppression) à tous ces endroits, `client_id` et ventes conservés ; registre `rgpd_effacements` lu par l'ETL 1 ; conservation de 3 ans sans activité appliquée chaque semaine.
- **Conséquences** : les statistiques restent justes ; aucune identité ne revient par un lot. Les sauvegardes expirent en 14 jours au plus.

## D12. Secrets hors du code, comptes au moindre privilège

- **Contexte** : plusieurs services et personnes accèdent aux bases.
- **Décision** : `.env` généré par `init_env.py` et jamais versionné ; un compte de service par usage ; comptes nominatifs `eng_…` et `ana_…` ; aucun superutilisateur hors bootstrap ; ports publiés sur `127.0.0.1` ; mots de passe masqués dans les journaux et les erreurs.
- **Conséquences** : un mot de passe se change dans `.env`, puis bootstrap et redémarrage (`changer_mot_de_passe.py`).

## D13. Tout se vérifie par une commande

- **Contexte** : la conformité au brief doit pouvoir se prouver à tout moment, sur n'importe quel poste.
- **Décision** : tests unitaires et d'intégration dans le conteneur ; tests dbt à chaque lot ; `scripts/e2e.py` rejoue tout depuis des bases vides et compare aux volumes du brief, sauvegardes, supervision, RGPD et maintenance compris.
- **Conséquences** : une régression se voit en une commande de 6 minutes.
