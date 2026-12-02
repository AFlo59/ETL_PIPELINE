# NovaShop : données personnelles (RGPD)

Ce document tient lieu de fiche du registre des traitements pour la chaîne de données NovaShop, et décrit les procédures d'accès, d'effacement et de conservation. Les données livrées avec le brief sont **fictives** (adresses `example.com`) : c'est ce qui permet de les versionner dans le dépôt. De vraies données ne le seraient jamais.

## 1. Fiche du registre

| Rubrique | Contenu |
|---|---|
| Traitement | Chaîne de données NovaShop : chargement des fichiers clients, produits et ventes, entrepôt d'analyse |
| Responsable | NovaShop ; l'équipe data opère la chaîne |
| Finalité | Pilotage commercial : suivi des ventes, analyses par client, produit, catégorie et période |
| Base légale | Intérêt légitime (gestion et analyse de l'activité commerciale) |
| Personnes concernées | Clients de NovaShop |
| Données | Identité (nom, prénom), coordonnées (e-mail, téléphone, adresse, ville, code postal), date de naissance, historique d'achats |
| Destinataires | Engineers (toutes les données) ; analysts (entrepôt sans téléphone ni date de naissance) ; Grafana (indicateurs agrégés seulement) |
| Transferts hors UE | Aucun : tout tourne sur le poste ou le serveur de l'équipe |
| Durées de conservation | Voir le § 4 |
| Sécurité | Voir le § 5 |

## 2. Où se trouvent les données personnelles

| Emplacement | Contenu | Qui y accède |
|---|---|---|
| `data/`, `sources/` | Fichiers CSV livrés : identité complète | Engineers (poste) |
| `oltp.public.clients` | Base de production : identité complète | Rôle engineer |
| `olap.raw.clients` | Copie de la production | Rôle engineer |
| `olap.snapshots.snap_clients` | **Historique** : toutes les versions (anciennes adresses comprises) | Rôle engineer |
| `olap.marts.dim_client` | Entrepôt : nom, prénom, e-mail, adresse, ville, code postal. **Ni téléphone, ni date de naissance** (minimisation) | Rôles engineer et analyst |
| `rejects/` | Lignes rejetées par l'ETL 1, avec leurs valeurs d'origine | Engineers (poste) |
| `backups/` | Sauvegardes de l'entrepôt (fichiers en 0600) | Engineers (poste) |
| `exports_rgpd/` | Exports faits pour une demande d'accès, le temps de les transmettre | Engineers (poste) |

Le journal `etl_log.csv`, les messages d'erreur et les alertes ne contiennent **aucune** donnée personnelle : seulement des noms de fichiers, de tables, des compteurs et des codes d'erreur. Les erreurs PostgreSQL sont réduites à leur code et à leur contrainte, sans le `DETAIL` qui citerait les valeurs.

## 3. Droits des personnes

### Droit d'accès

```bash
docker compose run --rm airflow-cli python -m novashop.rgpd exporter 42
```

Le fichier `exports_rgpd/client_42_<horodatage>.json` rassemble tout ce que la chaîne détient sur le client 42 : la fiche de production, ses achats, **toutes les versions** de l'historique (avec leurs dates de validité), les lignes rejetées qui le concernent, et son éventuel effacement. Le transmettre à la personne par un canal sûr, puis le supprimer. Le dossier `exports_rgpd/` n'est jamais versionné.

### Droit à l'effacement

```bash
docker compose run --rm airflow-cli python -m novashop.rgpd anonymiser 42 --reference DEM-2026-001
docker compose run --rm airflow-cli python -m novashop.rgpd controler 42      # 0 partout attendu
```

L'identité du client est remplacée par des valeurs neutres (`ANONYME`, `anonyme-42@anonyme.invalid`, code postal `00000`…) **partout où elle est copiée** :

1. `raw.clients`, **toutes les versions** de `snapshots.snap_clients`, et `marts.dim_client`. Sans cela, l'historique garderait l'ancienne identité ;
2. `oltp.public.clients` ;
3. les lignes de `rejects/` qui le concernent, retirées des fichiers.

Le client est ensuite inscrit dans le registre `oltp.public.rgpd_effacements`, avec la référence de la demande et le détail des lignes anonymisées. **L'ETL 1 lit ce registre à chaque chargement des clients** : si un lot renvoie encore l'identité de ce client, elle est anonymisée avant d'entrer dans la base. Le journal indique alors « 1 client(s) effacé(s) anonymisé(s) (RGPD) ». L'identité ne revient donc ni dans la production, ni dans l'entrepôt, et le snapshot ne crée aucune nouvelle version.

Ce qui est conservé, et pourquoi :

- **le `client_id` et ses ventes** : elles ne permettent plus d'identifier la personne, et les chiffres de vente restent justes ;
- **les sauvegardes** déjà faites : elles expirent d'elles-mêmes, en 14 jours au plus. Il faut le dire dans la réponse à la personne ;
- **les fichiers livrés** (`data/`, `sources/`) : c'est au système source de NovaShop d'effacer la personne. La demande doit lui être transmise.

L'opération est rejouable : si elle s'interrompt, la relancer la termine. Commandes associées : `python -m novashop.rgpd registre` liste les clients anonymisés.

### Droits de rectification et d'opposition

La rectification se fait dans le système source : le lot suivant apporte la nouvelle valeur, et l'historique garde la trace de la version corrigée. L'opposition au traitement se traite comme un effacement.

## 4. Durées de conservation

| Donnée | Durée | Mise en œuvre |
|---|---|---|
| Clients sans achat ni mise à jour | 3 ans, puis anonymisation | Tâche `conservation_rgpd` du DAG `novashop_maintenance`, chaque dimanche (référentiel CNIL sur la gestion commerciale) |
| Lignes rejetées (`rejects/`) | 30 jours | Tâche `purger_rejets`, même DAG |
| Sauvegardes complètes / partielles | 14 jours / 7 jours | Purge du conteneur `backup`, chaque nuit à 04:15 |
| Journal des traitements | 1 an en ligne, puis archives annuelles | Tâche `archiver_journal` (`logs_etl/archives/etl_log_<année>.csv`) |
| Exports d'accès | Le temps de la transmission | Suppression à la main après envoi |

Sur les données du brief (activité de 2024 à 2025), aucun client n'atteint encore les 3 ans d'inactivité.

## 5. Sécurité

- **Accès par rôles** : l'analyst ne peut pas se connecter à la production, ni lire `raw`, `snapshots` ou `staging`. Grafana lit l'entrepôt en lecture seule et n'affiche que des agrégats. Les comptes sont nominatifs : le nom de la personne reste tracé.
- **Secrets** : `.env` et `secrets/` hors de git ; mot de passe des sauvegardes dans le seul `.pgpass` (0600) ; aucun secret dans le code ni dans les journaux.
- **Réseau** : ports publiés sur `127.0.0.1` seulement ; authentification SCRAM.
- **Fichiers** : sauvegardes en 0600, avec empreinte SHA-256 ; dossiers `backups/`, `rejects/` et `exports_rgpd/` hors de git.
- **Améliorations possibles** : chiffrer les sauvegardes (`age` ou `gpg`) et les copier hors du poste ; pseudonymiser le `client_id` dans l'entrepôt.
