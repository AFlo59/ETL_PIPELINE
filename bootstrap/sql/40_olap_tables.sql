-- =============================================================================
-- Base olap : tables raw (miroir de l'OLTP) et ops (exploitation).
-- Exécuté par bootstrap.py dans la base olap ; rejouable (IF NOT EXISTS).
--
-- Les tables raw ont EXACTEMENT les colonnes, les types et l'ordre de l'OLTP :
-- l'ETL 2 les remplit par copie binaire (COPY … FORMAT BINARY), qui l'exige.
-- Pas de clé étrangère : ce sont les tests dbt des sources qui vérifient.
-- Elles existent dès le bootstrap : dbt ne plante jamais sur une table absente,
-- même au lot 1 où raw.ventes reste vide.
-- =============================================================================
SET ROLE engineer;

CREATE TABLE IF NOT EXISTS raw.categories (
    categorie_id     integer      PRIMARY KEY,
    libelle          varchar(100) NOT NULL,
    updated_at       timestamp    NOT NULL,
    date_traitement  timestamptz  NOT NULL,
    _el_loaded_at    timestamptz  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.produits (
    produit_id       integer       PRIMARY KEY,
    libelle          varchar(150)  NOT NULL,
    categorie_id     integer       NOT NULL,
    prix             numeric(10,2) NOT NULL,
    updated_at       timestamp     NOT NULL,
    date_traitement  timestamptz   NOT NULL,
    _el_loaded_at    timestamptz   NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.clients (
    client_id        integer      PRIMARY KEY,
    nom              varchar(100) NOT NULL,
    prenom           varchar(100) NOT NULL,
    email            varchar(254) NOT NULL,
    telephone        varchar(20),
    adresse          varchar(255) NOT NULL,
    ville            varchar(100) NOT NULL,
    code_postal      char(5)      NOT NULL,
    date_naissance   date         NOT NULL,
    updated_at       timestamp    NOT NULL,
    date_traitement  timestamptz  NOT NULL,
    _el_loaded_at    timestamptz  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.ventes (
    vente_id         bigint        PRIMARY KEY,
    date_vente       date          NOT NULL,
    client_id        integer       NOT NULL,
    produit_id       integer       NOT NULL,
    quantite         integer       NOT NULL,
    montant          numeric(12,2) NOT NULL,
    date_traitement  timestamptz   NOT NULL,
    _el_loaded_at    timestamptz   NOT NULL DEFAULT now()
);

-- -----------------------------------------------------------------------------
-- ops : exploitation de la chaîne
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.lots (
    lot         text        PRIMARY KEY,
    arrivee     timestamptz NOT NULL,
    debut       timestamptz NOT NULL,
    fin         timestamptz,
    statut      text        NOT NULL CHECK (statut IN ('en_cours', 'ok', 'erreur')),
    dag_run_id  text
);
COMMENT ON TABLE ops.lots IS 'Registre des lots : chaque lot est traité de bout en bout (ETL 1 puis ETL 2) avant le suivant';
COMMENT ON COLUMN ops.lots.arrivee IS 'Date du fichier témoin _READY : sert au calcul de la fraîcheur';

CREATE TABLE IF NOT EXISTS ops.etl_log (
    date_traitement  timestamptz,
    pipeline         text,
    etape            text,
    fichier_entree   text,
    cible            text,
    heure_debut      timestamptz,
    heure_fin        timestamptz,
    duree_s          numeric(10,3),
    lignes_traitees  integer,
    lignes_rejetees  integer,
    statut           text,
    message          text
);
COMMENT ON TABLE ops.etl_log IS 'Copie de logs_etl/etl_log.csv, rechargée chaque heure par la supervision';

-- Mêmes colonnes, dans le même ordre, que backups/backup_log.csv : la supervision recharge
-- la table par COPY … HEADER MATCH, qui refuse un fichier dont l'en-tête diffère.
-- Une table créée avant l'étape 6 (autres colonnes, toujours vide) est recréée.
DO $$
BEGIN
    IF to_regclass('ops.backup_log') IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
         WHERE table_schema = 'ops' AND table_name = 'backup_log' AND column_name = 'operation') THEN
        DROP TABLE ops.backup_log;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS ops.backup_log (
    horodatage     timestamptz,
    operation      text,           -- sauvegarde, restauration, purge
    type           text,           -- complete, partielle
    fichier        text,
    taille_octets  bigint,
    duree_s        numeric(10,1),
    statut         text,           -- ok, error
    message        text
);
COMMENT ON TABLE ops.backup_log IS 'Copie de backups/backup_log.csv : sauvegardes, tests de restauration, purges';

CREATE TABLE IF NOT EXISTS ops.incidents (
    incident_id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline            text        NOT NULL,
    etape               text        NOT NULL,
    dag_run_id          text,
    alerte_at           timestamptz NOT NULL,
    prise_en_charge_at  timestamptz,
    pris_en_charge_par  text,
    commentaire         text
);
-- Étape 6 : origine de l'alerte et résumé (sans donnée personnelle), ajoutés à une table existante
ALTER TABLE ops.incidents ADD COLUMN IF NOT EXISTS origine text NOT NULL DEFAULT 'tache';
ALTER TABLE ops.incidents ADD COLUMN IF NOT EXISTS resume text;
COMMENT ON TABLE ops.incidents IS 'Alertes (échec d''une tâche, objectif dépassé) et leur prise en charge : délai de réaction';
COMMENT ON COLUMN ops.incidents.origine IS 'tache : échec d''une tâche Airflow ; slo : objectif de service dépassé';

-- Les privilèges par défaut de 30_olap_schemas.sql couvrent les nouvelles tables ;
-- cette ligne rattrape une base dont les tables existaient avant leur mise en place.
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO analyst;

RESET ROLE;
