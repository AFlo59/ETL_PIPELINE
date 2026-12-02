-- =============================================================================
-- Base oltp : tables de production (brief §3).
-- Exécuté par bootstrap.py dans la base oltp ; rejouable (IF NOT EXISTS).
-- Les contraintes sont un filet de sécurité : l'ETL 1 rejette les lignes invalides
-- AVANT le chargement, sinon une seule ligne ferait échouer tout le fichier
-- (un fichier = une transaction).
-- =============================================================================
SET ROLE engineer;   -- tous les objets appartiennent au groupe engineer

CREATE TABLE IF NOT EXISTS public.categories (
    categorie_id     integer      PRIMARY KEY,
    libelle          varchar(100) NOT NULL CHECK (btrim(libelle) <> ''),
    updated_at       timestamp    NOT NULL,
    date_traitement  timestamptz  NOT NULL
);

CREATE TABLE IF NOT EXISTS public.produits (
    produit_id       integer       PRIMARY KEY,
    libelle          varchar(150)  NOT NULL CHECK (btrim(libelle) <> ''),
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
    telephone        varchar(20),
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

-- Dictionnaire de données
COMMENT ON TABLE public.categories IS 'Catégories de produits (source : categories.csv)';
COMMENT ON TABLE public.produits   IS 'Catalogue des produits (source : produits.csv)';
COMMENT ON TABLE public.clients    IS 'Clients : données personnelles (source : clients.csv)';
COMMENT ON TABLE public.ventes     IS 'Ventes, insertion seule (source : ventes.csv, à partir du lot 2)';
COMMENT ON COLUMN public.clients.code_postal     IS 'Texte de 5 chiffres : un entier perdrait le 0 initial (06000)';
COMMENT ON COLUMN public.clients.telephone       IS 'NULL quand la source est vide (la ligne n''est pas rejetée)';
COMMENT ON COLUMN public.clients.updated_at      IS 'Dernière modification dans la source, conservée telle quelle';
COMMENT ON COLUMN public.clients.date_traitement IS 'Instant du traitement, donc du lot, qui a écrit la ligne en dernier';

RESET ROLE;
