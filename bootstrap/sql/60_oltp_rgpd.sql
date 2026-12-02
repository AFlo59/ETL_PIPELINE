-- =============================================================================
-- Base oltp : registre des effacements RGPD. Exécuté par bootstrap.py ; rejouable.
--
-- Un client anonymisé (droit à l'effacement, ou fin de la durée de conservation) est inscrit
-- ici. L'ETL 1 lit ce registre à chaque chargement des clients : si un lot renvoie encore son
-- identité, elle est anonymisée avant d'entrer dans l'OLTP, donc jamais recopiée dans
-- l'entrepôt ni dans son historique. Le client_id est conservé : les ventes restent rattachées
-- et les statistiques restent justes.
-- =============================================================================
SET ROLE engineer;

CREATE TABLE IF NOT EXISTS public.rgpd_effacements (
    client_id      integer     PRIMARY KEY,
    motif          text        NOT NULL CHECK (motif IN ('demande', 'conservation')),
    reference      text        NOT NULL,           -- n° de la demande, ou règle de conservation appliquée
    effacement_at  timestamptz NOT NULL DEFAULT now(),
    detail         text                            -- lignes anonymisées, par emplacement
);
COMMENT ON TABLE public.rgpd_effacements IS
    'Registre des clients anonymisés (RGPD) : l''ETL 1 anonymise leur identité si un lot la renvoie';

RESET ROLE;
