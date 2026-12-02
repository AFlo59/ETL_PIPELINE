-- =============================================================================
-- Base olap : schémas et droits. Exécuté par bootstrap.py dans la base olap.
--
--   schéma     contenu                                             accès
--   raw        copie conforme de l'OLTP (écrite par l'ETL 2)       engineer
--   snapshots  historique SCD2 (dbt snapshot), irremplaçable       engineer
--   staging    vues de mise en forme (dbt)                         engineer
--   marts      dimensions et faits (dbt)                           engineer + analyst (lecture)
--   ops        exploitation : lots, journal, sauvegardes, SLI      engineer + analyst (lecture)
--
-- L'analyst n'a accès ni à raw, ni à snapshots, ni à staging : ces schémas
-- contiennent les données personnelles complètes et leur historique.
-- =============================================================================
SET ROLE engineer;   -- tous les objets appartiennent au groupe engineer

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS ops;

COMMENT ON SCHEMA raw       IS 'Copie conforme de oltp.public, rechargée à chaque lot par l''ETL 2';
COMMENT ON SCHEMA snapshots IS 'Historique SCD2 (dbt snapshot) : n''existe nulle part ailleurs, sauvegardé toutes les 6 h';
COMMENT ON SCHEMA staging   IS 'Vues dbt de mise en forme des sources';
COMMENT ON SCHEMA marts     IS 'Schéma en flocon exposé aux analystes : dimensions et faits';
COMMENT ON SCHEMA ops       IS 'Exploitation : registre des lots, journaux, sauvegardes, indicateurs de service';

GRANT USAGE ON SCHEMA marts, ops TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA marts, ops TO analyst;
-- Tables créées plus tard par engineer (dbt, ETL) : lisibles par analyst sans action manuelle
ALTER DEFAULT PRIVILEGES IN SCHEMA marts, ops GRANT SELECT ON TABLES TO analyst;

RESET ROLE;

-- Le schéma public ne sert pas dans olap : personne n'y crée quoi que ce soit
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
