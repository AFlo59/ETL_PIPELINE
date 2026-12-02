-- =============================================================================
-- Base olap, schéma ops : suivi de la capacité, alimenté chaque semaine par le DAG
-- novashop_maintenance. Exécuté par bootstrap.py ; rejouable.
-- =============================================================================
SET ROLE engineer;

CREATE TABLE IF NOT EXISTS ops.capacite (
    mesure_at      timestamptz NOT NULL,
    objet          text        NOT NULL,     -- base oltp, base olap, backups/, rejects/, logs_etl/
    taille_octets  bigint      NOT NULL,
    PRIMARY KEY (mesure_at, objet)
);
COMMENT ON TABLE ops.capacite IS 'Taille des bases et des dossiers de travail, mesurée chaque semaine (maintenance)';

DROP VIEW IF EXISTS ops.v_capacite;
CREATE VIEW ops.v_capacite AS
WITH mesures AS (
    SELECT objet, mesure_at, taille_octets,
           row_number() OVER (PARTITION BY objet ORDER BY mesure_at DESC) AS rang
      FROM ops.capacite
)
SELECT d.objet, d.mesure_at AS derniere_mesure,
       round(d.taille_octets / 1048576.0, 1)                         AS taille_mo,
       round((d.taille_octets - p.taille_octets) / 1048576.0, 1)     AS evolution_mo,
       p.mesure_at                                                   AS mesure_precedente
  FROM mesures d
  LEFT JOIN mesures p ON p.objet = d.objet AND p.rang = 2
 WHERE d.rang = 1;
COMMENT ON VIEW ops.v_capacite IS 'Dernière taille mesurée de chaque objet et évolution depuis la mesure précédente';

GRANT SELECT ON ALL TABLES IN SCHEMA ops TO analyst;

RESET ROLE;
