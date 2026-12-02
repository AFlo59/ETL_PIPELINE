-- =============================================================================
-- Base olap, schéma ops : indicateurs de service (SLI), objectifs (SLO), incidents.
-- Exécuté par bootstrap.py dans la base olap ; rejouable.
--
--   ops.slo             objectifs : un par indicateur, avec sa cible (versionnés ici)
--   ops.v_sli           valeur actuelle de chaque indicateur face à sa cible (Grafana, supervision)
--   ops.slo_historique  une mesure par heure et par indicateur (écrite par la supervision)
--   ops.v_*             vues lues par le tableau de bord Grafana (compte svc_grafana, rôle analyst)
--
-- Les vues ne dépendent d'aucune table construite par dbt : dbt et vider_donnees.py suppriment
-- ces tables avec CASCADE, ce qui emporterait les vues. Les volumes de l'entrepôt passent donc
-- par la fonction ops.reconciliation(), dont le SQL n'est résolu qu'à l'exécution.
-- =============================================================================
SET ROLE engineer;

-- Les vues sont recréées à chaque passage (CREATE OR REPLACE ne sait pas retirer une colonne)
DROP VIEW IF EXISTS ops.v_sli, ops.v_sli_mesures, ops.v_slo_historique, ops.v_lots, ops.v_incidents,
                    ops.v_rejets_par_fichier, ops.v_dernieres_erreurs, ops.v_sauvegardes CASCADE;

-- -----------------------------------------------------------------------------
-- Objectifs de service : la cible de chaque indicateur (voir docs/SLA.md)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.slo (
    code              text    PRIMARY KEY,
    ordre             integer NOT NULL,
    indicateur        text    NOT NULL,
    unite             text    NOT NULL,
    sens              text    NOT NULL CHECK (sens IN ('>=', '<=')),
    cible             numeric NOT NULL,
    fenetre           text    NOT NULL,
    calcul            text    NOT NULL,
    vert_sans_donnee  boolean NOT NULL      -- rien à mesurer (aucun lot, aucune alerte) : objectif tenu ?
);
COMMENT ON TABLE ops.slo IS 'Objectifs de service (SLO) : cible de chaque indicateur ; définis dans bootstrap/sql/50_olap_supervision.sql';

INSERT INTO ops.slo (code, ordre, indicateur, unite, sens, cible, fenetre, calcul, vert_sans_donnee) VALUES
    ('fraicheur_lots', 1, 'Fraîcheur des lots', '%', '>=', 95, '30 jours',
     'Lots consultables dans l''entrepôt moins de 2 h après leur dépôt (témoin _READY)', true),
    ('reussite_etapes', 2, 'Réussite des étapes', '%', '>=', 95, '30 jours',
     'Étapes ok / étapes ok ou en erreur des DAG de la chaîne (journal etl_log)', true),
    ('duree_lot_p95', 3, 'Durée d''un lot (95e centile)', 'min', '<=', 10, '30 jours',
     'Du début de l''ETL 1 à la fin de l''ETL 2 : 95 % des lots durent moins que cette valeur', true),
    ('taux_rejet', 4, 'Lignes rejetées', '%', '<=', 2, '30 jours',
     'Lignes rejetées / lignes lues par l''ETL 1', true),
    ('tests_dbt', 5, 'Tests dbt réussis', '%', '>=', 100, '30 jours',
     'Tests réussis / tests exécutés (sources et entrepôt)', true),
    ('reconciliation', 6, 'Réconciliation OLTP → entrepôt', '%', '>=', 100, 'maintenant',
     'Contrôles de volumes réussis : ventes, clients, produits et catégories identiques entre raw et marts', true),
    ('delai_reaction', 7, 'Alertes prises en charge à temps', '%', '>=', 100, '30 jours',
     'Alertes prises en charge en moins de 4 h ouvrées (lundi-vendredi, 9 h-18 h)', true),
    ('reussite_sauvegardes', 8, 'Sauvegardes et restaurations réussies', '%', '>=', 100, '7 jours',
     'Sauvegardes et tests de restauration ok / lancés (journal backup_log)', true),
    ('age_sauvegarde_complete', 9, 'Dernière sauvegarde complète', 'h', '<=', 26, 'maintenant',
     'Âge de la dernière sauvegarde complète réussie (une par nuit, à 02:30)', false),
    ('age_sauvegarde_partielle', 10, 'Dernière sauvegarde de l''historique', 'h', '<=', 7, 'maintenant',
     'Âge de la dernière sauvegarde partielle réussie (toutes les 6 h)', false),
    ('age_test_restauration', 11, 'Dernier test de restauration', 'j', '<=', 8, 'maintenant',
     'Âge du dernier test de restauration complète réussi (chaque dimanche)', false)
ON CONFLICT (code) DO UPDATE
   SET ordre = EXCLUDED.ordre, indicateur = EXCLUDED.indicateur, unite = EXCLUDED.unite,
       sens = EXCLUDED.sens, cible = EXCLUDED.cible, fenetre = EXCLUDED.fenetre,
       calcul = EXCLUDED.calcul, vert_sans_donnee = EXCLUDED.vert_sans_donnee;

CREATE TABLE IF NOT EXISTS ops.slo_historique (
    mesure_at  timestamptz NOT NULL,
    code       text        NOT NULL,
    valeur     numeric,
    cible      numeric     NOT NULL,
    respecte   boolean     NOT NULL,
    PRIMARY KEY (mesure_at, code)
);
COMMENT ON TABLE ops.slo_historique IS 'Mesure horaire de chaque indicateur (supervision) : évolution et détection des dépassements';

-- -----------------------------------------------------------------------------
-- Fonctions
-- -----------------------------------------------------------------------------
-- Temps écoulé en heures ouvrées (lundi-vendredi, 9 h-18 h, heure de Paris ; jours fériés non déduits)
CREATE OR REPLACE FUNCTION ops.duree_ouvree(debut timestamptz, fin timestamptz)
RETURNS interval LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT coalesce(sum(greatest(
               least(fin, (jour + time '18:00') AT TIME ZONE 'Europe/Paris')
             - greatest(debut, (jour + time '09:00') AT TIME ZONE 'Europe/Paris'),
               interval '0')), interval '0')
      FROM generate_series((debut AT TIME ZONE 'Europe/Paris')::date,
                           (fin AT TIME ZONE 'Europe/Paris')::date, interval '1 day') AS jour
     WHERE extract(isodow FROM jour) < 6 AND fin > debut
$$;

-- Volumes comparés entre raw (copie de l'OLTP) et marts. SQL dynamique : aucune dépendance
-- envers les tables de dbt. SECURITY DEFINER : l'analyst et Grafana obtiennent ces quatre
-- comptages sans aucun droit sur raw, qui contient les données personnelles.
CREATE OR REPLACE FUNCTION ops.reconciliation()
RETURNS TABLE (controle text, source bigint, entrepot bigint)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    c record;
BEGIN
    FOR c IN SELECT * FROM (VALUES
        ('ventes',     'raw.ventes',     'marts.fct_ventes',    'true'),
        ('clients',    'raw.clients',    'marts.dim_client',    'est_courant'),
        ('produits',   'raw.produits',   'marts.dim_produit',   'est_courant'),
        ('categories', 'raw.categories', 'marts.dim_categorie', 'true')) AS v(nom, brut, modele, filtre)
    LOOP
        controle := c.nom;
        EXECUTE format('SELECT count(*) FROM %s', c.brut) INTO source;
        entrepot := NULL;
        IF to_regclass(c.modele) IS NOT NULL THEN
            EXECUTE format('SELECT count(*) FROM %s WHERE %s', c.modele, c.filtre) INTO entrepot;
        END IF;
        RETURN NEXT;
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION ops.reconciliation() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ops.reconciliation() TO analyst;

-- -----------------------------------------------------------------------------
-- Vues de détail (tableau de bord)
-- -----------------------------------------------------------------------------
CREATE VIEW ops.v_lots AS
SELECT lot, statut, arrivee, debut, fin,
       round(extract(epoch FROM fin - debut) / 60.0, 1)                       AS duree_min,
       CASE WHEN statut = 'ok' THEN round(extract(epoch FROM fin - arrivee) / 60.0, 1) END
                                                                              AS disponible_apres_min,
       statut = 'ok' AND fin - arrivee <= interval '2 hours'                  AS dans_les_temps
  FROM ops.lots;
COMMENT ON VIEW ops.v_lots IS 'Lots : durée de traitement et délai de mise à disposition dans l''entrepôt';

CREATE VIEW ops.v_incidents AS
SELECT incident_id, origine, pipeline, etape, resume, alerte_at, prise_en_charge_at,
       pris_en_charge_par, commentaire,
       CASE WHEN prise_en_charge_at IS NULL THEN 'ouvert' ELSE 'pris en charge' END AS etat,
       ops.duree_ouvree(alerte_at, coalesce(prise_en_charge_at, now()))           AS delai_ouvre,
       prise_en_charge_at IS NOT NULL
           AND ops.duree_ouvree(alerte_at, prise_en_charge_at) <= interval '4 hours' AS dans_les_temps
  FROM ops.incidents;
COMMENT ON VIEW ops.v_incidents IS 'Alertes et délai de prise en charge, en heures ouvrées';

CREATE VIEW ops.v_rejets_par_fichier AS
SELECT split_part(fichier_entree, '/', 2)             AS lot,
       regexp_replace(fichier_entree, '^.*/', '')     AS fichier,
       sum(lignes_traitees)                           AS lignes_chargees,
       sum(lignes_rejetees)                           AS lignes_rejetees,
       round(100.0 * sum(lignes_rejetees) / nullif(sum(lignes_traitees + lignes_rejetees), 0), 2) AS taux_pct
  FROM ops.etl_log
 WHERE pipeline = 'novashop_etl1_csv_oltp' AND etape LIKE 'charger\_%' AND statut = 'ok'
   AND heure_debut > now() - interval '30 days'
 GROUP BY 1, 2;
COMMENT ON VIEW ops.v_rejets_par_fichier IS 'Lignes rejetées par lot et par fichier, 30 derniers jours (relances comprises)';

CREATE VIEW ops.v_dernieres_erreurs AS
SELECT heure_debut, pipeline, etape, cible, message
  FROM ops.etl_log
 WHERE statut = 'error'
 ORDER BY heure_debut DESC
 LIMIT 20;
COMMENT ON VIEW ops.v_dernieres_erreurs IS '20 dernières étapes en erreur (messages sans donnée personnelle)';

CREATE VIEW ops.v_sauvegardes AS
SELECT horodatage, operation, type, regexp_replace(fichier, '^.*/', '') AS fichier,
       round(taille_octets / 1024.0) AS taille_ko, duree_s, statut, message
  FROM ops.backup_log;
COMMENT ON VIEW ops.v_sauvegardes IS 'Sauvegardes, tests de restauration et purges';

-- -----------------------------------------------------------------------------
-- Indicateurs : une ligne par indicateur (code, valeur, détail lisible)
-- -----------------------------------------------------------------------------
CREATE VIEW ops.v_sli_mesures AS
-- lots arrivés depuis 30 jours, terminés ou déjà en retard
SELECT 'fraicheur_lots' AS code,
       round(100.0 * count(*) FILTER (WHERE dans_les_temps) / nullif(count(*), 0), 1) AS valeur,
       format('%s lot(s) à temps sur %s', count(*) FILTER (WHERE dans_les_temps), count(*)) AS detail
  FROM ops.v_lots
 WHERE arrivee > now() - interval '30 days'
   AND (statut = 'ok' OR now() - arrivee > interval '2 hours')
UNION ALL
SELECT 'reussite_etapes',
       round(100.0 * count(*) FILTER (WHERE statut = 'ok')
             / nullif(count(*) FILTER (WHERE statut IN ('ok', 'error')), 0), 1),
       format('%s en erreur sur %s', count(*) FILTER (WHERE statut = 'error'),
              count(*) FILTER (WHERE statut IN ('ok', 'error')))
  FROM ops.etl_log
 WHERE heure_debut > now() - interval '30 days'
   AND cible NOT LIKE 'test %'                 -- détail d'un test en échec : déjà compté dans la synthèse
   AND pipeline LIKE 'novashop\_%'               -- DAG de la chaîne ; pas les commandes RGPD lancées à la main
   AND pipeline <> 'novashop_acquitter_incident'   -- outil de l'exploitant, pas une étape de la chaîne
UNION ALL
SELECT 'duree_lot_p95',
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY duree_min::float8)::numeric, 1),
       format('%s lot(s), le plus long : %s min', count(*), replace(max(duree_min)::text, '.', ','))
  FROM ops.v_lots
 WHERE statut = 'ok' AND fin > now() - interval '30 days'
UNION ALL
SELECT 'taux_rejet',
       round(100.0 * sum(lignes_rejetees) / nullif(sum(lignes_traitees + lignes_rejetees), 0), 2),
       format('%s ligne(s) rejetée(s) sur %s lues', coalesce(sum(lignes_rejetees), 0),
              coalesce(sum(lignes_traitees + lignes_rejetees), 0))
  FROM ops.etl_log
 WHERE pipeline = 'novashop_etl1_csv_oltp' AND etape LIKE 'charger\_%' AND statut = 'ok'
   AND heure_debut > now() - interval '30 days'
UNION ALL
SELECT 'tests_dbt',
       round(100.0 * sum(lignes_traitees) / nullif(sum(lignes_traitees + lignes_rejetees), 0), 1),
       format('%s test(s) en échec sur %s exécutés', coalesce(sum(lignes_rejetees), 0),
              coalesce(sum(lignes_traitees + lignes_rejetees), 0))
  FROM ops.etl_log
 WHERE cible LIKE '(% tests dbt)' AND heure_debut > now() - interval '30 days'
UNION ALL
SELECT 'reconciliation',
       round(100.0 * count(*) FILTER (WHERE coalesce(source, 0) = coalesce(entrepot, 0)) / count(*), 1),
       string_agg(format('%s %s/%s', controle, source, coalesce(entrepot::text, '-')), ', ')
  FROM ops.reconciliation()
UNION ALL
SELECT 'delai_reaction',
       round(100.0 * count(*) FILTER (WHERE dans_les_temps) / nullif(count(*), 0), 1),
       format('%s alerte(s) sur %s prises en charge à temps ; %s ouverte(s)',
              count(*) FILTER (WHERE dans_les_temps), count(*), count(*) FILTER (WHERE etat = 'ouvert'))
  FROM ops.v_incidents
 WHERE alerte_at > now() - interval '30 days'
   AND (etat = 'pris en charge' OR delai_ouvre > interval '4 hours')   -- ouverte depuis moins de 4 h : pas encore en retard
UNION ALL
SELECT 'reussite_sauvegardes',
       round(100.0 * count(*) FILTER (WHERE statut = 'ok') / nullif(count(*), 0), 1),
       format('%s en erreur sur %s', count(*) FILTER (WHERE statut <> 'ok'), count(*))
  FROM ops.backup_log
 WHERE operation IN ('sauvegarde', 'restauration') AND horodatage > now() - interval '7 days'
UNION ALL
SELECT 'age_sauvegarde_complete',
       round(extract(epoch FROM now() - max(horodatage)) / 3600.0, 1),
       coalesce(to_char(max(horodatage) AT TIME ZONE 'Europe/Paris', '"le" DD/MM à HH24:MI'), 'aucune')
  FROM ops.backup_log WHERE operation = 'sauvegarde' AND type = 'complete' AND statut = 'ok'
UNION ALL
SELECT 'age_sauvegarde_partielle',
       round(extract(epoch FROM now() - max(horodatage)) / 3600.0, 1),
       coalesce(to_char(max(horodatage) AT TIME ZONE 'Europe/Paris', '"le" DD/MM à HH24:MI'), 'aucune')
  FROM ops.backup_log WHERE operation = 'sauvegarde' AND type = 'partielle' AND statut = 'ok'
UNION ALL
SELECT 'age_test_restauration',
       round(extract(epoch FROM now() - max(horodatage)) / 86400.0, 1),
       coalesce(to_char(max(horodatage) AT TIME ZONE 'Europe/Paris', '"le" DD/MM à HH24:MI'), 'aucun')
  FROM ops.backup_log WHERE operation = 'restauration' AND type = 'complete' AND statut = 'ok';

CREATE VIEW ops.v_sli AS
SELECT s.ordre, s.code, s.indicateur, m.valeur, s.unite, s.sens, s.cible, s.fenetre,
       CASE WHEN m.valeur IS NULL THEN s.vert_sans_donnee
            WHEN s.sens = '>=' THEN m.valeur >= s.cible
            ELSE m.valeur <= s.cible END                                       AS respecte,
       -- budget d'erreur consommé : part de l'écart toléré déjà utilisée (100 % = objectif atteint de justesse)
       CASE WHEN m.valeur IS NULL OR s.unite <> '%' THEN NULL
            WHEN s.sens = '>=' AND s.cible < 100 THEN round(100 * (100 - m.valeur) / (100 - s.cible))
            WHEN s.sens = '<=' THEN round(100 * m.valeur / s.cible) END        AS budget_consomme_pct,
       coalesce(m.detail, 'aucune donnée')                                     AS detail,
       s.calcul
  FROM ops.slo s
  LEFT JOIN ops.v_sli_mesures m USING (code);
COMMENT ON VIEW ops.v_sli IS 'Indicateurs de service : valeur actuelle, cible, objectif tenu ou non, budget d''erreur';

CREATE VIEW ops.v_slo_historique AS
SELECT h.mesure_at, h.code, s.indicateur, s.unite, h.valeur, h.cible, h.respecte
  FROM ops.slo_historique h JOIN ops.slo s USING (code);
COMMENT ON VIEW ops.v_slo_historique IS 'Évolution horaire des indicateurs';

-- Les privilèges par défaut (30_olap_schemas.sql) couvrent les objets créés ci-dessus ;
-- cette ligne rattrape des objets plus anciens.
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO analyst;

RESET ROLE;

-- Compte du tableau de bord : lecture seule même en cas d'erreur de droits, requêtes bornées
ALTER ROLE svc_grafana SET default_transaction_read_only = on;
ALTER ROLE svc_grafana SET statement_timeout = '30s';
