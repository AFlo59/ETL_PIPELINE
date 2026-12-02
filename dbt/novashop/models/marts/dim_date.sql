-- Calendrier : une ligne par jour entre la première et la dernière vente (brief §6).
-- Aucune ligne tant qu'il n'y a pas de vente ; 655 jours après le lot 2.
-- Noms des jours écrits en dur : le résultat ne dépend pas de la langue du serveur.
with bornes as (
    select min(date_vente) as debut, max(date_vente) as fin
    from {{ ref('stg_ventes') }}
),

jours as (
    select cast(jour as date) as date_complete
    from bornes,
         generate_series(bornes.debut::timestamp, bornes.fin::timestamp, interval '1 day') as jour
)

select
    {{ date_id('date_complete') }}                         as date_id,
    date_complete,
    cast(extract(year from date_complete) as integer)     as annee,
    cast(extract(quarter from date_complete) as integer)  as trimestre,
    cast(extract(month from date_complete) as integer)    as mois,
    cast(extract(isodow from date_complete) as integer)   as jour_semaine_num,
    (array['lundi', 'mardi', 'mercredi', 'jeudi', 'vendredi', 'samedi', 'dimanche'])
        [cast(extract(isodow from date_complete) as integer)] as jour_semaine
from jours
