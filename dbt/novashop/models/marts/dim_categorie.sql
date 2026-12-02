-- Dimension catégorie, type 1 : un libellé corrigé remplace l'ancien, sans historique (brief §5).
select
    cast(categorie_id as integer) as categorie_id,
    cast(libelle as text)         as libelle
from {{ ref('stg_categories') }}
