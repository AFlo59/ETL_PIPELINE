-- Dimension produit, type 2 : un changement de prix ou de catégorie crée une version (brief §5).
-- categorie_id rattache chaque version à dim_categorie : c'est le « flocon ».
select
    cast(dbt_scd_id as text)          as produit_sk,
    cast(produit_id as integer)       as produit_id,
    cast(libelle as text)             as libelle,
    cast(prix as numeric(10, 2))      as prix,
    cast(categorie_id as integer)     as categorie_id,
    cast(dbt_valid_from as timestamp) as valide_du,
    cast(dbt_valid_to as timestamp)   as valide_au,
    dbt_valid_to = {{ fin_de_validite() }} as est_courant
from {{ ref('snap_produits') }}
