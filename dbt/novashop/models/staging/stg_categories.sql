-- Catégories courantes, une ligne par catégorie : base de dim_categorie (type 1).
select
    categorie_id,
    libelle,
    updated_at,
    date_traitement
from {{ source('oltp', 'categories') }}
