-- Les périodes de validité des versions d'un même client (ou produit) ne se chevauchent pas.
-- Une version se termine à l'instant où la suivante commence : [valide_du, valide_au[.
select 'client' as dimension, a.client_id as identifiant
from {{ ref('dim_client') }} as a
join {{ ref('dim_client') }} as b
  on a.client_id = b.client_id
 and a.client_sk < b.client_sk
 and a.valide_du < b.valide_au
 and b.valide_du < a.valide_au

union all

select 'produit', a.produit_id
from {{ ref('dim_produit') }} as a
join {{ ref('dim_produit') }} as b
  on a.produit_id = b.produit_id
 and a.produit_sk < b.produit_sk
 and a.valide_du < b.valide_au
 and b.valide_du < a.valide_au
