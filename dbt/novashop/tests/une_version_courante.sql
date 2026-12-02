-- Chaque client et chaque produit a exactement une version courante.
select 'client' as dimension, client_id as identifiant, count(*) filter (where est_courant) as versions_courantes
from {{ ref('dim_client') }}
group by client_id
having count(*) filter (where est_courant) <> 1

union all

select 'produit', produit_id, count(*) filter (where est_courant)
from {{ ref('dim_produit') }}
group by produit_id
having count(*) filter (where est_courant) <> 1
