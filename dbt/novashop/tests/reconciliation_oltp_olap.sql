-- L'OLTP et l'entrepôt racontent la même histoire :
--   chaque vente de la source est dans le fait ;
--   chaque client de la source a une version courante dans dim_client, avec les mêmes valeurs.
select 'vente absente du fait' as anomalie, v.vente_id as identifiant
from {{ source('oltp', 'ventes') }} as v
where not exists (select 1 from {{ ref('fct_ventes') }} as f where f.vente_id = v.vente_id)

union all

select 'client sans version courante à jour', r.client_id
from {{ source('oltp', 'clients') }} as r
left join {{ ref('dim_client') }} as d
  on d.client_id = r.client_id and d.est_courant
where d.client_id is null
   or (d.nom, d.prenom, d.email, d.adresse, d.ville, d.code_postal)
      is distinct from (r.nom, r.prenom, r.email, r.adresse, r.ville, r.code_postal)
