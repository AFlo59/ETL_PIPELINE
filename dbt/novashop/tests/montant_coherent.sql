-- Dans l'entrepôt aussi : montant = quantité × prix de la version de produit rattachée, à 0,01 près.
select f.vente_id, f.quantite, p.prix, f.montant
from {{ ref('fct_ventes') }} as f
join {{ ref('dim_produit') }} as p on p.produit_sk = f.produit_sk
where abs(f.montant - f.quantite * p.prix) > 0.01
