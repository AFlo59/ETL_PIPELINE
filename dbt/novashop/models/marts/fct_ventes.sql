-- Fait vente : une ligne par vente, en insertion seule (brief §6). Une vente déjà chargée n'est
-- jamais modifiée ni rattachée à une version plus récente (append + not exists, pas merge).
-- Chaque vente est rattachée à la version COURANTE du client et du produit au moment du
-- chargement : avec la stratégie check, valide_du est l'heure du snapshot et non une date
-- métier, donc une jointure sur la date de la vente ne trouverait aucune version pour 2024.
-- Le contrat impose client_sk et produit_sk non nuls : une vente orpheline fait échouer le run
-- au lieu de disparaître en silence.
{{ config(materialized='incremental', incremental_strategy='append', on_schema_change='fail') }}

with nouvelles_ventes as (
    select v.*
    from {{ ref('stg_ventes') }} as v
    {% if is_incremental() %}
    where not exists (select 1 from {{ this }} as f where f.vente_id = v.vente_id)
    {% endif %}
)

select
    cast(v.vente_id as bigint)          as vente_id,
    c.client_sk,
    p.produit_sk,
    {{ date_id('v.date_vente') }}       as date_id,
    cast(v.quantite as integer)         as quantite,
    cast(v.montant as numeric(12, 2))   as montant
from nouvelles_ventes as v
left join {{ ref('dim_client') }}  as c on c.client_id  = v.client_id  and c.est_courant
left join {{ ref('dim_produit') }} as p on p.produit_id = v.produit_id and p.est_courant
