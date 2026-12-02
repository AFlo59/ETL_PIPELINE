-- Dimension client, type 2 : une ligne par version (snap_clients). On garde l'ancienne adresse
-- d'un client qui déménage (brief §5).
--   client_sk = dbt_scd_id : hachage stable de (client_id, début de version). La table est
--   reconstruite à chaque run sans que changent les clés déjà écrites dans fct_ventes.
--   adresse s'ajoute aux colonnes du brief : un des 40 déménagements du lot 2 se fait dans la
--   même ville, et sa nouvelle version serait sinon indiscernable de l'ancienne.
--   Pas de téléphone ni de date de naissance : inutiles à l'analyse (minimisation RGPD).
select
    cast(dbt_scd_id as text)          as client_sk,
    cast(client_id as integer)        as client_id,
    cast(nom as text)                 as nom,
    cast(prenom as text)              as prenom,
    cast(email as text)               as email,
    cast(adresse as text)             as adresse,
    cast(ville as text)               as ville,
    cast(code_postal as text)         as code_postal,
    cast(dbt_valid_from as timestamp) as valide_du,
    cast(dbt_valid_to as timestamp)   as valide_au,
    dbt_valid_to = {{ fin_de_validite() }} as est_courant
from {{ ref('snap_clients') }}
