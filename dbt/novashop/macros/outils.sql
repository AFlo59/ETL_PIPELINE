{#- Clé de dim_date (AAAAMMJJ) calculée depuis une date : une seule définition pour dim_date et fct_ventes. -#}
{% macro date_id(colonne) -%}
    cast(to_char({{ colonne }}, 'YYYYMMDD') as integer)
{%- endmacro %}

{#- Fin de validité de la version courante (dbt_valid_to_current des snapshots). -#}
{% macro fin_de_validite() -%}
    cast('9999-12-31' as timestamp)
{%- endmacro %}
