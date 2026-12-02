{#-
    Schéma cible = le schéma demandé (+schema), tel quel : staging, marts, snapshots.
    Sans cette macro, dbt préfixe par le schéma du profil et crée marts_staging, marts_marts…
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
