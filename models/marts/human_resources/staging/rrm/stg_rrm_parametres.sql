{{ config(materialized='view') }}

/*
    Paramètres du RRM (une seule ligne), partagés par les modèles de rétention.
    Valeurs : variables dashboards.rrm du dbt_project.yml du projet cssXX.

    Matérialisé en vue : la date du jour est évaluée au moment où
    fact_rrm_retention est construite, et non figée à la construction
    de ce modèle.
*/

{%- set date_reference = rrm_var("date_reference", none) %}

SELECT
    -- Variable dashboards.rrm.date_reference (dbt_project.yml) : rejouer une date passée
    {% if date_reference -%}
    CAST('{{ date_reference }}' AS DATE) AS aujourdhui,
    {%- else -%}
    CAST(GETDATE() AS DATE) AS aujourdhui,
    {%- endif %}
    -- Encore un emploi actif, mais dernier paiement régulier il y a X jours
    -- ou plus = inactif (statut_emploi de fact_rrm_retention)
    {{ rrm_var("seuil_inactivite_jours", 14) }} AS seuil_inactivite_jours
