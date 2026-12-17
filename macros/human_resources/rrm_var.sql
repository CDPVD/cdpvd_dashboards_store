{#
    Lit une variable du tableau de bord RRM : vars > dashboards > rrm > nom,
    définie dans le dbt_project.yml du projet cssXX (modèle : bloc
    dashboards.rrm du dbt_project.yml du store, avec les valeurs d'exemple
    en commentaire).

    Si la variable est absente ou vaut encore « replaceme », la compilation
    s'arrête avec un message qui nomme la variable. exemple sert seulement
    pendant le parsing de dbt (execute = false), pour que le rendu du
    modèle ne plante pas avant ce message.

    Ex. : {{ rrm_var("seuil_inactivite_jours", 14) }}
#}

{% macro rrm_var(nom, exemple=none) %}
    {%- set dashboards = var("dashboards", {}) -%}
    {%- set rrm = dashboards["rrm"] if dashboards is mapping and "rrm" in dashboards else {} -%}
    {%- if rrm is not mapping or nom not in rrm or rrm[nom] == "replaceme" -%}
        {%- if execute -%}
            {{ exceptions.raise_compiler_error(
                "Variable RRM manquante : vars > dashboards > rrm > " ~ nom
                ~ " doit être définie dans le dbt_project.yml du projet cssXX"
                ~ " (exemple dans cdpvd_dashboards_store/dbt_project.yml)."
            ) }}
        {%- endif -%}
        {{ return(exemple) }}
    {%- endif -%}
    {{ return(rrm[nom]) }}
{% endmacro %}
