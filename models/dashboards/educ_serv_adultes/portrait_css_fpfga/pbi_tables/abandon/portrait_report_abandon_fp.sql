{#
CDPVD Dashboards store
Copyright (C) 2024 CDPVD.

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program.  If not, see <https://www.gnu.org/licenses/>.
#}
{{
    config(
        post_hook=[
            core_dashboards_store.stamp_model("dashboard_portrait_css_fpfga")
        ]
    )
}}
{% if execute %}

    {% set raison_dep = var("dashboards", {}).get("educ_serv_adultes", {}).get("portrait_css_fpfga", {}).get("raison_depart_abandon_fp", "('01')") %}
    {% set raison_dep_ab = 'raison_depart in ' ~ raison_dep %}
    {# Appelle la macro affich_description_code pour afficher les descriptions des codes sélectionnées #}
    {{ affich_description_code("portrait_report_effectif_fp_fga","desc_raison_depart","raison_depart",raison_dep,"FP", "Les codes raison de départ considérés comme des abandons dans le tableau de bord ") }}

-- {% set motif_depart = var("dashboards", {}).get("educ_serv_adultes",
-- {}).get("portrait_css_fpfga", {}).get("motif_depart_abandon_fpfga", "") %}
-- {% if motif_depart != '' %}
-- {% set motif_depart_exclut = 'and motif_depart not in ' ~ motif_depart %}
-- {# Appelle la macro affich_description_code pour afficher les descriptions des
-- codes sélectionnées #}
-- {{
-- affich_description_code("portrait_report_effectif_fp_fga","descr_motif_dep","motif_depart",motif_depart,"FP", "Les codes motif de départ exlus en réussite pour le tableau de bord ") }}
-- {% else %} {% set motif_depart_exclut = '' %}
-- {% endif %}
{% endif %}

with
    agg as (
        select
            nom_centre,
            freq,
            prenom_nom,
            code_perm,
            fiche,
            population,
            année,
            annee_scolaire,
            eco_cen,
            bat,
            ind_transm,
            ville,
            interv_age,
            interv_age_fp,
            groupe_horaire,
            condition_admission,
            organisation_horaire,
            etat_formation,
            genre,
            langue_maternelle,
            prog,
            programme,
            type_diplome,
            raison_grat_scol,
            descr_raison_grat_scol,
            type_parcours,
            desc_type_parcours,
            service_enseignement,
            service_enseign,
            motif_depart,
            descr_motif_dep,
            raison_depart,
            case when {{ raison_dep_ab }} then 1 else 0 end as abandon,
            desc_raison_depart
        from {{ ref("portrait_report_effectif_fp_fga") }} as freq
    )
select *
from agg
