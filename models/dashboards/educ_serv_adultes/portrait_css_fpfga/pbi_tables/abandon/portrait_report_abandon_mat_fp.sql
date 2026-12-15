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
-- depends_on: {{ ref('portrait_report_effectif_fp_fga') }}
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
            code_perm,
            fiche,
            annee,
            annnee_scolaire,
            freq,
            nom_centre,
            mat,
            grp,
            no_seq_mat,
            ind_mat_etei,
            grh,
            disc,
            ord_chrono,
            nb_hres_prev,
            nb_min_rea,
            date_fin,
            statut_profil,
            res_ens,
            date_deb,
            annee_sanct,
            mois_sanct,
            jour_sanct,
            date_sanct,
            ind_transm,
            service,
            sanc,
            res,
            nb_hres_stage,
            descr_mat,
            eco_cen,
            bat,
            client,
            population,
            interv_age,
            interv_age_fp,
            org_hor,
            descr_org_hor,
            activ_form,
            cond_admiss,
            condition_admission,
            descr_condadmiss,
            etat_formation,
            prog,
            programme,
            groupe_horaire,
            descr_prog,
            type_diplome,
            raison_grat_scol,
            descr_raison_grat_scol,
            type_parcours,
            desc_type_parcours,
            service_enseign,
            service_enseignement,
            descr_service_enseign,
            motif_depart,
            descr_motif_dep,
            raison_depart,
            desc_raison_depart,
            genre,
            prenom_nom,
            lang_matern,
            desc_lang_matern,
            type_profil,
            [en reprise] as en_reprise,
            occurrence,
            nb_mins_l,
            nb_mins_o,
            nb_mins_r,
            typ_mat,
            case
                when {{ raison_dep_ab }} and nb_min_rea > 0 then 1 else 0
            end as abandon
        from {{ ref("fac_reussi_sanction_heure_adultes") }} as freq
    )
select *
from agg
