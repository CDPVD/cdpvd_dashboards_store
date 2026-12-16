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
            core_dashboards_store.stamp_model("dashboard_portrait_css_fgj")
        ]
    )
}}
select
    code_perm,
    id_eco,
    annee,
    fiche,
    population,
    eco,
    is_passepartout,
    grp_rep,
    dist,
    nom_ecole,
    ordre_ens,
    classe,
    class,
    cycle_ref,
    annee_cycle_ref,
    plan_interv_ehdaa,
    niveau_scolaire,
    difficulte,
    case when is_doubleur = 1 then 'Oui' else 'Non' end as is_doubleur,
    nbr_doubleur,
    doubleur_une_fois,
    age_30_sept,
    type_parcours,
    description_type_parcours,
    type_programme_particulier,
    categorie_programme_particulier,
    case
        when desc_cat_prog_part is null
        then '-'
        else concat(categorie_programme_particulier, ' - ', desc_cat_prog_part)
    end as desc_cat_prog_part,
    case
        when description_pr_part is null
        then '-'
        else concat(type_programme_particulier, ' - ', description_pr_part)
    end as description_pr_part,
    is_ppp,
    type_mesure,
    type_mesure_n,
    services_francisation,
    type_classe_francisation,
    case when is_francisation = 1 then 'Oui' else 'Non' end as is_francisation,
    description_type_mesure,
    description_type_mesure_n,
    grille,
    nom,
    prenom,
    nom_prenom_fiche,
    concat(prenom, ' ', nom) as prenom_nom,
    date_naissance,
    localisation_naissance,
    immigration,
    temps_partiel_plein,
    ratio_temps_partiel_plein,
    nb_heures_fg,
    code_lieu_naiss_ele_n,
    case
        when code_lieu_naiss_ele_n is null
        then '-'
        else concat(code_lieu_naiss_ele_n, ' - ', desc_code_lieu_naiss_ele_n)
    end as desc_code_lieu_naiss_ele_n,
    case
        when desc_difficulte is null
        then '-'
        else concat(difficulte, ' - ', desc_difficulte)
    end as desc_difficulte,
    lieu_naiss,
    langue_mater,
    langue_maison,
    case
        when langue_mater is null
        then '-'
        else concat(langue_mater, ' - ', desc_langue_mater)
    end as desc_langue_mater,
    case
        when langue_maison is null
        then '-'
        else concat(langue_maison, ' - ', desc_langue_maison)
    end as desc_langue_maison,
    code_post,
    ville,
    tel,
    genre
from {{ ref("fait_portrait_effectif_fgj") }}
