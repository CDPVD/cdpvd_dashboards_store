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
            core_dashboards_store.create_clustered_index(
                "{{ this }}", ["fiche", "code_perm", "id_eco"]
            ),
        ]
    )
}}

with
    src as (
        select
            src.code_perm,
            src.id_eco,
            annee,
            src.fiche,
            dim.genre,
            nom,
            prenom,
            nom_prenom_fiche,
            date_naissance,
            localisation_naissance,
            immigration,
            code_lieu_naiss_ele_n,
            desc_code_lieu_naiss_ele_n,
            lieu_naiss,
            langue_mater,
            langue_maison,
            desc_langue_mater,
            desc_langue_maison,
            code_post,
            ville,
            tel,
            case
                when population = 'prescolaire'
                then 'Prescolaire'
                when population = 'primaire_reg'
                then 'Primaire régulier'
                when population = 'primaire_adapt'
                then 'Primaire adapté'
                when population = 'secondaire_reg'
                then 'Secondaire régulier'
                when population = 'secondaire_adapt'
                then 'Secondaire adapté'
                else population
            end as population,
            eco,
            coalesce(passp.code_perm, null) as is_passepartout,
            grp_rep,
            dist,
            nom_ecole,
            ordre_ens,
            nb_heures_fg,
            classe,
            class,
            cycle_ref,
            annee_cycle_ref,
            plan_interv_ehdaa,
            case
                when niveau_scolaire = 'mat 4'
                then 'Maternelle 4'
                when niveau_scolaire = 'mat 5'
                then 'Maternelle 5'
                when niveau_scolaire = 'Prim 1'
                then 'Primaire 1'
                when niveau_scolaire = 'Prim 2'
                then 'Primaire 2'
                when niveau_scolaire = 'Prim 3'
                then 'Primaire 3'
                when niveau_scolaire = 'Prim 4'
                then 'Primaire 4'
                when niveau_scolaire = 'Prim 5'
                then 'Primaire 5'
                when niveau_scolaire = 'Prim 6'
                then 'Primaire 6'
                else niveau_scolaire
            end as niveau_scolaire,
            case
                when charindex(', ', type_mesure) > 0
                then parsename(replace(type_mesure, ', ', '.'), 1)
                else type_mesure
            end as type_mesure_n,
            difficulte,
            is_doubleur,
            sum(is_doubleur) over (partition by src.fiche) as nbr_doubleur,
            age_30_sept,
            type_parcours,
            type_programme_particulier,
            categorie_programme_particulier,
            is_ppp,
            type_mesure,
            is_francisation,
            description_type_mesure,
            grille
        from {{ ref("fact_yearly_student") }} src
        left join {{ ref("dim_eleve_fgj") }} as dim on src.fiche = dim.fiche
        left join
            {{ ref("stg_check_passepartout") }} as passp
            on passp.code_perm = src.code_perm
            and passp.id_eco = src.id_eco
    )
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
    nb_heures_fg,
    case
        when ordre_ens = 4 and nb_heures_fg < 900
        then 'Temps partiel'
        when ordre_ens = 4 and nb_heures_fg >= 900
        then 'Temps plein'
        else '-'
    end as temps_partiel_plein,
    case
        when ordre_ens = 4 then round(nb_heures_fg / 900.0, 2) else null
    end as ratio_temps_partiel_plein,
    classe,
    class,
    cycle_ref,
    annee_cycle_ref,
    plan_interv_ehdaa,
    case
        when is_passepartout is not null then 'Passe-Partout' else niveau_scolaire
    end as niveau_scolaire,
    difficulte,
    des_diff.cf_descr as desc_difficulte,
    is_doubleur,
    nbr_doubleur,
    case when nbr_doubleur > 0 then 'Oui' else 'Non' end as doubleur_une_fois,
    age_30_sept,
    type_parcours,
    case
        when desc_tparc.cf_descr is null
        then '-'
        else concat(type_parcours, ' - ', desc_tparc.cf_descr)
    end as description_type_parcours,
    type_programme_particulier,
    desc_pr_part.cf_descr as description_pr_part,
    categorie_programme_particulier,
    desc_cat_pp.cf_descr as desc_cat_prog_part,
    is_ppp,
    type_mesure,
    type_mesure_n,
    case
        when type_mesure_n in ('22', '23', '32', '33', '34')
        then 'SASAF - services d’accueil et de soutien à l’apprentissage du français'
        when type_mesure_n = '11'
        then 'SLAF - services de soutien linguistique d’appoint en francisation'
        when type_mesure_n = '10'
        then 'Pas besoin de SASAF ni de SLAF'
        else '-'
    end as services_francisation,
    case
        when type_mesure_n in ('22', '32')
        then 'Classe ordinaire'
        when type_mesure_n in ('23', '33', '34')
        then 'Classe d’accueil'
        else '-'
    end as type_classe_francisation,
    is_francisation,
    description_type_mesure,
    case
        when des_mes.cf_descr is null
        then '-'
        else concat(type_mesure_n, ' - ', des_mes.cf_descr)
    end as description_type_mesure_n,
    grille,
    nom,
    prenom,
    nom_prenom_fiche,
    date_naissance,
    localisation_naissance,
    immigration,
    code_lieu_naiss_ele_n,
    desc_code_lieu_naiss_ele_n,
    lieu_naiss,
    langue_mater,
    langue_maison,
    desc_langue_mater,
    desc_langue_maison,
    code_post,
    ville,
    tel,
    genre
from src
left join
    {{ ref("i_wl_descr") }} as des_mes
    on des_mes.code = type_mesure_n
    and des_mes.nom_table = 'type_mesure'
left join
    {{ ref("i_wl_descr") }} as desc_tparc
    on desc_tparc.code = type_parcours
    and desc_tparc.nom_table = 'type_parcours'
left join
    {{ ref("i_wl_descr") }} as des_diff
    on des_diff.code = difficulte
    and des_diff.nom_table = 'DIFFICULTE'
left join
    {{ ref("i_wl_descr") }} as desc_cat_pp
    on desc_cat_pp.code = categorie_programme_particulier
    and desc_cat_pp.nom_table = 'CATEG_PROG_PART'
left join
    {{ ref("i_wl_descr") }} as desc_pr_part
    on desc_pr_part.code = type_programme_particulier
    and desc_pr_part.nom_table = 'TYPE_PROG_PART'
