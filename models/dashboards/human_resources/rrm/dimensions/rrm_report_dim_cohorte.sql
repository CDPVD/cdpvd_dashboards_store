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

{{ config(alias="rrm_report_dim_cohorte") }}

/*
    Dimension Année de cohorte (année scolaire d'entrée dans la catégorie)
    de l'onglet Entonnoir par catégorie, triée par annee_cohorte_debut.
    Relations Power BI (annee_cohorte) : rrm_report_experience_categorie,
    rrm_report_entonnoir_categorie, rrm_report_entonnoir_evenements,
    rrm_report_entonnoir_mensuel, rrm_report_entonnoir_pont,
    rrm_report_cohorte_categorie.
*/

SELECT DISTINCT
    annee_cohorte,
    annee_cohorte_debut
FROM {{ ref("rrm_report_experience_categorie") }}
WHERE est_population_entonnoir = 1
