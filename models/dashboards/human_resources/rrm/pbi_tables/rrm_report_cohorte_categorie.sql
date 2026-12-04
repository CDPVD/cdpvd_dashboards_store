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

{{ config(alias="rrm_report_cohorte_categorie") }}

{% set nb_mois_suivi = 36 %}

/*
    Survie dans la catégorie (onglet Entonnoir par catégorie) : proportion
    des passages encore dans la catégorie k mois après l'entrée. Pendant de
    rrm_report_cohorte_embauche (survie au CSS après l'embauche).

    Population : passages de l'entonnoir (est_population_entonnoir = 1).

    Grain : une ligne par passage x mois_depuis_entree (0 à {{ nb_mois_suivi }}),
    limitée aux mois déjà commencés (EOMONTH(entrée, k) <= mois courant).

      observe = 1 (dénominateur)
      present = 1 si une période de fact_rrm_retention de cette catégorie
                couvre la fin du mois k (aujourd'hui pour le mois courant)
      Taux de survie = SUM(present) / SUM(observe)

    est_jalon : 1 pour les mois 3, 6, 12, 24 et 36.
*/

WITH PAR AS (
    SELECT aujourdhui FROM {{ ref("stg_rrm_parametres") }}
),

POP AS (
    SELECT *
    FROM {{ ref("rrm_report_experience_categorie") }}
    WHERE est_population_entonnoir = 1
),

N AS (
    SELECT mois FROM (VALUES
        {%- for i in range(nb_mois_suivi + 1) %}
        ({{ i }}){{ "," if not loop.last }}
        {%- endfor %}
    ) AS V (mois)
),

OBSERVATIONS AS (
    SELECT
        P.matr,
        P.cat_empl,
        P.cat_emp,
        P.corp_empl,
        P.lieu_trav,
        P.annee_cohorte,
        P.date_debut_cat AS date_entree,
        N.mois AS mois_depuis_entree,
        CASE
            WHEN EOMONTH(P.date_debut_cat, N.mois) > PAR.aujourdhui THEN PAR.aujourdhui
            ELSE EOMONTH(P.date_debut_cat, N.mois)
        END AS date_photo
    FROM POP AS P
    CROSS JOIN N
    CROSS JOIN PAR
    WHERE EOMONTH(P.date_debut_cat, N.mois) <= EOMONTH(PAR.aujourdhui)
)

SELECT
    O.matr,
    O.cat_empl,
    O.cat_emp,
    O.corp_empl,
    O.lieu_trav,
    O.annee_cohorte,
    O.date_entree,
    O.mois_depuis_entree,
    -- Tranche d'expérience correspondant au nombre de mois depuis l'entrée
    T.tranche AS experience_tranche,
    CASE WHEN O.mois_depuis_entree IN (3, 6, 12, 24, 36) THEN 1 ELSE 0 END AS est_jalon,
    1 AS observe,
    CASE
        WHEN EXISTS (
            SELECT 1
            FROM {{ ref("fact_rrm_retention") }} AS R
            WHERE R.matr = O.matr
              AND R.cat_empl = O.cat_empl
              AND R.date_debut <= O.date_photo
              AND R.date_fin >= O.date_photo
        ) THEN 1
        ELSE 0
    END AS present
FROM OBSERVATIONS AS O
INNER JOIN {{ ref("dim_rrm_tranche_duree") }} AS T
    ON O.mois_depuis_entree >= T.mois_min
    AND (T.mois_max IS NULL OR O.mois_depuis_entree < T.mois_max)
