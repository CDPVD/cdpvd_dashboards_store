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
                "{{ this }}", ["fin_mois", "matr"], unique=True
            )
        ]
    )
}}

/*
    Effectif régulier en fin de mois : une ligne par mois x employé en emploi.

    Mois couverts : le mois courant et les nb_mois mois précédents.
    date_photo : dernier jour du mois, ou date_reference (aujourd'hui) pour
    le mois en cours.

    Un employé est compté s'il a une période d'emploi principal régulier
    (fact_rrm_retention) qui couvre date_photo. S'il en a plusieurs (deux
    catégories qui se chevauchent), la période commencée le plus récemment
    est retenue : une seule ligne par employé et par mois.

    Il doit aussi avoir, à date_photo, au moins un emploi pai_hemp actif
    (macro rrm_est_etat_actif : ETAT A, P, S ou C10 — même règle que les
    départs de fact_rrm_retention / fact_rrm_evenements). Sans cette
    condition, une période régulière restée ouverte comptait des personnes
    parties depuis des années (ex. retraité encore payé). L'état est utilisé
    plutôt qu'un délai de paie : le personnel à 10 mois n'est pas payé
    l'été mais garde un état actif en juillet.

    Attributs : catégorie / corps / lieu de cette période et ancienneté au CSS
    à date_photo (depuis le premier DATE_ENG).

    Utilisée par rrm_report_periode, rrm_report_periode_faits,
    rrm_report_periode_mensuel et rrm_report_dim_mois.
*/

{% set nb_mois = 120 %}

WITH MOIS AS (
    SELECT
        EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui)) AS fin_mois,   -- EOMONTH => End of Month
        CASE
            WHEN EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui)) > PAR.aujourdhui
                THEN PAR.aujourdhui
            ELSE EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui))
        END AS date_photo
    FROM {{ ref("stg_rrm_parametres") }} AS PAR
    CROSS JOIN (VALUES
        {%- for i in range(nb_mois + 1) %}
        ({{ i }}){{ "," if not loop.last }}
        {%- endfor %}
    ) AS N (decalage)
),

-- Continuité : un employé qui quitte temporairement le régulier (intérim,
-- remplacement) puis y revient SANS départ reste compté entre ses deux
-- périodes régulières, avec les attributs de la période précédente. La fin
-- de chaque période est prolongée jusqu'à la veille de la période suivante
-- du même matricule (toutes catégories) ; la dernière période n'est pas
-- prolongée. La condition d'emploi actif (ci-dessous) s'applique toujours.
PERIODES AS (
    SELECT
        R.matr,
        R.ce,
        R.lt,
        R.cat_empl,
        R.date_debut,
        CASE
            WHEN DATEADD(DAY, -1, X.debut_suivant) > R.date_fin
                THEN DATEADD(DAY, -1, X.debut_suivant)
            ELSE R.date_fin
        END AS date_fin_continue
    FROM {{ ref("fact_rrm_retention") }} AS R
    OUTER APPLY (
        SELECT MIN(R2.date_debut) AS debut_suivant
        FROM {{ ref("fact_rrm_retention") }} AS R2
        WHERE R2.matr = R.matr
          AND R2.date_debut > R.date_fin
    ) AS X
),

EN_EMPLOI AS (
    SELECT
        M.fin_mois,
        M.date_photo,
        R.matr,
        R.ce,
        R.lt,
        ROW_NUMBER() OVER (
            PARTITION BY M.fin_mois, R.matr
            ORDER BY R.date_debut DESC, R.cat_empl
        ) AS rang
    FROM MOIS AS M
    INNER JOIN PERIODES AS R
        ON R.date_debut <= M.date_photo
        AND R.date_fin_continue >= M.date_photo
    WHERE EXISTS (
        SELECT 1
        FROM {{ ref("i_pai_hemp") }} AS H
        WHERE H.matr = R.matr
          AND {{ rrm_est_etat_actif("H.etat") }}
          AND H.date_eff <= M.date_photo
          AND (H.date_fin IS NULL OR H.date_fin >= M.date_photo)
    )
)

SELECT
    E.fin_mois,
    E.matr,
    jg.job_group_category AS cat_emp,
    jg.job_group + ' - ' + jg.job_group_description AS corp_empl,
    wp.workplace_name AS lieu_trav,
    T.tranche AS anciennete_tranche

FROM EN_EMPLOI AS E

INNER JOIN {{ ref("stg_rrm_dossiers") }} AS D
    ON E.matr = D.matr

CROSS APPLY (
    -- Mois complets : 15 janv. -> 14 mars = 1 mois, 15 janv. -> 15 mars = 2 mois
    SELECT
        DATEDIFF(MONTH, D.date_eng, E.date_photo)
        - CASE WHEN DAY(E.date_photo) < DAY(D.date_eng) THEN 1 ELSE 0 END
        AS anciennete_mois
) AS A

INNER JOIN {{ ref("dim_rrm_tranche_duree") }} AS T
    ON A.anciennete_mois >= T.mois_min
    AND (T.mois_max IS NULL OR A.anciennete_mois < T.mois_max)

LEFT JOIN {{ ref("dim_mapper_job_group") }} AS jg
    ON E.ce = jg.job_group

LEFT JOIN {{ ref("dim_mapper_workplace") }} AS wp
    ON E.lt = wp.workplace

WHERE E.rang = 1
