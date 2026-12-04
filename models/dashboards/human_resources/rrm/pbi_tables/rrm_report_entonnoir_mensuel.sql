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

{{ config(alias="rrm_report_entonnoir_mensuel") }}

{% set nb_mois_max = 240 %}

/*
    Séries mensuelles de l'entonnoir (onglet Entonnoir par catégorie,
    graphiques « Taux de départ / de sortie de la catégorie par mois »).

    Population : passages de l'entonnoir (est_population_entonnoir = 1).
    experience_tranche : tranche d'expérience dans la catégorie de la ligne :
    expérience accumulée à la date de photo (Effectif), première tranche
    (Entrée), tranche où survient la sortie (Départ / Sortie).
    Mois : du mois de début de la première cohorte (annee_cohorte_min,
    var mois_reference) au mois courant (photo à aujourd'hui), limités aux
    mois des périodes de rrm_report_periode (3 à 120 derniers mois) : une
    ligne par période qui contient le mois (colonne periode, segment Période
    de Power BI, sélection unique).

    Grain : une ligne par mois x passage (matr x catégorie) x type_ligne :
      - Effectif                : dans la catégorie en fin de mois (une
                                  période de fact_rrm_retention de cette
                                  catégorie couvre la date de photo) ;
                                  effectif = 1, effectif_moyen = 0,5
      - Effectif mois précédent : dans la catégorie à la fin du mois
                                  précédent ; effectif_moyen = 0,5
      - Entrée / Départ / Sortie : événements du mois
                                  (rrm_report_entonnoir_evenements)

    Taux du mois (DAX) = SUM(depart ou sortie_autre_cat) / SUM(effectif_moyen).
*/

WITH PAR AS (
    SELECT
        aujourdhui,
        EOMONTH(DATEFROMPARTS(annee_cohorte_min, {{ var("mois_reference") | int }}, 1)) AS premier_mois
    FROM {{ ref("stg_rrm_parametres") }}
),

-- Mois de la série, plus le mois qui précède le premier (effectif du mois précédent)
MOIS AS (
    SELECT
        EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui)) AS fin_mois,
        CASE
            WHEN EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui)) > PAR.aujourdhui
                THEN PAR.aujourdhui
            ELSE EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui))
        END AS date_photo,
        PAR.premier_mois
    FROM PAR
    CROSS JOIN (VALUES
        {%- for i in range(nb_mois_max + 1) %}
        ({{ i }}){{ "," if not loop.last }}
        {%- endfor %}
    ) AS N (decalage)
    WHERE EOMONTH(DATEADD(MONTH, -N.decalage, PAR.aujourdhui)) >= EOMONTH(PAR.premier_mois, -1)
),

POP AS (
    SELECT *
    FROM {{ ref("rrm_report_experience_categorie") }}
    WHERE est_population_entonnoir = 1
),

EN_CATEGORIE AS (
    -- Dans la catégorie à la date de photo, avec l'expérience accumulée
    -- dans la catégorie jusqu'à cette date (mêmes règles que
    -- rrm_report_experience_categorie : somme des périodes, jours / 30.4375)
    SELECT
        M.fin_mois,
        M.premier_mois,
        P.matr,
        P.cat_empl,
        SUM(DATEDIFF(
            DAY, R.date_debut,
            CASE WHEN R.date_fin < M.date_photo THEN R.date_fin ELSE M.date_photo END
        )) AS experience_jours
    FROM MOIS AS M
    CROSS JOIN POP AS P
    INNER JOIN {{ ref("fact_rrm_retention") }} AS R
        ON R.matr = P.matr
        AND R.cat_empl = P.cat_empl
        AND R.date_debut <= M.date_photo
    GROUP BY
        M.fin_mois,
        M.premier_mois,
        P.matr,
        P.cat_empl
    HAVING MAX(CASE WHEN R.date_fin >= M.date_photo THEN 1 ELSE 0 END) = 1
),

EN_CATEGORIE_TRANCHE AS (
    SELECT
        E.*,
        T.tranche AS experience_tranche
    FROM EN_CATEGORIE AS E
    INNER JOIN {{ ref("dim_rrm_tranche_duree") }} AS T
        ON FLOOR(E.experience_jours / 30.4375) >= T.mois_min
        AND (T.mois_max IS NULL OR FLOOR(E.experience_jours / 30.4375) < T.mois_max)
),

LIGNES AS (
    SELECT
        E.fin_mois, E.matr, E.cat_empl, E.experience_tranche,
        'Effectif' AS type_ligne,
        1 AS effectif,
        CAST(0.5 AS FLOAT) AS effectif_moyen,
        0 AS entree, 0 AS depart, 0 AS sortie_autre_cat
    FROM EN_CATEGORIE_TRANCHE AS E
    WHERE E.fin_mois >= E.premier_mois

    UNION ALL

    SELECT
        EOMONTH(E.fin_mois, 1), E.matr, E.cat_empl, E.experience_tranche,
        'Effectif mois précédent',
        0,
        CAST(0.5 AS FLOAT),
        0, 0, 0
    FROM EN_CATEGORIE_TRANCHE AS E
    WHERE EOMONTH(E.fin_mois, 1) <= (SELECT MAX(fin_mois) FROM MOIS)

    UNION ALL

    SELECT
        EV.fin_mois, EV.matr, EV.cat_empl,
        -- Entrée : première tranche ; départ / sortie : tranche où il survient
        CASE WHEN EV.entree = 1 THEN T1.tranche ELSE EV.experience_tranche END,
        EV.type_evenement,
        0,
        CAST(0 AS FLOAT),
        EV.entree, EV.depart, EV.sortie_autre_cat
    FROM {{ ref("rrm_report_entonnoir_evenements") }} AS EV
    INNER JOIN {{ ref("dim_rrm_tranche_duree") }} AS T1
        ON T1.ordre = 1
    WHERE EV.fin_mois IN (SELECT fin_mois FROM MOIS WHERE fin_mois >= premier_mois)
)

SELECT
    PER.[Période] AS periode,
    L.fin_mois,
    FORMAT(L.fin_mois, 'yyyy-MM') AS mois,
    L.matr,
    L.cat_empl,
    L.experience_tranche,
    P.cat_emp,
    P.corp_empl,
    P.lieu_trav,
    P.annee_cohorte,
    L.type_ligne,
    L.effectif,
    L.effectif_moyen,
    L.entree,
    L.depart,
    L.sortie_autre_cat
FROM LIGNES AS L
INNER JOIN POP AS P
    ON L.matr = P.matr
    AND L.cat_empl = P.cat_empl
-- Segment Période : chaque mois est répété pour chaque période qui le
-- contient (fin_mois dans ]date_debut, date_fin]), comme rrm_report_periode_mensuel
INNER JOIN {{ ref("rrm_report_periode") }} AS PER
    ON L.fin_mois > PER.date_debut
    AND L.fin_mois <= PER.date_fin
