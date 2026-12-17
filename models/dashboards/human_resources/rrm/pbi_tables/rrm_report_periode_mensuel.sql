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

{{ config(alias="rrm_report_periode_mensuel") }}

/*
    Séries mensuelles du tableau de bord RRM (graphiques par mois), limitées
    aux mois de chaque période de rrm_report_periode : fin_mois dans
    ]date_debut, date_fin].

    Grain : une ligne par période x mois x employé x type_ligne :
      - Effectif         : en emploi en fin de mois (effectif = 1,
                           effectif_moyen = 0,5).
      - Effectif mois précédent : en emploi à la fin du mois précédent
                           (effectif_moyen = 0,5, attributs du mois précédent).
      - Embauche / Départ / mouvement : événements du mois, avec
                           la même règle que rrm_report_periode_faits (la somme
                           des mois égale les cartes de la période) : un départ
                           compte si l'employé était dans l'effectif initial de
                           la période ou y a été embauché ; une embauche compte
                           s'il est dans l'effectif final ou est parti pendant
                           la période.

    Colonnes additives (Power BI : SUM) : effectif, effectif_moyen
    (= (effectif du mois + effectif du mois précédent) / 2), embauche,
    depart, mouvement.
    Taux de roulement du mois = SUM(depart) / SUM(effectif_moyen).
*/

WITH P AS (
    SELECT * FROM {{ ref("rrm_report_periode") }}
),

EM AS (
    SELECT * FROM {{ ref("fact_rrm_effectif_mensuel") }}
),

-- Événements de la période (fin_mois dans ]date_debut, date_fin])
EV_P AS (
    SELECT P.[Période] AS periode, EV.*
    FROM P
    INNER JOIN {{ ref("fact_rrm_evenements") }} AS EV
        ON EV.fin_mois > P.date_debut
        AND EV.fin_mois <= P.date_fin
),

INITIAUX AS (
    SELECT DISTINCT P.[Période] AS periode, EM.matr
    FROM P INNER JOIN EM ON EM.fin_mois = P.date_debut
),

FINAUX AS (
    SELECT DISTINCT P.[Période] AS periode, EM.matr
    FROM P INNER JOIN EM ON EM.fin_mois = P.date_fin
),

EMBAUCHES_P AS (
    SELECT DISTINCT periode, matr FROM EV_P WHERE type_evenement = 'Embauche'
),

DEPARTS_P AS (
    SELECT DISTINCT periode, matr FROM EV_P WHERE type_evenement = 'Départ'
),

LIGNES AS (
    SELECT
        P.[Période] AS periode,
        EM.fin_mois,
        EM.matr,
        'Effectif' AS type_ligne,
        EM.corp_empl,
        EM.lieu_trav,
        EM.anciennete_tranche, EM.experience_tranche,
        1 AS effectif,
        CAST(0.5 AS FLOAT) AS effectif_moyen,
        0 AS embauche,
        0 AS depart,
        0 AS mouvement
    FROM P
    INNER JOIN EM
        ON EM.fin_mois > P.date_debut
        AND EM.fin_mois <= P.date_fin

    UNION ALL

    SELECT
        P.[Période],
        EOMONTH(EM.fin_mois, 1),
        EM.matr,
        'Effectif mois précédent',
        EM.corp_empl,
        EM.lieu_trav,
        EM.anciennete_tranche, EM.experience_tranche,
        0,
        CAST(0.5 AS FLOAT),
        0, 0, 0
    FROM P
    INNER JOIN EM
        ON EOMONTH(EM.fin_mois, 1) > P.date_debut
        AND EOMONTH(EM.fin_mois, 1) <= P.date_fin

    UNION ALL

    SELECT
        EV.periode,
        EV.fin_mois,
        EV.matr,
        EV.type_evenement,
        EV.corp_empl,
        EV.lieu_trav,
        EV.anciennete_tranche, EV.experience_tranche,
        0,
        CAST(0 AS FLOAT),
        CASE WHEN EV.type_evenement = 'Embauche' THEN 1 ELSE 0 END,
        CASE WHEN EV.type_evenement = 'Départ' THEN 1 ELSE 0 END,
        CASE WHEN EV.type_evenement = 'Mouvement' THEN 1 ELSE 0 END
    FROM EV_P AS EV
    LEFT JOIN INITIAUX AS I ON I.periode = EV.periode AND I.matr = EV.matr
    LEFT JOIN FINAUX AS F ON F.periode = EV.periode AND F.matr = EV.matr
    LEFT JOIN EMBAUCHES_P AS EB ON EB.periode = EV.periode AND EB.matr = EV.matr
    LEFT JOIN DEPARTS_P AS DP ON DP.periode = EV.periode AND DP.matr = EV.matr
    WHERE EV.type_evenement = 'Mouvement'
       OR (EV.type_evenement = 'Départ' AND (I.matr IS NOT NULL OR EB.matr IS NOT NULL))
       OR (EV.type_evenement = 'Embauche' AND (F.matr IS NOT NULL OR DP.matr IS NOT NULL))
)

SELECT
    {{ rrm_cle_periode_matr("periode", "matr") }} AS cle_periode_matr,
    *
FROM LIGNES
