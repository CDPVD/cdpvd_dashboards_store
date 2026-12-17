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

{{ config(alias="rrm_report_retention_annuelle") }}

/*
    Rétention annuelle de l'ensemble des employés réguliers (onglet
    Rétention des employés), par année scolaire.

    Grain : une ligne par année scolaire x employé de l'effectif régulier
    au début de l'année (photo du 30 juin de fact_rrm_effectif_mensuel,
    qui exclut les personnes dont le dernier jour actif est ce 30 juin :
    elles sont des départs de l'année précédente, pas des retenus).

    Année scolaire AAAA-AAAA+1 : photo initiale = 30 juin AAAA, fin =
    30 juin AAAA+1 (début de l'année scolaire : variable mois_reference du
    dbt_project.yml, 07 = juillet ; la photo est la fin du mois précédent). Seules les années complètes dont les deux photos sont
    dans l'historique de fact_rrm_effectif_mensuel sont retenues (l'année
    en cours n'apparaît qu'une fois terminée).

      initial = 1 (dénominateur)
      depart  = 1 si l'employé a un événement Départ (fact_rrm_evenements :
                plus aucun emploi actif) dont fin_mois est dans
                ]30 juin AAAA, 30 juin AAAA+1], même s'il est revenu ensuite
      retenu  = 1 - depart (toujours au CSS, peu importe la catégorie,
                l'unité ou le statut à la fin)
      Taux de rétention annuel = SUM(retenu) / SUM(initial)

    Même règle que la carte Rétention de rrm_report_periode_faits (effectif
    initial, départs comptés parmi lui, embauches de l'année exclues),
    appliquée à des années scolaires plutôt qu'aux fenêtres du segment
    Période.

    Attributs au 30 juin de début d'année : corps, lieu, tranches
    d'ancienneté et d'expérience (filtres du rapport).
*/

WITH EM AS (
    SELECT * FROM {{ ref("fact_rrm_effectif_mensuel") }}
),

-- Photo de début d'année : fin du mois qui précède mois_reference (7 -> 30 juin)
ANNEES AS (
    SELECT
        YEAR(DATEADD(DAY, 1, X.fin_mois)) AS annee_debut,
        X.fin_mois AS date_debut,
        EOMONTH(X.fin_mois, 12) AS date_fin
    FROM (SELECT DISTINCT fin_mois FROM EM) AS X
    WHERE MONTH(X.fin_mois) = {{ (var("mois_reference") | int + 10) % 12 + 1 }}
      AND EOMONTH(X.fin_mois, 12) <= (SELECT MAX(fin_mois) FROM EM)
),

DEPARTS AS (
    SELECT DISTINCT
        A.annee_debut,
        EV.matr
    FROM ANNEES AS A
    INNER JOIN {{ ref("fact_rrm_evenements") }} AS EV
        ON EV.type_evenement = 'Départ'
        AND EV.fin_mois > A.date_debut
        AND EV.fin_mois <= A.date_fin
)

SELECT
    CONCAT(A.annee_debut, '-', A.annee_debut + 1) AS annee_scolaire,
    A.annee_debut AS annee_scolaire_ordre,
    EM.matr,
    EM.corp_empl,
    EM.lieu_trav,
    EM.anciennete_tranche,
    EM.experience_tranche,
    1 AS initial,
    CASE WHEN D.matr IS NULL THEN 0 ELSE 1 END AS depart,
    CASE WHEN D.matr IS NULL THEN 1 ELSE 0 END AS retenu
FROM ANNEES AS A
INNER JOIN EM
    ON EM.fin_mois = A.date_debut
LEFT JOIN DEPARTS AS D
    ON D.annee_debut = A.annee_debut
    AND D.matr = EM.matr
