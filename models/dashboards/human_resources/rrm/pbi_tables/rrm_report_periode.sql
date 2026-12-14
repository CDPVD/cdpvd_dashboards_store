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

{{ config(alias="rrm_report_periode") }}

/*
    Valeurs du segment « Depuis l'événement » du tableau de bord RRM (seul
    segment de fenêtre ; le mot « période » n'est plus affiché). Une ligne
    par tranche de dim_rrm_tranche_duree (0-3 mois, 3-5 mois, 5-12 mois,
    1-2 ans ... 5 ans et +), lue comme une fenêtre de temps dans le passé :
    « 1-2 ans » = événements survenus il y a 1 à 2 ans.

    date_debut : photo de l'effectif initial = fin du mois, mois_max mois
                 avant le dernier mois de fact_rrm_effectif_mensuel.
    date_fin   : photo de l'effectif final = mois_min mois avant ce dernier
                 mois (0-3 mois : dernier mois, donc aujourd'hui).
    « 5 ans et + » n'a pas de borne : limitée à 10 ans (120 mois), soit
    l'historique de fact_rrm_effectif_mensuel.
    Les événements comptés sont ceux dont fin_mois est dans ]date_debut, date_fin].

    Mois = durée de la fenêtre (mois_max - mois_min) ; facteur
    d'annualisation des taux = 12 / Mois. Ordre = ordre de la tranche (tri
    du segment). La colonne garde le nom technique periode / [Période]
    dans les tables.
*/

WITH FIN AS (
    SELECT MAX(fin_mois) AS date_fin
    FROM {{ ref("fact_rrm_effectif_mensuel") }}
),

TRANCHES AS (
    SELECT
        tranche,
        ordre,
        mois_min,
        COALESCE(mois_max, 120) AS mois_max
    FROM {{ ref("dim_rrm_tranche_duree") }}
)

SELECT
    T.tranche AS [Période],
    T.ordre AS Ordre,
    T.mois_max - T.mois_min AS Mois,
    EOMONTH(F.date_fin, -T.mois_max) AS date_debut,
    EOMONTH(F.date_fin, -T.mois_min) AS date_fin,
    CAST(12 AS FLOAT) / (T.mois_max - T.mois_min) AS facteur_annualisation
FROM TRANCHES AS T
CROSS JOIN FIN AS F
