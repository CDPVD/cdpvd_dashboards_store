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

{{ config(alias="rrm_report_pont_depuis_evenement") }}

/*
    Segment « Depuis l'événement » (page Mouvements du personnel), en cumul :
    une ligne par employé x tranche ATTEINTE. Un employé dont le dernier
    événement remonte à 5 ans et + figure dans toutes les tranches
    (« 0 mois et + » ... « 5 ans et + ») : choisir « 4 ans et + » garde
    tous les employés dont le dernier événement date d'au moins 4 ans,
    et « 0 mois et + » garde tout le monde.

    Relation Power BI : matr -> rrm_report_employe.matr (plusieurs à un,
    filtrage croisé dans les deux sens).
*/

SELECT
    E.matr,
    CASE T.ordre
        WHEN 1 THEN N'0 mois et +'
        WHEN 2 THEN N'3 mois et +'
        WHEN 3 THEN N'5 mois et +'
        WHEN 4 THEN N'1 an et +'
        WHEN 5 THEN N'2 ans et +'
        WHEN 6 THEN N'3 ans et +'
        WHEN 7 THEN N'4 ans et +'
        ELSE T.tranche
    END AS depuis_evenement_min,
    T.ordre AS depuis_evenement_min_ordre
FROM {{ ref("rrm_report_employe") }} AS E
INNER JOIN {{ ref("dim_rrm_tranche_duree") }} AS T
    ON T.ordre <= COALESCE(E.depuis_evenement_tranche_ordre, 1)
