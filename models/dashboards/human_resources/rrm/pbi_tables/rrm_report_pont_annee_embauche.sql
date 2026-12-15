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
{{ config(alias="rrm_report_pont_annee_embauche") }}

/*
    Segment « Embauchés depuis » (graphique de la proportion des personnes
    embauchées encore au CSS), en cumul : une ligne par embauche x année
    scolaire de départ du cumul. Une personne embauchée en 2024-2025 figure
    sous « Depuis 2016-2017 » ... « Depuis 2024-2025 » : choisir
    « Depuis 2022-2023 » garde les embauches de 2022-2023 et des années
    suivantes.

    Années : celles présentes dans rrm_report_cohorte_embauche.
    Relation Power BI : rrm_report_cohorte_embauche.matr -> matr (plusieurs à
    plusieurs, filtrage du pont vers la cohorte seulement), pour que le
    segment ne filtre que ce graphique.
*/

WITH EMBAUCHES AS (
    SELECT DISTINCT matr, annee_embauche
    FROM {{ ref("rrm_report_cohorte_embauche") }}
),

ANNEES AS (
    SELECT DISTINCT annee_embauche FROM EMBAUCHES
)

SELECT
    E.matr,
    CONCAT(N'Depuis ', A.annee_embauche) AS embauche_depuis,
    CAST(LEFT(A.annee_embauche, 4) AS int) AS embauche_depuis_ordre
FROM EMBAUCHES AS E
INNER JOIN ANNEES AS A
    ON A.annee_embauche <= E.annee_embauche
