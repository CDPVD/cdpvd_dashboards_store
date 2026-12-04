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

{{ config(alias="rrm_report_entonnoir_pont") }}

/*
    Cascade de l'entonnoir (onglet Entonnoir par catégorie), par tranche
    d'expérience : même lecture que les indicateurs de l'entonnoir.

      Ont atteint la tranche             +effectif_initial
      Départs du CSS                     -depart
      Sorties vers une autre catégorie   -sortie_autre_cat
      En cours dans la tranche           -en_cours (censurés)
      Total = Ont franchi la tranche     (= effectif_final)

    Source : rrm_report_entonnoir_categorie (une ligne par passage x tranche
    atteinte). Grain : une ligne par passage x tranche x étape non nulle.
    experience_tranche : tranche de la ligne (segment Tranche d'expérience).
*/

WITH E AS (
    SELECT * FROM {{ ref("rrm_report_entonnoir_categorie") }}
)

SELECT
    E.matr,
    E.cat_empl,
    E.cat_emp,
    E.corp_empl,
    E.lieu_trav,
    E.annee_cohorte,
    E.tranche AS experience_tranche,
    E.tranche_ordre,
    V.etape_ordre,
    CAST(V.etape AS NVARCHAR(60)) AS etape,
    V.variation
FROM E
CROSS APPLY (VALUES
    (1, 'Ont atteint la tranche', E.effectif_initial),
    (2, 'Départs du CSS', -E.depart),
    (3, 'Sorties vers une autre catégorie', -E.sortie_autre_cat),
    (4, 'En cours dans la tranche', -E.en_cours)
) AS V (etape_ordre, etape, variation)
WHERE V.variation <> 0
