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

{{ config(alias="rrm_report_entonnoir_evenements") }}

/*
    Événements des passages de l'entonnoir (onglet Entonnoir par catégorie,
    graphique « Entrées, départs et sorties par mois »).

    Population : passages de rrm_report_experience_categorie avec
    est_population_entonnoir = 1 (même population que l'entonnoir).

    Grain : une ligne par passage (matr x catégorie) x type_evenement :
      - Entrée dans la catégorie        : à date_debut_cat (tous les passages)
      - Départ du CSS                   : à date_fin_cat, si depart = 1
      - Sortie vers une autre catégorie : à date_fin_cat, si sortie_autre_cat = 1
    Un passage en cours n'a que son entrée.

    Colonnes additives (Power BI : SUM) : entree, depart, sortie_autre_cat.
    fin_mois / mois : mois de l'événement (axe propre à la table : les
    entrées remontent à annee_cohorte_min, avant le début de Calendrier).
*/

WITH POP AS (
    SELECT *
    FROM {{ ref("rrm_report_experience_categorie") }}
    WHERE est_population_entonnoir = 1
)

SELECT
    P.matr,
    P.cat_empl,
    P.cat_emp,
    P.corp_empl,
    P.lieu_trav,
    P.annee_cohorte,
    P.experience_tranche,
    V.type_evenement,
    V.date_evenement,
    EOMONTH(V.date_evenement) AS fin_mois,
    FORMAT(EOMONTH(V.date_evenement), 'yyyy-MM') AS mois,
    V.entree,
    V.depart,
    V.sortie_autre_cat,
    CASE WHEN V.depart = 1 THEN P.motif_depart END AS motif_depart
FROM POP AS P
CROSS APPLY (VALUES
    ('Entrée dans la catégorie', P.date_debut_cat, 1, 0, 0),
    ('Départ du CSS', P.date_fin_cat, 0, 1, 0),
    ('Sortie vers une autre catégorie', P.date_fin_cat, 0, 0, 1)
) AS V (type_evenement, date_evenement, entree, depart, sortie_autre_cat)
WHERE V.entree = 1
   OR (V.depart = 1 AND P.depart = 1)
   OR (V.sortie_autre_cat = 1 AND P.sortie_autre_cat = 1)
