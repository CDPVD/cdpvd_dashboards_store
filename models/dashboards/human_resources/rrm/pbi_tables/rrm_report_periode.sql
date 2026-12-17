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
    Valeurs du segment « Période » du tableau de bord RRM. Une ligne par
    période de la seed periodes (propre à chaque CSS : fichier
    seeds/marts/human_ressources/periodes.csv du projet cssXX), lue
    comme une fenêtre de temps dans le passé : 12-24 mois = événements
    survenus il y a 1 à 2 ans.

    date_debut : photo de l'effectif initial = fin du mois, mois_max mois
                 avant le dernier mois de fact_rrm_effectif_mensuel.
    date_fin   : photo de l'effectif final = mois_min mois avant ce dernier
                 mois (mois_min = 0 : dernier mois, donc aujourd'hui).
    mois_max est limité à dashboards.rrm.nb_mois_historique (historique de fact_rrm_effectif_mensuel ;
    test tests/rrm/periodes_valides.sql).
    Les événements comptés sont ceux dont fin_mois est dans ]date_debut, date_fin].

    Mois = durée de la fenêtre (mois_max - mois_min) ; facteur
    d'annualisation des taux = 12 / Mois. Ordre = ordre de la seed (tri
    du segment). La colonne garde le nom technique periode / [Période]
    dans les tables.

    Textes (remplacent des mesures DAX) : periode_affichee, titres des
    graphiques et de la liste nominative, texte_annualisation (info-bulles
    roulement et mouvement). Mois en français (FORMAT fr-CA).
*/

WITH FIN AS (
    SELECT MAX(fin_mois) AS date_fin
    FROM {{ ref("fact_rrm_effectif_mensuel") }}
),

PERIODES AS (
    SELECT
        periode,
        ordre,
        mois_min,
        mois_max
    FROM {{ ref("periodes") }}
),

BASE AS (
    SELECT
        T.periode AS [Période],
        T.ordre AS Ordre,
        T.mois_max - T.mois_min AS Mois,
        EOMONTH(F.date_fin, -T.mois_max) AS date_debut,
        EOMONTH(F.date_fin, -T.mois_min) AS date_fin,
        CAST(12 AS FLOAT) / (T.mois_max - T.mois_min) AS facteur_annualisation
    FROM PERIODES AS T
    CROSS JOIN FIN AS F
)

-- Textes du rapport qui ne dépendent que de la période (titres, info-bulles)
SELECT
    B.*,
    X.periode_affichee,
    CONCAT(N'Embauches, départs et mouvements par mois', X.periode_affichee) AS titre_embauches_departs_mouvements,
    CONCAT(N'Liste nominative des emplois', X.periode_affichee) AS titre_liste_nominative,
    CASE
        WHEN B.Mois <> 12
            THEN CONCAT(N'× 12/', B.Mois, N' : période de ', B.Mois, N' mois ramenée sur 12 mois')
        ELSE N'Période de 12 mois : aucun ajustement'
    END AS texte_annualisation,
    -- Seuil des petits groupes (variable dashboards.rrm.seuil_petit_groupe) :
    -- même valeur sur toutes les lignes, lue par la mesure DAX Seuil petit groupe
    {{ rrm_var("seuil_petit_groupe", 10) }} AS seuil_petit_groupe
FROM BASE AS B
CROSS APPLY (
    -- « — octobre 2026 à décembre 2026 (0-3 mois) » : premier mois après la
    -- photo initiale, au mois de la photo finale
    SELECT CONCAT(
        N' — ', FORMAT(EOMONTH(B.date_debut, 1), 'MMMM yyyy', 'fr-CA'),
        N' à ', FORMAT(B.date_fin, 'MMMM yyyy', 'fr-CA'),
        N' (', B.[Période], N')'
    ) AS periode_affichee
) AS X
