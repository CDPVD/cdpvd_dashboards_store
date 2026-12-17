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
        alias="rrm_report_periode_employe",
        post_hook=[
            core_dashboards_store.create_clustered_index(
                "{{ this }}", ["cle_periode_matr"], unique=True
            )
        ]
    )
}}

/*
    Dernier événement de chaque employé PENDANT la période (segment
    « Dernier événement » de la page Mouvement des employés).

    Grain : une ligne par période x employé présent dans
    rrm_report_periode_faits ou rrm_report_periode_mensuel.

      dernier_evenement_periode : dernier événement compté dans les cartes
            de la période (lignes Embauche / Départ / mouvement de
            rrm_report_periode_faits) ; un départ l'emporte toujours, sinon
            le plus récent (mouvement avant embauche le même jour).
            « - » : présent sans changement pendant la période.
      date_dernier_evenement_periode : date de cet événement.
      statut_fin_periode : Actif (dans l'effectif à date_fin), Parti
            (départ du CSS au plus tard à date_fin) ou Inactif (ni l'un ni
            l'autre : encore un emploi actif, hors de l'effectif régulier).
            Icône de la liste nominative (mesure « Statut (période) »).

    Relations Power BI : cle_periode_matr (BIGINT, macro rrm_cle_periode_matr)
    -> rrm_report_periode_faits et
    rrm_report_periode_mensuel (cle_periode_matr), un à plusieurs.
*/

WITH P AS (
    SELECT * FROM {{ ref("rrm_report_periode") }}
),

EMPLOYES AS (
    SELECT periode, matr FROM {{ ref("rrm_report_periode_faits") }}
    UNION
    SELECT periode, matr FROM {{ ref("rrm_report_periode_mensuel") }}
),

-- Événements comptés dans les cartes, avec leur date réelle
EVENEMENTS AS (
    SELECT DISTINCT
        F.periode,
        F.matr,
        F.type_ligne AS type_evenement,
        EV.date_evenement
    FROM {{ ref("rrm_report_periode_faits") }} AS F
    INNER JOIN P
        ON P.[Période] = F.periode
    INNER JOIN {{ ref("fact_rrm_evenements") }} AS EV
        ON EV.matr = F.matr
        AND EV.type_evenement = F.type_ligne
        AND EV.fin_mois > P.date_debut
        AND EV.fin_mois <= P.date_fin
    WHERE F.embauche = 1 OR F.depart = 1 OR F.mouvement = 1
),

-- Statut à la fin de la période (photo de l'effectif final, date_fin)
FINAUX AS (
    SELECT DISTINCT P.[Période] AS periode, EM.matr
    FROM P
    INNER JOIN {{ ref("fact_rrm_effectif_mensuel") }} AS EM
        ON EM.fin_mois = P.date_fin
),

PARTIS AS (
    SELECT DISTINCT P.[Période] AS periode, EV.matr
    FROM P
    INNER JOIN {{ ref("fact_rrm_evenements") }} AS EV
        ON EV.type_evenement = 'Départ'
        AND EV.fin_mois <= P.date_fin
),

DERNIER AS (
    SELECT
        periode,
        matr,
        type_evenement,
        date_evenement,
        ROW_NUMBER() OVER (
            PARTITION BY periode, matr
            ORDER BY
                CASE WHEN type_evenement = 'Départ' THEN 0 ELSE 1 END,
                date_evenement DESC,
                CASE WHEN type_evenement = 'Mouvement' THEN 0 ELSE 1 END
        ) AS rang
    FROM EVENEMENTS
)

SELECT
    {{ rrm_cle_periode_matr("E.periode", "E.matr") }} AS cle_periode_matr,
    E.periode,
    E.matr,
    COALESCE(D.type_evenement, '-') AS dernier_evenement_periode,
    D.date_evenement AS date_dernier_evenement_periode,
    -- Actif : dans l'effectif à la fin de la période ; Parti : départ du CSS
    -- au plus tard à la fin de la période ; Inactif : ni l'un ni l'autre
    -- (encore un emploi actif, mais hors de l'effectif régulier)
    CASE
        WHEN F.matr IS NOT NULL THEN 'Actif'
        WHEN PA.matr IS NOT NULL THEN 'Parti'
        ELSE 'Inactif'
    END AS statut_fin_periode
FROM EMPLOYES AS E
LEFT JOIN DERNIER AS D
    ON D.periode = E.periode
    AND D.matr = E.matr
    AND D.rang = 1
LEFT JOIN FINAUX AS F
    ON F.periode = E.periode
    AND F.matr = E.matr
LEFT JOIN PARTIS AS PA
    ON PA.periode = E.periode
    AND PA.matr = E.matr
