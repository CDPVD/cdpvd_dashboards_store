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
        alias="rrm_report_periode_faits",
        post_hook=[
            core_dashboards_store.create_clustered_index(
                "{{ this }}", ["periode", "type_ligne", "matr"]
            )
        ]
    )
}}

/*
    Indicateurs de période du tableau de bord RRM (page Mouvements du personnel),
    calculés d'avance pour chaque période de rrm_report_periode.

    Grain : une ligne par période x employé x type_ligne :
      - Effectif initial : en emploi à date_debut (attributs à date_debut).
            retenu = 1 si aucun départ compté dans la carte Départs pour
            la période, peu importe la catégorie, l'unité ou le statut à
            date_fin. Effectif initial - départs parmi eux = retenus.
      - Effectif final   : en emploi à date_fin (attributs à date_fin).
      - Embauche / Départ / Mouvement : événement de
            fact_rrm_evenements dont fin_mois est dans ]date_debut, date_fin]
            (attributs à la date de l'événement), limité à la population
            de l'effectif : un départ compte si l'employé était dans
            l'effectif initial ou a été embauché pendant la période ; une
            embauche compte si l'employé est dans l'effectif final ou est
            parti pendant la période.
      - Autre sortie / Autre entrée : ce qui reste pour que
            initial + embauches - départs - autres sorties + autres entrées
            = final, calculé par employé : autre sortie = retenu absent de
            l'effectif final (encore un emploi actif, sans paie régulière :
            « Inactif ») ; autre entrée = présent à la fin sans être retenu
            ni embauché (retour). Attributs de l'effectif initial (sortie)
            ou final (entrée).
      - Changement interne : écart restant au grain employé x corps x unité x
            tranche d'ancienneté x tranche d'expérience (attributs différents entre le début, les
            événements et la fin). Somme nulle par employé ; fait balancer
            les cartes quand un segment Corps / Unité / Tranche est actif.

    Colonnes additives (Power BI : SUM) :
      effectif_initial, effectif_final, effectif_moyen (= (initial + final) / 2),
      embauche, depart, mouvement, retenu, autre_sortie, autre_entree,
      variation_interne (+/-),
      est_effectif_initial (0/1, non additive : filtre des mesures),
      depart_annualise / mouvement_annualise (x 12 / nb_mois).
      depart_effectif_initial + depart_apres_embauche = depart ;
      autre_sortie_effectif_initial (sans paie régulière parmi l'effectif initial).
    Taux de roulement = SUM(depart_annualise) / SUM(effectif_moyen), etc.
    Balance (tous filtres) : SUM(effectif_initial) + SUM(embauche)
      - SUM(depart) - SUM(autre_sortie) + SUM(autre_entree)
      + SUM(variation_interne) = SUM(effectif_final).
*/

WITH P AS (
    SELECT * FROM {{ ref("rrm_report_periode") }}
),

EM AS (
    SELECT * FROM {{ ref("fact_rrm_effectif_mensuel") }}
),

-- Événements de la période (fin_mois dans ]date_debut, date_fin])
EV_P AS (
    SELECT P.[Période] AS periode, P.facteur_annualisation, EV.*
    FROM P
    INNER JOIN {{ ref("fact_rrm_evenements") }} AS EV
        ON EV.fin_mois > P.date_debut
        AND EV.fin_mois <= P.date_fin
),

-- Présents à la photo initiale / finale de chaque période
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

-- Départs comptés dans la carte Départs parmi l'effectif initial : ceux-là
-- seuls rendent un employé non retenu (initial - départs comptés = retenus).
PARTIS AS (
    SELECT DISTINCT D.periode, D.matr
    FROM DEPARTS_P AS D
    INNER JOIN INITIAUX AS I ON I.periode = D.periode AND I.matr = D.matr
),

LIGNES AS (
    -- Effectif initial
    SELECT
        P.[Période] AS periode,
        EM.matr,
        'Effectif initial' AS type_ligne,
        EM.corp_empl,
        EM.lieu_trav,
        EM.anciennete_tranche, EM.experience_tranche,
        1 AS effectif_initial,
        0 AS effectif_final,
        0 AS embauche,
        0 AS depart,
        0 AS mouvement,
        CASE WHEN PA.matr IS NULL THEN 1 ELSE 0 END AS retenu,
        0 AS autre_sortie,
        0 AS autre_entree,
        0 AS variation_interne,
        CAST(NULL AS NVARCHAR(10)) AS motif_depart_code,
        CAST(NULL AS NVARCHAR(200)) AS motif_depart,
        P.facteur_annualisation
    FROM P
    INNER JOIN EM ON EM.fin_mois = P.date_debut
    LEFT JOIN PARTIS AS PA
        ON PA.periode = P.[Période]
        AND PA.matr = EM.matr

    UNION ALL

    -- Effectif final
    SELECT
        P.[Période],
        EM.matr,
        'Effectif final',
        EM.corp_empl,
        EM.lieu_trav,
        EM.anciennete_tranche, EM.experience_tranche,
        0, 1, 0, 0, 0, 0, 0, 0, 0,
        NULL,
        NULL,
        P.facteur_annualisation
    FROM P
    INNER JOIN EM ON EM.fin_mois = P.date_fin

    UNION ALL

    -- Événements de la période, limités à la population de l'effectif :
    --   Départ   : présent dans l'effectif initial, ou embauché pendant la
    --              période (les départs de personnel non régulier sont exclus)
    --   Embauche : présent dans l'effectif final, ou parti pendant la période
    --   Mouvement : tous
    SELECT
        EV.periode,
        EV.matr,
        EV.type_evenement,
        EV.corp_empl,
        EV.lieu_trav,
        EV.anciennete_tranche, EV.experience_tranche,
        0, 0,
        CASE WHEN EV.type_evenement = 'Embauche' THEN 1 ELSE 0 END,
        CASE WHEN EV.type_evenement = 'Départ' THEN 1 ELSE 0 END,
        CASE WHEN EV.type_evenement = 'Mouvement' THEN 1 ELSE 0 END,
        0, 0, 0, 0,
        EV.motif_depart_code,
        EV.motif_depart,
        EV.facteur_annualisation
    FROM EV_P AS EV
    LEFT JOIN INITIAUX AS I ON I.periode = EV.periode AND I.matr = EV.matr
    LEFT JOIN FINAUX AS F ON F.periode = EV.periode AND F.matr = EV.matr
    LEFT JOIN EMBAUCHES_P AS EB ON EB.periode = EV.periode AND EB.matr = EV.matr
    LEFT JOIN DEPARTS_P AS DP ON DP.periode = EV.periode AND DP.matr = EV.matr
    WHERE EV.type_evenement = 'Mouvement'
       OR (EV.type_evenement = 'Départ' AND (I.matr IS NOT NULL OR EB.matr IS NOT NULL))
       OR (EV.type_evenement = 'Embauche' AND (F.matr IS NOT NULL OR DP.matr IS NOT NULL))
),

-- Écart par employé : final - initial - embauches + départs
-- (> 0 : autre entrée, < 0 : autre sortie)
ECART_MATR AS (
    SELECT
        periode,
        matr,
        SUM(effectif_final) - SUM(effectif_initial) - SUM(embauche) + SUM(depart) AS ecart,
        MAX(facteur_annualisation) AS facteur_annualisation
    FROM LIGNES
    GROUP BY periode, matr
    HAVING SUM(effectif_final) - SUM(effectif_initial) - SUM(embauche) + SUM(depart) <> 0
),

AUTRES AS (
    -- Autre sortie : attributs de l'effectif initial ; pour une personne
    -- embauchée pendant la période puis sortie sans départ (absente de
    -- l'effectif initial), attributs de l'embauche. Sans ce repli, la
    -- sortie était perdue et réapparaissait en « changement interne ».
    SELECT
        E.periode, E.matr, 'Autre sortie' AS type_ligne,
        L.corp_empl, L.lieu_trav, L.anciennete_tranche, L.experience_tranche,
        0 AS effectif_initial, 0 AS effectif_final, 0 AS embauche,
        0 AS depart, 0 AS mouvement, 0 AS retenu,
        -E.ecart AS autre_sortie, 0 AS autre_entree, 0 AS variation_interne,
        CAST(NULL AS NVARCHAR(10)) AS motif_depart_code,
        CAST(NULL AS NVARCHAR(200)) AS motif_depart,
        E.facteur_annualisation
    FROM ECART_MATR AS E
    CROSS APPLY (
        SELECT TOP 1 L0.corp_empl, L0.lieu_trav, L0.anciennete_tranche, L0.experience_tranche
        FROM LIGNES AS L0
        WHERE L0.periode = E.periode AND L0.matr = E.matr
          AND L0.type_ligne IN ('Effectif initial', 'Embauche')
        ORDER BY CASE WHEN L0.type_ligne = 'Effectif initial' THEN 0 ELSE 1 END
    ) AS L
    WHERE E.ecart < 0

    UNION ALL

    -- Autre entrée : attributs de l'effectif final
    SELECT
        E.periode, E.matr, 'Autre entrée',
        L.corp_empl, L.lieu_trav, L.anciennete_tranche, L.experience_tranche,
        0, 0, 0, 0, 0, 0,
        0, E.ecart, 0,
        NULL, NULL,
        E.facteur_annualisation
    FROM ECART_MATR AS E
    INNER JOIN LIGNES AS L
        ON L.periode = E.periode AND L.matr = E.matr
        AND L.type_ligne = 'Effectif final'
    WHERE E.ecart > 0
),

-- Changements internes : écart restant au grain employé x attributs
INTERNES AS (
    SELECT
        periode, matr, 'Changement interne' AS type_ligne,
        corp_empl, lieu_trav, anciennete_tranche, experience_tranche,
        0 AS effectif_initial, 0 AS effectif_final, 0 AS embauche,
        0 AS depart, 0 AS mouvement, 0 AS retenu,
        0 AS autre_sortie, 0 AS autre_entree,
        SUM(effectif_final) - SUM(effectif_initial) - SUM(embauche) + SUM(depart)
            + SUM(autre_sortie) - SUM(autre_entree) AS variation_interne,
        CAST(NULL AS NVARCHAR(10)) AS motif_depart_code,
        CAST(NULL AS NVARCHAR(200)) AS motif_depart,
        MAX(facteur_annualisation) AS facteur_annualisation
    FROM (
        SELECT periode, matr, corp_empl, lieu_trav, anciennete_tranche, experience_tranche,
            effectif_initial, effectif_final, embauche, depart,
            autre_sortie, autre_entree, facteur_annualisation
        FROM LIGNES
        UNION ALL
        SELECT periode, matr, corp_empl, lieu_trav, anciennete_tranche, experience_tranche,
            effectif_initial, effectif_final, embauche, depart,
            autre_sortie, autre_entree, facteur_annualisation
        FROM AUTRES
    ) AS T
    GROUP BY periode, matr, corp_empl, lieu_trav, anciennete_tranche, experience_tranche
    HAVING SUM(effectif_final) - SUM(effectif_initial) - SUM(embauche) + SUM(depart)
            + SUM(autre_sortie) - SUM(autre_entree) <> 0
),

TOUTES AS (
    SELECT * FROM LIGNES
    UNION ALL
    SELECT * FROM AUTRES
    UNION ALL
    SELECT * FROM INTERNES
)

SELECT
    {{ rrm_cle_periode_matr("T.periode", "T.matr") }} AS cle_periode_matr,
    T.periode,
    T.matr,
    type_ligne,
    corp_empl,
    lieu_trav,
    anciennete_tranche, experience_tranche,
    effectif_initial,
    effectif_final,
    CAST((effectif_initial + effectif_final) / 2.0 AS FLOAT) AS effectif_moyen,
    embauche,
    depart,
    mouvement,
    retenu,
    autre_sortie,
    autre_entree,
    variation_interne,
    CAST(depart * facteur_annualisation AS FLOAT) AS depart_annualise,
    CAST(mouvement * facteur_annualisation AS FLOAT) AS mouvement_annualise,
    motif_depart_code,
    motif_depart,
    -- 1 si l'employé est dans l'effectif initial de la période (sur toutes
    -- ses lignes) : sépare les « départs » de l'effectif initial des
    -- « embauchés partis », et les sans paie régulière retenus
    CASE WHEN I.matr IS NOT NULL THEN 1 ELSE 0 END AS est_effectif_initial,
    -- Sous-totaux additifs (remplacent les CALCULATE sur est_effectif_initial
    -- des mesures descriptives) : départs de l'effectif initial / départs
    -- après une embauche de la période / sans paie régulière de l'effectif initial
    CASE WHEN I.matr IS NOT NULL THEN depart ELSE 0 END AS depart_effectif_initial,
    CASE WHEN I.matr IS NULL THEN depart ELSE 0 END AS depart_apres_embauche,
    CASE WHEN I.matr IS NOT NULL THEN autre_sortie ELSE 0 END AS autre_sortie_effectif_initial
FROM TOUTES AS T
LEFT JOIN INITIAUX AS I
    ON I.periode = T.periode
    AND I.matr = T.matr
