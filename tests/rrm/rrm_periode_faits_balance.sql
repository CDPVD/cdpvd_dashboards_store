{{ config(tags=["rrm"]) }}

/*
    Les cartes de la page Mouvements du personnel doivent balancer, pour
    chaque période et sous tout segment Corps / Unité / Tranche :
      initial + embauches - départs - autres sorties + autres entrées
      + changements internes = final
    et la rétention doit partir des mêmes départs :
      initial - départs parmi l'effectif initial = retenus.
    Retourne les lignes en erreur.
*/

WITH F AS (
    SELECT * FROM {{ ref("rrm_report_periode_faits") }}
),

BALANCE AS (
    SELECT
        'balance' AS controle,
        periode, corp_empl, lieu_trav, anciennete_tranche,
        SUM(effectif_initial) + SUM(embauche) - SUM(depart)
            - SUM(autre_sortie) + SUM(autre_entree) + SUM(variation_interne)
            - SUM(effectif_final) AS ecart
    FROM F
    GROUP BY periode, corp_empl, lieu_trav, anciennete_tranche
),

INITIAUX AS (
    SELECT DISTINCT periode, matr FROM F WHERE effectif_initial = 1
),

RETENTION AS (
    SELECT
        'retention' AS controle,
        F.periode,
        CAST(NULL AS NVARCHAR(50)) AS corp_empl,
        CAST(NULL AS NVARCHAR(50)) AS lieu_trav,
        CAST(NULL AS NVARCHAR(50)) AS anciennete_tranche,
        SUM(F.effectif_initial)
            - SUM(CASE WHEN F.depart = 1 AND I.matr IS NOT NULL THEN 1 ELSE 0 END)
            - SUM(F.retenu) AS ecart
    FROM F
    LEFT JOIN INITIAUX AS I ON I.periode = F.periode AND I.matr = F.matr
    GROUP BY F.periode
)

SELECT * FROM BALANCE WHERE ecart <> 0
UNION ALL
SELECT * FROM RETENTION WHERE ecart <> 0
