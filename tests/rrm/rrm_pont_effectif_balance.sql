/*
    Le pont de l'effectif doit balancer : pour chaque période et chaque
    catégorie, SUM(variation) du pont = effectif final de
    rrm_report_periode_faits. Retourne les écarts (0 ligne = succès).
*/

{{ config(tags=["rrm"]) }}

WITH PONT AS (
    SELECT periode, ISNULL(cat_emp, '') AS cat_emp, SUM(variation) AS effectif_final_pont
    FROM {{ ref("rrm_report_pont_effectif") }}
    GROUP BY periode, ISNULL(cat_emp, '')
),

FAITS AS (
    SELECT periode, ISNULL(cat_emp, '') AS cat_emp, SUM(effectif_final) AS effectif_final_faits
    FROM {{ ref("rrm_report_periode_faits") }}
    GROUP BY periode, ISNULL(cat_emp, '')
)

SELECT
    COALESCE(P.periode, F.periode) AS periode,
    COALESCE(P.cat_emp, F.cat_emp) AS cat_emp,
    P.effectif_final_pont,
    F.effectif_final_faits
FROM PONT AS P
FULL OUTER JOIN FAITS AS F
    ON P.periode = F.periode
    AND P.cat_emp = F.cat_emp
WHERE ISNULL(P.effectif_final_pont, 0) <> ISNULL(F.effectif_final_faits, 0)
