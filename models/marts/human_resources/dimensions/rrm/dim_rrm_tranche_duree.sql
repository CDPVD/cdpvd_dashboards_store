{{ config(materialized='table') }}

/*
    Tranches de durée d'emploi, en mois complets : [mois_min, mois_max[
    (mois_max vide = sans limite). Lues dans la seed tranches_duree, propre
    à chaque CSS (seeds/marts/human_ressources/tranches_duree.csv du projet
    cssXX). Les tranches doivent se suivre sans trou ni chevauchement à
    partir de 0 (test tests/rrm/rrm_tranches_duree_valides.sql) : une durée
    hors tranche ferait disparaître l'employé de l'effectif.
    Utilisée par fact_rrm_retention, fact_rrm_evenements et
    fact_rrm_effectif_mensuel (tranches d'ancienneté et d'expérience).
*/

SELECT
    ordre,
    tranche,
    mois_min,
    mois_max
FROM {{ ref("tranches_duree") }}
