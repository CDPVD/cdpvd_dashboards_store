{#
    Expérience du RRM dans une catégorie d'emploi, en mois, à une date donnée.

    Expérience = somme des périodes d'emploi principal régulier
    (fact_rrm_retention) du matricule dans la catégorie (cat_empl : premier
    chiffre du corps d'emploi), comptées jusqu'à date_ref ; les
    interruptions entre les périodes sont exclues. Elle repart de zéro dans
    une nouvelle catégorie (mouvement vertical), mais reprend le cumul si
    l'employé revient dans une catégorie déjà occupée.
    Mois = jours / 30.4375, arrondi à l'inférieur.

    Retourne une sous-requête scalaire (0 si aucune période avant date_ref).

    Utilisée par fact_rrm_effectif_mensuel et fact_rrm_evenements
    (colonne experience_tranche, avec dim_rrm_tranche_duree).
#}

{% macro rrm_experience_mois(matr, cat_empl, date_ref) %}
    (
        -- Jours par période calculés dans une table dérivée : SQL Server
        -- refuse un SUM qui mélange une référence externe (date_ref) et
        -- des colonnes de la sous-requête (erreur 8124).
        SELECT CAST(FLOOR(COALESCE(SUM(RXJ.jours), 0) / 30.4375) AS INT)
        FROM (
            SELECT DATEDIFF(
                DAY,
                RX.date_debut,
                CASE WHEN RX.date_fin < {{ date_ref }} THEN RX.date_fin ELSE {{ date_ref }} END
            ) AS jours
            FROM {{ ref("fact_rrm_retention") }} AS RX
            WHERE RX.matr = {{ matr }}
              AND RX.cat_empl = {{ cat_empl }}
              AND RX.date_debut <= {{ date_ref }}
        ) AS RXJ
    )
{%- endmacro %}
