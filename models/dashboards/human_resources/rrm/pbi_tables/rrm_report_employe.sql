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
        alias="rrm_report_employe",
        post_hook=[
            core_dashboards_store.create_clustered_index(
                "{{ this }}", ["matr"], unique=True
            )
        ]
    )
}}

/*
    Dimension Employé(e) : une ligne par employé du RRM (matr).

      Nom complet   : segment de recherche de la liste nominative.
      statut_emploi : statut au CSS (fact_rrm_retention) : Actif, Inactif
                      (encore un emploi actif, sans paie régulière) ou
                      Démission (plus aucun emploi actif). Sert à l'icône
                      de rrm_report_periode_emplois.
      categorie_actuelle : catégorie actuelle (premier chiffre du corps
                      d'emploi), ou dernière catégorie pour un départ.
      anciennete_tranche (+ _ordre) : ancienneté au CSS, du premier DATE_ENG
                      à aujourd'hui (Actif) ou à la fin de la dernière
                      période (Inactif, Démission).
      experience_mois / experience_tranche (+ _ordre) : expérience dans
                      categorie_actuelle, depuis l'entrée dans la catégorie,
                      interruptions exclues, jusqu'à aujourd'hui (Actif) ou
                      à la fin de la dernière période.
      motif_depart  : motif du départ du CSS (Démission seulement).
      Ces colonnes viennent de rrm_report_experience_categorie
      (est_categorie_actuelle = 1, une ligne par matr).

      dernier_evenement : événement le plus récent de l'employé
                      (fact_rrm_evenements) : Embauche, Mouvement vertical
                      ou Départ. Un départ est toujours le dernier événement
                      (certaines dates de départ anciennes précèdent
                      l'embauche dans pai_hemp).
      date_dernier_evenement, depuis_evenement_mois / _tranche (+ _ordre) :
                      date de cet événement et temps écoulé jusqu'à
                      aujourd'hui (stg_rrm_parametres.aujourdhui), en mois
                      complets, et sa tranche (0-3 mois, 3-5 mois, ...).

    Relations Power BI (matr) : rrm_report_periode_faits,
    rrm_report_periode_mensuel, rrm_report_periode_emplois,
    rrm_report_pont_effectif, rrm_report_cohorte_embauche.
*/

-- Dernier événement de chaque employé
WITH DERNIER_EV AS (
    SELECT
        EV.matr,
        EV.type_evenement,
        EV.date_evenement,
        ROW_NUMBER() OVER (
            PARTITION BY EV.matr
            ORDER BY
                CASE WHEN EV.type_evenement = 'Départ' THEN 0 ELSE 1 END,
                EV.date_evenement DESC,
                CASE WHEN EV.type_evenement = 'Mouvement vertical' THEN 0 ELSE 1 END
        ) AS rang
    FROM {{ ref("fact_rrm_evenements") }} AS EV
)

SELECT
    S.matr,
    CONCAT(dos.nom, ', ', dos.prnom) AS [Nom complet],
    S.statut_emploi,
    EC.cat_emp AS categorie_actuelle,
    EC.anciennete_tranche,
    EC.anciennete_tranche_ordre,
    EC.experience_mois,
    EC.experience_tranche,
    EC.experience_tranche_ordre,
    EC.motif_depart,
    DEV.type_evenement AS dernier_evenement,
    DEV.date_evenement AS date_dernier_evenement,
    A.depuis_mois AS depuis_evenement_mois,
    TD.tranche AS depuis_evenement_tranche,
    TD.ordre AS depuis_evenement_tranche_ordre

-- Période la plus récente du matricule (fact_rrm_retention)
FROM {{ ref("fact_rrm_retention") }} AS S

-- Exclut les matricules absents de dim_employees
INNER JOIN {{ ref("dim_employees") }} AS emp
    ON S.matr = emp.matr

-- Nom et prénom : retirés de dim_employees dans le core (v0.23.1)
INNER JOIN {{ ref("i_pai_dos") }} AS dos
    ON S.matr = dos.matr

-- Catégorie actuelle (ou dernière) : ancienneté et expérience
LEFT JOIN {{ ref("rrm_report_experience_categorie") }} AS EC
    ON S.matr = EC.matr
    AND EC.est_categorie_actuelle = 1

CROSS JOIN {{ ref("stg_rrm_parametres") }} AS PAR

LEFT JOIN DERNIER_EV AS DEV
    ON S.matr = DEV.matr
    AND DEV.rang = 1

OUTER APPLY (
    -- Mois complets : 15 janv. -> 14 mars = 1 mois, 15 janv. -> 15 mars = 2 mois
    SELECT
        DATEDIFF(MONTH, DEV.date_evenement, PAR.aujourdhui)
        - CASE WHEN DAY(PAR.aujourdhui) < DAY(DEV.date_evenement) THEN 1 ELSE 0 END
        AS depuis_mois
) AS A

LEFT JOIN {{ ref("dim_rrm_tranche_duree") }} AS TD
    ON A.depuis_mois >= TD.mois_min
    AND (TD.mois_max IS NULL OR A.depuis_mois < TD.mois_max)

WHERE S.est_periode_recente_matr = 1
