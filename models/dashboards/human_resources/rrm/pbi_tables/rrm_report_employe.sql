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

      Nom complet   : segment « Employé(e) ».
      statut_emploi : statut au CSS (fact_rrm_retention) : Actif, Inactif
                      (encore un emploi actif, sans paie régulière) ou
                      Démission (plus aucun emploi actif). Sert à l'icône
                      de rrm_report_employe_emplois.
      dernier_evenement : événement le plus récent de l'employé
                      (fact_rrm_evenements) : Embauche, mouvement
                      ou Départ (segment « Dernier événement »). Un départ
                      est toujours le dernier événement (certaines dates de
                      départ anciennes précèdent l'embauche dans pai_hemp).
      port_attache  : port d'attache du dossier (pai_dos.lieu_trav), avec
                      le libellé de dim_mapper_workplace. Valeur actuelle,
                      non historisée (segment « Port d'attache »). Différent
                      du lieu de chaque emploi (pai_dos_empl.lieu_trav).

    Relations Power BI (matr) : rrm_report_periode_faits,
    rrm_report_periode_mensuel, rrm_report_employe_emplois,
    rrm_report_retention_annuelle.
*/

-- Dernier événement de chaque employé
WITH DERNIER_EV AS (
    SELECT
        EV.matr,
        EV.type_evenement,
        ROW_NUMBER() OVER (
            PARTITION BY EV.matr
            ORDER BY
                CASE WHEN EV.type_evenement = 'Départ' THEN 0 ELSE 1 END,
                EV.date_evenement DESC,
                CASE WHEN EV.type_evenement = 'Mouvement' THEN 0 ELSE 1 END
        ) AS rang
    FROM {{ ref("fact_rrm_evenements") }} AS EV
)

SELECT
    S.matr,
    CONCAT(dos.nom, ', ', dos.prnom) AS [Nom complet],
    S.statut_emploi,
    DEV.type_evenement AS dernier_evenement,
    COALESCE(WP.workplace_name, dos.lieu_trav, 'Non défini') AS port_attache

-- Période la plus récente du matricule (fact_rrm_retention)
FROM {{ ref("fact_rrm_retention") }} AS S

-- Exclut les matricules absents de dim_employees
INNER JOIN {{ ref("dim_employees") }} AS emp
    ON S.matr = emp.matr

-- Nom et prénom : retirés de dim_employees dans le core (v0.23.1)
INNER JOIN {{ ref("i_pai_dos") }} AS dos
    ON S.matr = dos.matr

-- Port d'attache : libellé de l'unité (mapper du CSS)
LEFT JOIN {{ ref("dim_mapper_workplace") }} AS WP
    ON dos.lieu_trav = WP.workplace

LEFT JOIN DERNIER_EV AS DEV
    ON S.matr = DEV.matr
    AND DEV.rang = 1

WHERE S.est_periode_recente_matr = 1
