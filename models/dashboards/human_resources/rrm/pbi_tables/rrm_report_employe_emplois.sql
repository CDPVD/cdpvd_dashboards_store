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
{{ config(alias="rrm_report_employe_emplois") }}

/*
    Liste nominative du tableau de bord RRM (page Mouvement des employés) :
    TOUS les emplois, actuels et passés, des employés. Aucune période :
    le segment Période et les autres segments choisissent les personnes
    (mesure Power BI « Filtre liste nominative », par matricule), puis la
    liste montre l'historique complet de chacune.

    Source : fact_rrm_emplois_historique (périodes d'emploi de pai_hemp),
    lignes commencées au plus tard aujourd'hui.

    Grain : une ligne par matricule x emploi (ref_empl), résumé à aujourd'hui :
      situation  : motif de fin (dernière ligne = ETAT C), sinon Terminé
                   (dernière ligne active terminée) ou En cours.
      date_debut : première entrée en service (ligne active) dans l'emploi.
      date_fin   : fin de la dernière ligne active (veille de l'ETAT C si la
                   ligne active est restée ouverte) ; NULL si en cours.
      corps, unité, statut, % du poste, heures : dernière ligne active
                   (libellés de dim_mapper_job_group / dim_mapper_workplace du core).
      etat       : ETAT de la dernière ligne.

    employe : icône de statut au CSS (rrm_report_employe.statut_emploi)
      + nom + matricule, pour la ligne repliée de la matrice.
    Relation Power BI : matr -> rrm_report_employe.matr.
*/

WITH LIGNES AS (
    SELECT
        CAST(GETDATE() AS date) AS p_fin,
        E.*,
        -- ordre = 1 : ligne la plus récente
        ROW_NUMBER() OVER (
            PARTITION BY E.matr, E.ref_empl ORDER BY E.ordre
        ) AS rang_dernier,
        ROW_NUMBER() OVER (
            PARTITION BY E.matr, E.ref_empl, E.est_fin ORDER BY E.ordre
        ) AS rang_type
    FROM {{ ref("fact_rrm_emplois_historique") }} AS E
    WHERE E.date_debut <= CAST(GETDATE() AS date)
),

-- Résumé de l'emploi porté sur chaque ligne (dernière ligne active)
RESUME AS (
    SELECT
        L.*,
        MIN(CASE WHEN L.est_fin = 0 THEN L.date_debut END) OVER (PARTITION BY L.matr, L.ref_empl) AS debut_emploi,
        MAX(CASE WHEN L.est_fin = 0 THEN 1 ELSE 0 END) OVER (PARTITION BY L.matr, L.ref_empl) AS a_actif,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.date_fin END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_date_fin,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.corp_empl END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_corp_empl,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.lieu_trav END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_lieu_trav,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.stat_eng END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_stat_eng,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.pourc_post END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_pourc_post,
        MAX(CASE WHEN L.est_fin = 0 AND L.rang_type = 1 THEN L.nb_hre_sem END) OVER (PARTITION BY L.matr, L.ref_empl) AS act_nb_hre_sem
    FROM LIGNES AS L
)

SELECT
    R.matr,
    CONCAT(
        CASE EMP.statut_emploi
            WHEN 'Actif' THEN N'🟢 '
            WHEN 'Inactif' THEN N'🟡 '
            WHEN 'Démission' THEN N'🔴 '
            ELSE ''
        END,
        EMP.[Nom complet]
    ) AS employe,
    R.ref_empl,
    CASE
        WHEN R.est_fin = 1
            THEN COALESCE(NULLIF(LTRIM(SUBSTRING(R.etat, CHARINDEX(' - ', R.etat) + 3, 200)), ''), R.etat)
        WHEN R.act_date_fin <= R.p_fin THEN 'Terminé'
        ELSE 'En cours'
    END AS situation,
    R.debut_emploi AS date_debut,
    COALESCE(
        R.act_date_fin,
        CASE WHEN R.est_fin = 1 AND R.a_actif = 1 THEN DATEADD(DAY, -1, R.date_debut) END
    ) AS date_fin,
    -- Libellés des dimensions du core ; code seul quand il n'y est pas
    COALESCE(DC.job_group + ' - ' + DC.job_group_description, R.act_corp_empl) AS corp_empl,
    COALESCE(DU.workplace_name, R.act_lieu_trav) AS lieu_trav,
    R.act_stat_eng AS stat_eng,
    R.etat,
    R.act_pourc_post AS pourc_post,
    R.act_nb_hre_sem AS nb_hre_sem

FROM RESUME AS R

LEFT JOIN {{ ref("dim_mapper_job_group") }} AS DC
    ON R.act_corp_empl = DC.job_group

LEFT JOIN {{ ref("dim_mapper_workplace") }} AS DU
    ON R.act_lieu_trav = DU.workplace

-- Nom et statut au CSS ; exclut les matricules absents de dim_employees
INNER JOIN {{ ref("rrm_report_employe") }} AS EMP
    ON R.matr = EMP.matr

-- Dernière ligne de l'emploi
WHERE R.rang_dernier = 1
