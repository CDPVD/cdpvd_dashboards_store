{#
    Clé entière (BIGINT) période x employé du RRM.

    Relie rrm_report_periode_faits et rrm_report_periode_mensuel à
    rrm_report_periode_employe dans Power BI. Une clé entière se compresse
    mieux qu'un texte « période|matricule » et ne laisse pas voir le
    matricule (mode anonyme du gabarit).

    Les deux valeurs sont converties en NVARCHAR avant le hachage : un
    VARCHAR et un NVARCHAR de même texte ne donnent pas les mêmes octets,
    donc pas la même clé. Collision très improbable (64 bits) ; le test
    unique de rrm_report_periode_employe.cle_periode_matr la détecterait.

    Utilisée par rrm_report_periode_faits, rrm_report_periode_mensuel et
    rrm_report_periode_employe : garder la même expression partout.
#}

{% macro rrm_cle_periode_matr(periode, matr) %}
    CAST(HASHBYTES('SHA2_256', CONCAT(CAST({{ periode }} AS NVARCHAR(100)), N'|', CAST({{ matr }} AS NVARCHAR(50)))) AS BIGINT)
{%- endmacro %}
