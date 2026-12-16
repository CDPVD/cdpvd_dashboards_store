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
select
    fiche,
    nom,
    pnom,
    code_perm,
    sexe,
    date_naiss as date_naissance,
    nom_pere,
    pnom_pere,
    nom_mere,
    pnom_mere,
    nom_tuteur,
    pnom_tuteur,
    adr_electr_pere,
    adr_electr_mere,
    adr_electr_tuteur,
    org,
    langue_mater,
    langue_maison,
    code_lieu_naiss_pere_n,
    code_lieu_naiss_mere_n,
    repondant_pere,
    code_lieu_naiss_ele_n,
    code_lieu_naiss_ele,
    lieu_naiss
from {{ var("database_gpi") }}.dbo.gpm_e_ele