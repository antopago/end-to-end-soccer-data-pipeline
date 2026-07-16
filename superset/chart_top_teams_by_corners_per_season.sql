select 
    matches_dw.season as Season,
    teams_dw.team_long_name as Team_Name,
    count (*) as Corners
from corners_dw
join teams_dw on corners_dw.team_api_id = teams_dw.team_api_id
join matches_dw on corners_dw.match_api_id = matches_dw.match_api_id
group by matches_dw.season, teams_dw.team_long_name
order by matches_dw.season asc, Corners desc;