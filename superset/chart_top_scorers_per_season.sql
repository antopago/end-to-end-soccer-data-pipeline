select
    matches_dw.season as Season,
    players_dw.player_name as Player_Name,
    count(*) as Goals
from goals_dw
join players_dw on goals_dw.player_api_id = players_dw.player_api_id
join matches_dw on goals_dw.match_api_id = matches_dw.match_api_id
WHERE 
    MONTH(matches_dw.date) between 9 and 12 
    OR MONTH(matches_dw.date) between 1 and 6
group by matches_dw.season, players_dw.player_name
order by matches_dw.season asc, Goals desc;