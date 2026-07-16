select 
    matches_dw.season as season,
    leagues_dw.name as league_name,
    count(*) as total_goals
from goals_dw
join matches_dw on goals_dw.match_api_id = matches_dw.match_api_id
join leagues_dw on matches_dw.league_id = leagues_dw.league_id
group by matches_dw.season, leagues_dw.name
order by season asc, total_goals desc;