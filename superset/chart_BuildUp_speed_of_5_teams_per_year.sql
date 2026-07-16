select
    Year(team_attributes_dw.date) as Year,
    teams_dw.team_long_name as team_name,
    team_attributes_dw.buildUpPlaySpeed as Speed_of_buildup
from team_attributes_dw
join teams_dw on team_attributes_dw.team_api_id = teams_dw.team_api_id
where team_attributes_dw.team_api_id in (8634, 8633, 10260, 8564, 9823)
ORDER BY team_attributes_dw.date ASC;