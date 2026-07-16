SELECT 
    player_name as Player_Name,
    age as Age,
    round(total_score,0) as Score
from soccer_dw.scouting_clusters_dw
where cluster = (
    select cluster 
    from soccer_dw.scouting_clusters_dw
    group by cluster
    order by avg(total_score / age) desc
    LIMIT 1)
order by Score DESC;