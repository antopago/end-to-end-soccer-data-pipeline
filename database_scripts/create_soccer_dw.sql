drop database if exists soccer_dw;
Create database soccer_dw;
use soccer_dw;

#### table matches_dw ######
#create mirror table matches for the data warehouse
#with initial load of data
create table soccer_dw.matches_dw as
select soccer_db.matches.* from soccer_db.matches
join soccer_db.countries on soccer_db.matches.country_id = soccer_db.countries.country_id
where countries.name in ('England','Germany','Italy','Spain')
and matches.season in ('2010/2011', '2011/2012', '2012/2013', '2013/2014');

alter table soccer_dw.matches_dw add PRIMARY KEY (match_id);

#### table matches_dw ######
#create mirror table leagues for the data warehouse
#using connection column league_id
create table soccer_dw.leagues_dw as
select * from soccer_db.leagues
where soccer_db.leagues.league_id in (select distinct league_id from soccer_dw.matches_dw);

alter table soccer_dw.leagues_dw add PRIMARy key (league_id);

#### table players_matches_dw ######
#create mirror table players_matches_dw for the data warehouse
#using connection column match_id according to matches_dw.match_id

create table soccer_dw.players_matches_dw as
select * from soccer_db.players_matches 
where match_id in (select match_id from soccer_dw.matches_dw);

alter table soccer_dw.players_matches_dw add PRIMARY key (player_id,match_id);


#### table players_dw ######
#create mirror table players for the data warehouse
#using connection column player_id

create table soccer_dw.players_dw as
select * from soccer_db.players
where player_api_id in (select distinct player_api_id from soccer_db.player_attributes
WHERE date <= '2014-06-30 23:59:59');

alter table soccer_dw.players_dw add PRIMARy key (player_id);


#### table player_attributes_dw ######
#create mirror table player_attributes for the data warehouse
#using connection column player_api_id from players_dw.player_api_id

create table soccer_dw.player_attributes_dw as 
select * from soccer_db.player_attributes
where player_api_id in (select player_api_id from soccer_dw.players_dw)
and date >= '2010-07-01 00:00:00'
and date <= '2014-06-30 23:59:59';
#last match of the season
alter table soccer_dw.player_attributes_dw add primary key (player_attributes_id);


#### table countries_dw ######
#create mirror table countries for the data warehouse
#using connection column country_id from leagues_dw.league.id

create table soccer_dw.countries_dw as 
select * from soccer_db.countries
where country_id in (select distinct country_id from soccer_dw.matches_dw);

alter table soccer_dw.countries_dw add PRIMARY key (country_id);


#### table teams_dw ######
#create mirror table teams for the data warehouse
#using connection column team_api_id from matches_dw.home_team_api_id or matches_dw.away_team_api_id

create table soccer_dw.teams_dw as 
select * from soccer_db.teams
where team_api_id in (select home_team_api_id from soccer_dw.matches_dw
union
select away_team_api_id from soccer_dw.matches_dw);

alter table soccer_dw.teams_dw add primary key (team_id);


#### table team_attributes_dw ######
#create mirror table team_attributes for the data warehouse
#using connection column team_api_id from teams_dw.team_api_id

create table soccer_dw.team_attributes_dw as 
select * from soccer_db.team_attributes
where team_api_id in (select team_api_id from soccer_dw.teams_dw)
and date <= '2014-06-30 23:59:59'
and date >= '2010-07-01 00:00:00'; 
#last match of season

alter table soccer_dw.team_attributes_dw add primary key (team_attributes_id);


#### table players_countries_dw ######
#create mirror table players_countries for the data warehouse
#using connection columns country_id and player_id 

create table soccer_dw.players_countries_dw as
select * from soccer_db.players_countries 
where country_id in (select country_id from soccer_dw.countries_dw)
and player_id in (select player_id from soccer_dw.players_dw);

alter table soccer_dw.players_countries_dw add primary key (country_id,player_id);


#### table players_leagues_dw ######
#create mirror table players_leagues for the data warehouse
#using connection columns league_id and player_id 

create table soccer_dw.players_leagues_dw as
select * from soccer_db.players_leagues 
where league_id in (select league_id from soccer_dw.leagues_dw)
and player_id in (select player_id from soccer_dw.players_dw);

alter table soccer_dw.players_leagues_dw add primary key (league_id,player_id);


#### table players_teams_dw ######
#create mirror table players_teams for the data warehouse
#using connection columns team_id and player_id 

create table soccer_dw.players_teams_dw as
select * from soccer_db.players_teams 
where team_id in (select team_id from soccer_dw.teams_dw)
and player_id in (select player_id from soccer_dw.players_dw);

alter table soccer_dw.players_teams_dw add primary key (team_id,player_id);

###### FK for tables ######

#players_dw - player_attributes_dw
create unique index idx_player_api_unique_dw ON soccer_dw.players_dw(player_api_id);
alter table soccer_dw.player_attributes_dw
add foreign key (player_api_id) references soccer_dw.players_dw(player_api_id);


#countries_dw -> leagues_dw - teams_dw - matches_dw
alter table soccer_dw.leagues_dw
add foreign key (country_id) REFERENCES soccer_dw.countries_dw(country_id);

alter table soccer_dw.teams_dw
add foreign key (country_id) REFERENCES soccer_dw.countries_dw(country_id);

alter table soccer_dw.matches_dw
add foreign key (country_id) REFERENCES soccer_dw.countries_dw(country_id);


#leagues_dw - matches_dw
alter table soccer_dw.matches_dw
add foreign key (league_id) REFERENCES soccer_dw.leagues_dw(league_id);

#leagues_dw - teams_dw
alter table soccer_dw.teams_dw
add foreign key (league_id) references soccer_dw.leagues_dw(league_id);


#teams_dw - team_attributes_dw
create unique index idx_team_api_id_unique_dw ON soccer_dw.teams_dw(team_api_id);
alter table soccer_dw.team_attributes_dw
add foreign key (team_api_id) REFERENCES soccer_dw.teams_dw(team_api_id);

#teams_dw - matches_dw
alter table soccer_dw.matches_dw
add foreign key (home_team_api_id) references soccer_dw.teams_dw(team_api_id);
 
alter table soccer_dw.matches_dw
add foreign key (away_team_api_id) references soccer_dw.teams_dw(team_api_id);


#players_countries_dw
alter table soccer_dw.players_countries_dw
add foreign key (player_id) references soccer_dw.players_dw(player_id);

alter table soccer_dw.players_countries_dw
add foreign key (country_id) references soccer_dw.countries_dw(country_id);


#players_leagues_dw
alter table soccer_dw.players_leagues_dw
add foreign key (player_id) references soccer_dw.players_dw(player_id);

alter table soccer_dw.players_leagues_dw
add foreign key (league_id) references soccer_dw.leagues_dw(league_id);


#players_matches_dw
alter table soccer_dw.players_matches_dw
add foreign key (player_id) references soccer_dw.players_dw(player_id);

alter table soccer_dw.players_matches_dw
add foreign key (match_id) references soccer_dw.matches_dw(match_id);


#players_teams_dw
alter table soccer_dw.players_teams_dw
add foreign key (player_id) references soccer_dw.players_dw(player_id);

alter table soccer_dw.players_teams_dw
add foreign key (team_id) references soccer_dw.teams_dw(team_id);
