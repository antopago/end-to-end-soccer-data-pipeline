use soccer_db;

#Define all PKs with descriptive names 
alter table players change id player_id bigint not null; #change of name to....
alter table players add primary key (player_id);
alter table countries change id country_id bigint not null;
alter table countries add primary key (country_id);
alter table leagues change id league_id bigint not null;
alter table leagues add primary key (league_id);
alter table teams change id team_id bigint not null;
alter table teams add primary key (team_id);
alter table player_attributes change id player_attributes_id bigint not null;
alter table player_attributes add primary key (player_attributes_id);
alter table matches change id match_id bigint not null;
alter table matches add primary key (match_id);
alter table team_attributes change id team_attributes_id bigint not null;
alter table team_attributes add primary key (team_attributes_id);


#Creating a relationship model 

#--------------Table players--------------------
# tables players - countries N <--> M


create table players_countries (
	player_id bigint not null,
    country_id bigint not null,
    primary key (player_id,country_id),
    foreign key (player_id) references players (player_id),
    foreign key (country_id) references countries (country_id)
    );

# tables players - leagues N <--> M


create table players_leagues (
	player_id bigint not null,
    league_id bigint not null,
    primary key (player_id,league_id),
    foreign key (player_id) references players (player_id),
    foreign key (league_id) references leagues (league_id)
    );



# table players - matches N <--> M

create table players_matches (
	player_id bigint not null,
    match_id bigint not null,
    primary key (player_id,match_id),
    foreign key (player_id) references players (player_id),
    foreign key (match_id) references matches (match_id)
    );

# table players - player attributes 1 --> N
# The column 'player_api_id` must be declared as unique in order to create a foreign key 
alter table players
add unique (player_api_id);
alter table player_attributes 
add foreign key (player_api_id) references players (player_api_id);

 
 # Table players - teams N <--> M
create table players_teams (
	player_id bigint not null,
    team_id bigint not null,
    primary key (player_id,team_id),
    foreign key (player_id) references players (player_id),
    foreign key (team_id) references teams (team_id)
    );


#--------------Table countries--------------------
# table countries - leagues 1 --> Ν

alter table leagues 
add foreign key (country_id) references countries (country_id);

# table countries - matches 1 --> Ν

alter table matches 
add foreign key (country_id) references countries (country_id);

# pinakas countries - teams 1 --> Ν
# first, a column named `country_id` must be created in the `teams` table and get filles with data 
alter table teams
add column country_id bigint;
UPDATE teams t
JOIN (
    SELECT DISTINCT home_team_api_id, country_id 
    FROM matches
) m ON t.team_api_id = m.home_team_api_id
SET t.country_id = m.country_id;

ALTER TABLE teams 
add FOREIGN KEY (country_id) REFERENCES countries(country_id);



#--------------Table leagues--------------------
# table leagues - matches 1 --> Ν
 
alter table matches
add foreign key (league_id) references leagues (league_id);

# table leagues - teams 1 --> Ν
# first, a column named `league_id` must be created in the `teams` table and get filles with data 

alter table teams
add column league_id bigint;

UPDATE teams t
JOIN (
    SELECT DISTINCT home_team_api_id, league_id 
    FROM matches
) m ON t.team_api_id = m.home_team_api_id
SET t.league_id = m.league_id;

alter table teams
add Foreign Key (league_id) references leagues (league_id);


#--------------Table teams--------------------
 # table teams- matches 1 ---> N with 2 FK away και home team api id
 # first 
 CREATE UNIQUE INDEX idx_team_api_unique ON teams(team_api_id);
 
 alter table matches
 add foreign key (home_team_api_id) references teams(team_api_id);
 
 alter table matches
 add foreign key (away_team_api_id) references teams(team_api_id);
 
 # table teams- team_attributes 1 --> N with FK team api id
 alter table team_attributes
 add foreign key (team_api_id) references teams(team_api_id);
 



