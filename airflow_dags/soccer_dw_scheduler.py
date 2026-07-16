#import libraries

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
from sqlalchemy import create_engine, text 
import xml.etree.ElementTree as ET
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler


#scheduler setup
default_args = {
    'owner': 'Antonis', # owner                          
    'depends_on_past': False, # it can rerun                  
    'start_date': datetime(2026, 5, 20), #scheduler's start date      
    'retries': 1, #if error how many retries                              
    'retry_delay': timedelta(minutes=10), # time for retry      
}

#DAG setup
with DAG(
    'soccer_warehouse_incremental_loader', #GUI name at http://localhost:8080/dags/
    default_args=default_args, #arguments of DAG
    description='ETL scheduler for soccer_db to soccer_dw running every Tuesday',
    schedule='0 0 * * 2',  #shedule day and time
    catchup=False,     #Don't catch up past data
) as dag:
    #function for etl process
    def incremental_etl_process():
        #connect with create_engine to db
        engine = create_engine('mysql+pymysql://<DB_user>:<DB_password>@127.0.0.1/')
        
        #search only for 4 big championships and their id
        countries_query = """
            insert into soccer_dw.countries_dw
            select * from soccer_db.countries
            where name in ('England','Germany','Italy','Spain')
            and country_id not in (select country_id from soccer_dw.countries_dw);
            """
        #search only for new leagues according to country id
        leagues_query = """
            insert into soccer_dw.leagues_dw
            select * from soccer_db.leagues
            where country_id in (1729,7829,10257,21518)
            and league_id not in (select league_id from soccer_dw.leagues_dw);
            """
        #search only for new matches based on country name and max date 
        matches_query = """
            insert into soccer_dw.matches_dw
            select soccer_db.matches.* from soccer_db.matches
            join soccer_db.countries on soccer_db.matches.country_id = soccer_db.countries.country_id
            where countries.name in ('England','Germany','Italy','Spain')
            and matches.date > (SELECT MAX(date) from soccer_dw.matches_dw);
        """
        #search only for new teams of 4 countries based on team_api_id
        teams_query = """
            insert into soccer_dw.teams_dw
            select * from soccer_db.teams
            where team_api_id NOT IN (select team_api_id from soccer_dw.teams_dw)
            and country_id in (select country_id from soccer_dw.countries_dw)
            """
        #search only for new players based on team_api_id
        players_query = """
            insert into soccer_dw.players_dw
            select * from soccer_db.players
            where player_api_id NOT IN (select player_api_id from soccer_dw.players_dw)
            """
        #search only for new player_attributes based on player_api_id and max date of last data
        player_attributes_query = """
            insert into soccer_dw.player_attributes_dw
            select * from soccer_db.player_attributes
            where date > (select MAX(date) from soccer_dw.player_attributes_dw)
            and player_api_id in (select player_api_id from soccer_dw.players_dw);
            """
        #search only for new team_attributes based on team_api_id and max date of last data
        team_attributes_query = """
            insert into soccer_dw.team_attributes_dw
            select * from soccer_db.team_attributes
            where date > (select MAX(date) from soccer_dw.team_attributes_dw)
            and team_api_id in (select team_api_id from soccer_dw.teams_dw);
            """

        try:
            with engine.begin() as con: #begin sql transaction with rollback if anything happens
                #order in which DAG will execute the queries 
                result_countries = con.execute(text(countries_query))
                print(f"Sheduler runs succesfully!{result_countries.rowcount} rows affected")

                result_leagues = con.execute(text(leagues_query))
                print(f"Sheduler runs succesfully!{result_leagues.rowcount} rows affected")

                result_teams = con.execute(text(teams_query))
                print(f"Sheduler runs succesfully!{result_teams.rowcount} rows affected")

                result_players = con.execute(text(players_query))
                print(f"Sheduler runs succesfully!{result_players.rowcount} rows affected")

                result_matches = con.execute(text(matches_query))
                print(f"Sheduler runs succesfully!{result_matches.rowcount} rows affected")

                result_player_attributes = con.execute(text(player_attributes_query))
                print(f"Sheduler runs succesfully!{result_player_attributes.rowcount} rows affected")
     
                result_team_attributes = con.execute(text(team_attributes_query))
                print(f"Sheduler runs succesfully!{result_team_attributes.rowcount} rows affected")
     
                
        except Exception as e:
            print(f"Error:{e}") # print error if something fails and do nothing else

    #column goal from matches_dw table has its info in xml  
    #function to parse goals from xml data
    def parse_goals_task(**kwargs): #dictionary named kwargs for info
        #connect with create_engine to db
        engine = create_engine('mysql+pymysql://<DB_user>:<DB_password>@127.0.0.1/')
    
        #read matches_dw
        df_matches = pd.read_sql("SELECT match_api_id, goal FROM soccer_dw.matches_dw WHERE goal IS NOT NULL AND goal != ''", engine)
    
        goals_data = []
    
        for _, row in df_matches.iterrows():
            try:
                root = ET.fromstring(row['goal'])
                for value in root.findall('.//value'):
                    #filter only goals
                    if value.find('type') is not None and value.find('type').text == 'goal':
                        player_id = value.find('player1').text if value.find('player1') is not None else None
                        if player_id:
                            goals_data.append({
                                'match_api_id': row['match_api_id'],
                                'player_api_id': int(player_id)
                            })
    
            except:
                continue

        goals_df = pd.DataFrame(goals_data)
        goals_df.to_sql('goals_dw', engine, if_exists='replace', index=False) #create table goals_dw
        print(f"Parsing completed: {len(goals_df)} entries in goals_dw.")

    #respectively for the corners from the soccer_dw.matches._dw.corner
    def parse_corners_task(**kwargs):
        engine = create_engine('mysql+pymysql://<DB_user>:<DB_password>@127.0.0.1/')
        df_matches = pd.read_sql("SELECT match_api_id, corner FROM soccer_dw.matches_dw WHERE corner IS NOT NULL AND corner != ''", engine)
        
        corners_data = []
        for _, row in df_matches.iterrows():
            try:
                root = ET.fromstring(row['corner'])
                for value in root.findall('.//value'):
                    team_id= value.find('team').text if value.find('team') is not None else None
                    if team_id:
                           corners_data.append({
                                'match_api_id': row['match_api_id'],
                                'team_api_id': int(team_id)
                            })
            except:
                continue
        
        corners_df = pd.DataFrame(corners_data)
        corners_df.to_sql('corners_dw', engine, if_exists='replace', index=False) #create table corners_dw
        print(f"Parsing completed: {len(corners_df)} entries in corners_dw.")
    
    def find_wonderkids_scout():
        #connect to soccer_dw
        engine = create_engine('mysql+pymysql://<DB_user>:<DB_password>@127.0.0.1/')
    
        # 2. sql query: Use avg to take average numbers of player attributes
        query = """
        SELECT 
        p.player_name, 
        TIMESTAMPDIFF(YEAR, p.birthday, MAX(pa.date)) AS age,
        AVG(case when pa.attacking_work_rate = 'low' then 1
                 when pa.attacking_work_rate = 'medium' then 2
                 when pa.attacking_work_rate = 'high' then 3 else 2 end) as attacking_work_rate,
        AVG(case when pa.defensive_work_rate = 'low' then 1
                 when pa.defensive_work_rate = 'medium' then 2
                 when pa.defensive_work_rate = 'high' then 3 else 2 end) as defensive_work_rate,
        AVG(pa.finishing) AS finishing, 
        AVG(pa.dribbling) AS dribbling, 
        AVG(pa.short_passing) AS short_passing,
        AVG(pa.long_passing) AS long_passing,
        AVG(pa.sprint_speed) AS sprint_speed,
        AVG(pa.agility) AS agility,
        AVG(pa.stamina) AS stamina,
        AVG(pa.positioning) AS positioning
        FROM soccer_dw.players_dw p
        JOIN soccer_dw.player_attributes_dw pa ON p.player_api_id = pa.player_api_id
        WHERE TIMESTAMPDIFF(YEAR, p.birthday, pa.date) < 22 
        GROUP BY p.player_api_id;
        """
    
        df = pd.read_sql(query, engine)
    
        #Feature selection for unsupervised ML 
        features = [
        'age', 'attacking_work_rate', 'defensive_work_rate', 'finishing', 
        'dribbling', 'short_passing', 'long_passing', 'sprint_speed', 
        'agility', 'stamina', 'positioning'
        ]
    
        df[features] = df[features].fillna(df[features].mean())
    
        #Scaling & KMeans
        x = StandardScaler().fit_transform(df[features])
        kmeans = KMeans(n_clusters=8, random_state=42).fit(x)
        df['cluster'] = kmeans.labels_ #save results
    
        #Sum feature's numbers to total score  for every cluster
        val_cols = ['finishing', 'dribbling', 'short_passing', 'long_passing', 
                'sprint_speed', 'agility', 'stamina', 'positioning']
        df['total_score'] = df[val_cols].sum(axis=1)
    
        #Save table in soccer_dw
        df.to_sql('scouting_clusters_dw', engine, if_exists='replace', index=False, schema='soccer_dw')
        print("Kmeans completed!")

        #Cluster Profiling
        # Group by cluster to calculate mean metrics for auto-scouting
        cluster_stats = df.groupby('cluster')[['total_score', 'age', 'finishing', 'dribbling', 'short_passing']].mean()
    
        #Identify the best cluster by mean
        cluster_stats['efficiency_ratio'] = cluster_stats['total_score'] / cluster_stats['age']
    
        #get best cluster id
        best_cluster_id = cluster_stats['efficiency_ratio'].idxmax()
    
        #sort players of best cluster based on total score
        #sort players of best cluster based on total score
        best_cluster_players = df[df['cluster'] == best_cluster_id].sort_values(by='total_score', ascending=False)
    
        print(f"\nThe best cluster is: [Cluster no.{best_cluster_id}]")
        print("\n--- Top 10 wonderkids ---")
        print(best_cluster_players[['player_name']].head(10))

    run_etl_task = PythonOperator(task_id='run_incremental_etl',python_callable=incremental_etl_process)
    parse_task = PythonOperator(task_id='parse_goals_xml', python_callable=parse_goals_task)
    parse_corners_task = PythonOperator(task_id='parse_corners_xml', python_callable=parse_corners_task)
    run_kmeans_scouting = PythonOperator(task_id='run_kmeans_scouting',python_callable=find_wonderkids_scout)

    #execution order
    run_etl_task >> [parse_task, parse_corners_task,run_kmeans_scouting]









