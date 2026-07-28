from airflow import DAG 
import pendulum
from datetime import datetime, timedelta
from api.video_stats import get_playlistID, get_videoID,extract_video_data, save_to_json
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


from datawarehouse.dwh import staging_table , core_table 
from dataquality.soda import yt_elt_data_quality

local_tz= pendulum.timezone('Indian/Antananarivo')

default_args = {
    "owner": "dataegineers",
    "depends_on_past" : False,
    "email_on_failure" : False,
    "email_on_retry" : False,
    "email": "alerts@dataengineers.com",
    "max_active_runs":1,
    "dagrun_timeout":timedelta(hours=1),
    "start_date":datetime(2025,1,1, tzinfo=local_tz)

}

staging_schema = 'staging'
core_schema= 'core'

with DAG(
    dag_id= "produce_json",
    default_args = default_args,
    description="DAG to produce file with raw data",
    schedule= "0 14 * * *",
    catchup= False,
) as dag_produce:
    
    #define task
    playlist_id = get_playlistID()
    video_id = get_videoID(playlist_id)
    extracted = extract_video_data(video_id)
    save_to_json_task = save_to_json(extracted)

    trigger_update_db = TriggerDagRunOperator(
        task_id = 'trigger_update_db',
        trigger_dag_id = 'update_db',
    )
    
    #define dependancies
    playlist_id >> video_id >> extracted >> save_to_json_task >> trigger_update_db


with DAG(
    dag_id= "update_db",
    default_args = default_args,
    description="DAG to process json file and insert data into both staging and core",
    schedule= None,
    catchup= False,
) as dag_update:
    
    #define task
    update_staging = staging_table()
    update_core = core_table()

    trigger_data_quality= TriggerDagRunOperator(
        task_id = 'trigger_data_quality',
        trigger_dag_id = 'data_quality',
    )

     #define dependancies
    update_staging >> update_core >> trigger_data_quality



with DAG(
    dag_id= "data_quality",
    default_args = default_args,
    description="DAG to check data quality on both layers in the db",
    schedule= None,
    catchup= False,
) as dag:
    
    #define task
    soda_validate_staging = yt_elt_data_quality(staging_schema)
    soda_validate_core = yt_elt_data_quality(core_schema)

     #define dependancies
    soda_validate_staging >> soda_validate_core 

