'''
=================================================
Milestone 3

Name  : Fernando Namora
Batch : RMT-051

This program is created to do automated transform and load data from PostgreSQL to Elasticsearch. The dataset that being used is dataset of e-commerce transactions detail from January 2023 - March 2024.
=================================================
'''

# main libraries for airflow scheduler
from airflow.models import DAG
from airflow.operators.python import PythonOperator

# import toolkit to connect with postgres:
from sqlalchemy import create_engine
import utils.database_config as db_config # to fetch the configuration -- kindly use own configurations

# basic libraries:
from datetime import datetime, timedelta
import pandas as pd

# elasticsearch libraries:
from elasticsearch import Elasticsearch, helpers


'''
For this DAG, there are three nodes that do automation of the process:
    1. Fetch_from_Postgresql : the process for the raw data to be fetched from Postgresql
    2. Data_Cleaning : the cleaning process of the raw data that fetched earlier
    3. Post_to_Elasticsearch : the post process for cleaned data to Elasticsearch
'''


# 1. define main function for "Fetch_from_Postgresql"
def fetch_from_postgre(table_name='table_m3', data_name='P2M3_fernando_namora_data'):
    '''
    This function is to fetched the raw data from Postgresql that earlier loaded into Postgresql. 
    
    First, create connection to postgresql, with the engine created with sqlalchemy library. 
    The configuration details such as user, password, host, port, and dbname are use each respective users 
    that defined inside airflow image. By default, the creator put the configuration file in 
    directory './dags/utils/database_config.py'.
    
    After that, the raw data from Postgresql with table name "table_name" is fetched and stored in DataFrame 
    variable. Finally, the dataframe is to be saved into CSV file with name "<data_name>_raw.csv" in './dags/' 
    directory.
    
    Args:
        table_name : table name contains raw data that earlier loaded in Postgresql, 
                     by default is name 'table_m3',
        data_name  : name of the raw data to be loaded from postgre, by default use 
                     name "P2M3_fernando_namora_data"
    Return: (none)
        The raw dataframe is saved into CSV file with format name "<data_name>_raw.csv". 
        Therefore, by default name will saved "P2M3_fernando_namora_data_raw.csv" into './dags/' directory

    Example of use: (because we will use default arguments)
    fetch_from_postgre() -> resulted file "P2M3_fernando_namora_data_raw.csv" saved into './dags/' directory
    '''

    # first, create connection engine to postgresql that created by image in airflow
    user = db_config.params['POSTGRES_USER'] # kindly use own respective configuration db env
    password = db_config.params['POSTGRES_PASSWORD']
    dbname = db_config.params['POSTGRES_DB']
    host = db_config.params['POSTGRES_HOST']
    port = db_config.params['POSTGRES_PORT']
    connection = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}" # connection with sqlalchemy to create engine
    engine = create_engine(connection)

    # second, fetch the data from postgresql with table name "table_name" into DataFrame `df`
    query = f"SELECT * FROM public.{table_name}" # fetch all rows and all columns
    df = pd.read_sql(query, engine)

    # error handling if the data that fetched from postgre is turned out to be empty
    if df.empty:
        raise ValueError('No data fetched from PostgreSQL')

    # finally, store the dataframe into CSV file
    df.to_csv(f'/opt/airflow/dags/{data_name}_raw.csv', index=False) # not insert index table as new column
    engine.dispose() # close engine
    print(f'The raw data already fetched from Postgresql and saved in "/opt/airflow/dags/{data_name}_raw.csv"')


# 2. define function for "Data Cleaning"
def clean_data(data_name='P2M3_fernando_namora_data'):
    '''
    This function is for clean the raw data into clean data CSV. The raw data that will be used 
    is the one that previously fetched from postgresql, and saved into file in directory
    '/opt/airflow/dags/<data_name>_raw.csv'. 

    First, the data is load from CSV into pandas DataFrame. A new column "Order_Group_ID" is created to represent 
    the parent order identifier. The existing "Order_ID" column follows the format "ORD_xxxxxx-n", where the suffix 
    (-n) represents the nth product from a single order. By extracting the base ID before the suffix, "Order_Group_ID" 
    allows aggregation and analysis at the order level instead of the line-item level only.

    Additionally, the column "Date" also changed the type into datetime.

    After that, the cleaning process contains three basic cleaning process:
        1. Remove data duplicates (duplicates here mean exactly same data across all columns)
        2. Columns normalization includes:
            - lower case all column names
            - change space between names into "_"
            - remove trailing spaces/tabs/symbols
        3. Handle missing values on column "Product_Category", "Unit_Price", "Quantity", "Total_Amount", 
           "Payment_Method", "Session_Duration_Minutes", and "Pages_Viewed"

    Finally, the cleaned data is to be saved in the same directory the raw data is load.

    Args:
        data_name: name of the data to be loaded and cleaned, by default use "P2M3_fernando_namora_data", 
                   later, the file will be loaded is the raw data "P2M3_fernando_namora_data_raw.csv"
    
    Return: (none)
        The cleaned dataframe is saved into CSV file with format name "<data_name>_clean.csv". 
        Therefore, by default name will saved "P2M3_fernando_namora_data_clean.csv" into './dags/' directory
    
    Example of use: (because we will use default arguments)
    clean_data() -> resulted file "P2M3_fernando_namora_data_clean.csv" saved into './dags/' directory
    '''
    
    df = pd.read_csv(f'/opt/airflow/dags/{data_name}_raw.csv') # fetched the raw data from previous directory after fetched
    df['Order_Group_ID'] = df.Order_ID.apply(lambda x: x.split('-')[0]) # created "Order_Group_ID" column that only fetch parts before "-" symbol

    # reorder the columns for readability
    col_list = df.columns.to_list()[:-1] # all except the new "Order_Group_ID" column
    col_list.insert(1, 'Order_Group_ID') # insert in the 2nd position
    df = df[col_list] # new columns order

    # change column "Date" to datetime
    df['Date'] = pd.to_datetime(df['Date'])

    # cleaning 1: remove data duplicates
    df = df.drop_duplicates().reset_index(drop=True)

    # cleaning 2: columns normalization
    df.columns = df.columns.str.lower() # lower case all columns
    df.columns = df.columns.str.strip() # remove leading or trailing whitespaces
    df.columns = df.columns.str.replace(r'[^\w\s]', '', regex=True) # remove all non-alphanumeric characters such as symbol, emoji, etc, but keep spaces
    df.columns = df.columns.str.replace(r'\s+', '_', regex=True) # replace one or more whitespaces into "_"
    df.columns = df.columns.str.strip('_') # remove leading or trailing underscores
    
    # cleaning 3: handle missing values
    # we will input the missing values with clear value that noticeable for further analysis
    df['product_category'].fillna('Unknown', inplace=True) # fill with 'Unknown'
    df['unit_price'].fillna(0, inplace=True) # fill with 0, because unit price should not be 0 or negative
    df['quantity'].fillna(0, inplace=True) # fill with 0, because quantity should not be 0 or negative
    df['total_amount'].fillna(0, inplace=True) # fill with 0, because total amount should not be 0 or negative
    df['payment_method'].fillna('Unknown', inplace=True) # fill with 'Unknown'
    df['session_duration_minutes'].fillna(0, inplace=True) # fill with 0, because it should not be 0 or negative
    df['pages_viewed'].fillna(0, inplace=True) # fill with 0, because it should not be 0 or negative

    # final process is save the clean data to the same directory '/opt/airflow/dags/'
    df.to_csv(f'/opt/airflow/dags/{data_name}_clean.csv', index=False) # not insert index table as new column
    print(f'The cleaned data already saved in "/opt/airflow/dags/{data_name}_clean.csv"')


# 3. define function for "Post_to_Elasticsearch"
def post_to_elastic(data_name='P2M3_fernando_namora_data', chunk_size=10, index_name='index_m3'):
    '''
    This function is to post cleaned data into Elasticsearch database within same docker compose with this DAG.

    Args:
        data_name  : name of the cleaned data that previously saved with name "<data_name>_clean.csv", 
                     by default it will be from "P2M3_fernando_namora_data_clean.csv",
        chunk_size : number of documents in one chunk sent to Elasticsearch, by default 10 docs per one chunk,
        index_name : name of the index when the data posted into Elasticsearch, by default is name 'index_m3'
    
    Return: (none)
        The cleaned data "<data_name>_clean.csv" earlier is posted into Elasticsearch database by bulk method.

    Example of use: (because we will use default arguments)
    post_to_elastic() -> resulted 'index_m3' is created (if not exists) and data from "P2M3_fernando_namora_data_clean.csv" 
                         posted into Elasticsearch
    '''

    # define elasticsearch localhost -- in docker is elasticsearch not localhost
    es = Elasticsearch("http://elasticsearch:9200")

    # fetch the cleaned data from previous step into DataFrame
    df = pd.read_csv(f'/opt/airflow/dags/{data_name}_clean.csv')

    # define action
    actions = [
        {
            '_index' : index_name, # use index_name
            '_id' : i + 1, # assign id with looping -- this id also to prevent add duplicate data after few runs
            '_source' : {
                # iterate across all columns in df
                col : df[col][i] for col in df.columns
            }
        } for i in range(df.shape[0]) # all records with iterate over number of rows
    ]

    response = helpers.bulk(es, actions, chunk_size=chunk_size) # bulk response with defined chunk_size
    print(response)
    print('The data already posted into Elasticsearch database')


# define args for DAG such as schedule start date, and owner name
default_args= {
    'owner': 'Fernando Namora',
    # start date is Saturday, 2 November 2024, 9:00
    'start_date': datetime(2024, 11, 2, 9, 0, 0) - timedelta(hours=7), # GMT+7 (WIB)
    'retries': 2,'retry_delay': timedelta(minutes=2) # set 2 retries and delay for retries per minutes
}

# define DAG
with DAG(
    "Trendyee_data_pipeline",
    description='Trendyee End-to-end Data Pipeline',
    # schedule interval every 10th minutes, for minute 10 - 30, 
    # past hour 9 (9:10, 9:20, 9:30), and every Saturday
    # but, since the timezone used is WIB (GMT+7), we will use as past hour 2 instead of 9
    schedule_interval='10-30/10 2 * * 6', # Saturday, 2:10, 2:20, 2:30 -> in WIB 9:10, 9:20, 9:30
    default_args=default_args # use previous args defined
) as dag:
    
    # task 1: fetch data from Postgresql
    fetch_from_postgresql = PythonOperator(
        task_id='Fetch_from_Postgresql',
        python_callable=fetch_from_postgre
    )
    
    # task 2: clean data
    data_cleaning = PythonOperator(
        task_id='Data_Cleaning',
        python_callable=clean_data
    )
    
    # task 3: post to elasticsearch
    post_to_elasticsearch = PythonOperator(
        task_id='Post_to_Elasticsearch',
        python_callable=post_to_elastic
    )

    fetch_from_postgresql >> data_cleaning >> post_to_elasticsearch