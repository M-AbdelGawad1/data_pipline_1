from airflow.sdk import dag,task 
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.providers.postgres.hooks.postgres import PostgresHook
       
       
       
table_creation="""
create table if not exists wazirX (
symbol varchar(50),
            base_asset VARCHAR(50),
            quote_asset VARCHAR(50),
            open_Price DECIMAL(18,8),
            low_Price DECIMAL(18,8),
            high_Price DECIMAL(18,8)  
            )
"""


@dag 
def pipeline() : 
     
    create_table= SQLExecuteQueryOperator(
          task_id='create_table',
          conn_id='postgres',
          sql=table_creation

     )



    @task.sensor(poke_interval=30,timeout=300)
    def is_api_avilable():
        import requests 
        url = "https://api.wazirx.com/sapi/v1/tickers/24hr"
        response=requests.get(url)
        if response.status_code == 200 :
            condition= True
            data = response.json()
        else :
            condition =False 
            data = None
        return PokeReturnValue(is_done=condition,xcom_value=data)
    


    @task
    def extract_data(data):
     result = []
     for item in data:
        result.append({
            "symbol": item['symbol'],
            "base_asset": item["baseAsset"],
            "quote_asset": item["quoteAsset"],
            "open_Price": float(item["openPrice"]),
            "low_Price": float(item["lowPrice"]),
            "high_Price": float(item["highPrice"])
        })
     return result

    

    @task
    def to_csv(wazirx) :
        import csv 
        with open('/tmp/apiwazirx.csv','w',newline='')as f :
            writer=csv.DictWriter(f,fieldnames=wazirx[0].keys())
            writer.writeheader()
            writer.writerows(wazirx)


    @task
    def store_data():
        hook = PostgresHook(postgres_conn_id="postgres")
        hook.copy_expert(
            sql="COPY wazirX FROM STDIN WITH CSV HEADER",
            filename="/tmp/apiwazirx.csv"
        )    



    api_data = is_api_avilable()
    extracted = extract_data(api_data)
    csv_file = to_csv(extracted)
    store = store_data()

    create_table >> api_data >> extracted >> csv_file >> store
 

pipeline()