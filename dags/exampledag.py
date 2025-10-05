

from airflow.sdk import Asset, dag, task
from pendulum import datetime
import os 
import requests
import pandas as pd 
from dotenv import load_dotenv
import duckdb


load_dotenv()
COINGECKO_URL = os.getenv("COINGECKO_URL", "https://api.coingecko.com/api/v3/coins/markets")




@dag(schedule=None, 
    start_date=datetime(2025, 10, 5), 
    catchup=False, 
    tags=["crypto", "etl", "api"],
    description="ETL Pipeline crypto"
)

def crypto_etl_dag():
    data = extract_data()
    transformed_data = transform_data(data)
    load_data(transformed_data)

@task
def extract_data():
    print(f"Extraction depuis URL: {COINGECKO_URL}")
    
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 10,
        "page": 1,
        "sparkline": False,
    }
    
    try:
        r = requests.get(COINGECKO_URL, params=params, timeout=30)
        r.raise_for_status() 
        data = r.json()    
        print(f"Données extraites: {len(data)} cryptomonnaies")
        return data
        
    except requests.exceptions.RequestException as e:
        print(f"Erreur lors de l'extraction: {e}")
        raise
    except Exception as e:
        print(f"Erreur inattendue: {e}")
        raise

@task
def transform_data(data):
    print(f"Transformation de {len(data)} enregistrements")
    
    try:
        df = pd.DataFrame(data)
        print(f"Colonnes disponibles: {list(df.columns)}")
        

        columns_to_drop = ['image', 'roi']
        existing_columns = [col for col in columns_to_drop if col in df.columns]
        if existing_columns:
            df = df.drop(existing_columns, axis=1)
            print(f"Colonnes supprimées: {existing_columns}")
        

        if 'current_price' in df.columns:
            df["price_eur"] = df["current_price"] * 0.93
            print("Colonne price_eur ajoutée")
        
        print(f"Transformation terminée: {len(df)} lignes, {len(df.columns)} colonnes")
        return df
        
    except Exception as e:
        print(f"Erreur lors de la transformation: {e}")
        raise


@task
def load_data(df):
    print(f"Chargement de {len(df)} enregistrements dans DuckDB")
    
    try:
        conn = duckdb.connect('crypto_data.db')
        
        conn.execute("DROP TABLE IF EXISTS crypto_data")
        
        conn.execute("CREATE TABLE crypto_data AS SELECT * FROM df")
        
        
        conn.close()
        
    except Exception as e:
        print(f"error{e}")
        raise


crypto_etl_dag()



