import pandas as pd
from sqlalchemy import create_engine

print("🚀 ETL START")

# Extract
df = pd.read_csv('data/ecommerce.csv', encoding='ISO-8859-1')

print("Dataset loaded:", len(df))

# Transform
df = df.dropna()
df = df[df['Quantity'] > 0]
df['TotalPrice'] = df['Quantity'] * df['UnitPrice']

print("Data cleaned:", len(df))

# Load
engine = create_engine('postgresql://airflow:airflow@localhost:5433/airflow')

df.to_sql('sales', engine, if_exists='replace', index=False)

print("✅ ETL SUCCESS")
