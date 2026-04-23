from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import psycopg2





def get_conn():
    return psycopg2.connect(
        host="etl_postgres",
        database="airflow",
        user="airflow",
        password="airflow",
        port=5432
    )




def create_tables(**context):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            id SERIAL PRIMARY KEY,
            quantity INTEGER,
            price NUMERIC
        );
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sales_analytics (
            id SERIAL PRIMARY KEY,
            total_revenue NUMERIC,
            total_orders INTEGER,
            created_at TIMESTAMP DEFAULT NOW()
        );
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_orders_price
        ON orders(price);
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_sales_created_at
        ON sales_analytics(created_at);
    """)
    cur.execute("SELECT COUNT(*) FROM orders;")
    count = cur.fetchone()[0]
    if count == 0:
        cur.execute("""
            INSERT INTO orders (quantity, price) VALUES
            (2, 15.5),
            (1, 30.0),
            (5, 8.0),
            (3, 50.0),
            (4, 25.0);
        """)
    conn.commit()
    conn.close()

def extract(**context):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT quantity, price FROM orders;")
    data = [(int(row[0]), float(row[1])) for row in cur.fetchall()]
    conn.close()
    context["ti"].xcom_push(key="orders", value=data)

def transform(**context):
    import pandas as pd

    data = context["ti"].xcom_pull(task_ids="extract", key="orders")
    
    df = pd.DataFrame(data, columns=["quantity", "price"])
    df["revenue"] = df["quantity"] * df["price"]
    
    total_revenue = float(df["revenue"].sum())
    total_orders = len(df)
    
    context["ti"].xcom_push(key="kpi", value=[total_revenue, total_orders])










def load(**context):
    kpi = context["ti"].xcom_pull(task_ids="transform", key="kpi")
    total_revenue, total_orders = kpi[0], kpi[1]
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO sales_analytics (total_revenue, total_orders)
        VALUES (%s, %s)
    """, (total_revenue, total_orders))
    conn.commit()
    conn.close()

with DAG(
    dag_id="ecommerce_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["etl"]
) as dag:

    t0 = PythonOperator(task_id="create_tables", python_callable=create_tables)
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t0 >> t1 >> t2 >> t3









