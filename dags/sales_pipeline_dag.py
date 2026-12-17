"""Airflow DAG that validates sales records and prints a sales summary."""

import os
from decimal import Decimal

import pymysql
from airflow.sdk import dag, task
from pendulum import datetime as pendulum_datetime

DAG_ID = "sales_pipeline_dag"


def get_mysql_connection():
    """Connect to sales_db using environment variables.

    The existing Astro project provides WAREHOUSE_MYSQL_* credentials to the
    Airflow containers. If MYSQL_* variables are not set in the container,
    fall back to those existing credentials and use sales_db as the database.
    """
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST")
        or os.getenv("WAREHOUSE_MYSQL_HOST", "127.0.0.1"),
        port=int(
            os.getenv("MYSQL_PORT")
            or os.getenv("WAREHOUSE_MYSQL_PORT", "3306")
        ),
        user=os.getenv("MYSQL_USER")
        or os.getenv("WAREHOUSE_MYSQL_USER", "warehouse_app"),
        password=os.getenv("MYSQL_PASSWORD")
        or os.getenv("WAREHOUSE_MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "sales_db"),
        charset="utf8mb4",
        connect_timeout=10,
    )


@dag(
    dag_id=DAG_ID,
    start_date=pendulum_datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["sales", "learning"],
)
def sales_pipeline_dag():
    @task
    def check_mysql_connection():
        connection = get_mysql_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT DATABASE(), VERSION()")
                database_name, mysql_version = cursor.fetchone()
            print(
                f"MySQL connection successful. "
                f"Database: {database_name}, server version: {mysql_version}"
            )
        finally:
            connection.close()

    @task
    def validate_sales_records():
        connection = get_mysql_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT COUNT(*) FROM sales")
                record_count = int(cursor.fetchone()[0])
            print(f"Total sales records found: {record_count}")
            if record_count == 0:
                raise ValueError("No records found in the sales table.")
            return record_count
        finally:
            connection.close()

    @task
    def generate_sales_summary():
        connection = get_mysql_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT COUNT(*), COALESCE(SUM(quantity), 0) FROM sales"
                )
                total_sales, total_quantity = cursor.fetchone()

                cursor.execute(
                    "SELECT COALESCE(SUM(quantity * unit_price), 0) FROM sales"
                )
                total_revenue = cursor.fetchone()[0]

                cursor.execute(
                    """
                    SELECT product_name, SUM(quantity * unit_price) AS revenue
                    FROM sales
                    GROUP BY product_name
                    ORDER BY revenue DESC, product_name ASC
                    """
                )
                product_revenue = cursor.fetchall()
        finally:
            connection.close()

        def format_money(value):
            if isinstance(value, Decimal):
                return f"{value:.2f}"
            return f"{float(value):.2f}"

        print("Sales summary")
        print(f"Total number of sales: {int(total_sales)}")
        print(f"Total quantity sold: {int(total_quantity)}")
        print(f"Total revenue: {format_money(total_revenue)}")
        print("Revenue by product:")
        for product_name, revenue in product_revenue:
            print(f"  {product_name}: {format_money(revenue)}")

    check_mysql_connection() >> validate_sales_records() >> generate_sales_summary()


sales_pipeline_dag()
