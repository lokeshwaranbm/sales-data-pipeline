# Real-Time Sales Data Pipeline (Beginner Learning Project)

## 1. Project Overview

This is a small hands-on data engineering project that moves sales records
through a simple pipeline:

```text
CSV file -> Python producer -> Kafka topic -> Python consumer -> MySQL -> Airflow
```

The project intentionally keeps the code small and readable. It uses:

- one CSV file (`data/sales.csv`) with 20 sales records,
- one Python producer (`src/producer.py`),
- one Kafka topic (`sales_topic`),
- one Python consumer (`src/consumer.py`),
- one MySQL database (`sales_db`) with one table (`sales`),
- one Airflow DAG (`sales_pipeline_dag`) with exactly three tasks.

## 2. Architecture and Data Flow

```text
                    +---------------------------+
                    |  data/sales.csv (20 rows) |
                    +-------------+-------------+
                                  |
                                  v
                    +---------------------------+
                    |   src/producer.py         |
                    |   CSV -> JSON -> Kafka    |
                    +-------------+-------------+
                                  |
                                  v
                    +---------------------------+
                    | Kafka topic: sales_topic  |
                    +-------------+-------------+
                                  |
                                  v
                    +---------------------------+
                    |   src/consumer.py         |
                    |   JSON -> PyMySQL insert  |
                    +-------------+-------------+
                                  |
                                  v
                    +---------------------------+
                    | MySQL: sales_db.sales     |
                    +-------------+-------------+
                                  |
                                  v
                    +---------------------------+
                    | Airflow: sales_pipeline_dag
                    | 1. check_mysql_connection
                    | 2. validate_sales_records
                    | 3. generate_sales_summary
                    +---------------------------+
```

The consumer uses `sale_id` as the primary key. If the same `sale_id` arrives
again, the duplicate insert is ignored instead of creating another row.

## 3. Technology Stack

Inspected local environment:

- Ubuntu 26.04.1 LTS
- Python 3.14.10 (`/home/lokeshwaran/miniconda3/bin/python3`)
- `kafka-python` 3.0.13
- `PyMySQL` 1.2.4
- `python-dotenv` 1.2.2
- Apache Kafka 3.9.2 (Scala 2.13)
- Apache ZooKeeper (bundled with the Kafka installation)
- MySQL 8.4.13
- Astro CLI 1.48.0 with the existing Airflow project at
  `/home/lokeshwaran/airflow-learning`

No new Kafka, MySQL, or Airflow installation is needed.

## 4. Project Directory Structure

```text
sales-data-pipeline/
|
├── data/
│   └── sales.csv
├── src/
│   ├── producer.py
│   └── consumer.py
├── sql/
│   └── create_tables.sql
├── dags/
│   └── sales_pipeline_dag.py
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

A local `.env` file also exists in the project directory. It is ignored by
`.gitignore`, has permissions `600`, and must never be committed.

## 5. Prerequisites

Python packages required by the producer and consumer:

```bash
python3 -c "import kafka, pymysql, dotenv; print('Dependencies OK')"
```

If moving the project to another Python environment, install only these
packages:

```bash
cd /home/lokeshwaran/sales-data-pipeline
python3 -m pip install -r requirements.txt
```

The existing Airflow containers already include PyMySQL and Airflow.

## 6. Environment Configuration

Copy the example file when setting up a new machine:

```bash
cd /home/lokeshwaran/sales-data-pipeline
cp .env.example .env
chmod 600 .env
```

`.env` variables:

| Variable | Purpose | Example |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9092` |
| `KAFKA_TOPIC` | Kafka topic name | `sales_topic` |
| `KAFKA_GROUP_ID` | Consumer group name | `sales_consumer_group` |
| `MYSQL_HOST` | MySQL host for host-run scripts | `127.0.0.1` |
| `MYSQL_PORT` | MySQL port | `3306` |
| `MYSQL_DATABASE` | Database name | `sales_db` |
| `MYSQL_USER` | MySQL username | from local `.env` |
| `MYSQL_PASSWORD` | MySQL password | from local `.env` |

No password is hardcoded in any Python file.

On this machine, the existing Astro Airflow containers receive
`WAREHOUSE_MYSQL_*` environment variables pointing at the host MySQL server.
The DAG uses `MYSQL_*` variables if present, otherwise it falls back to the
existing `WAREHOUSE_MYSQL_*` credentials but always uses the separate
`sales_db` database. Local host scripts connect to MySQL at `127.0.0.1`;
Airflow containers connect through the Docker host gateway (`172.18.0.1`).

## 7. MySQL Database Setup

The SQL script is `sql/create_tables.sql`:

```sql
CREATE DATABASE IF NOT EXISTS sales_db;

USE sales_db;

CREATE TABLE IF NOT EXISTS sales (
    sale_id INT PRIMARY KEY,
    product_name VARCHAR(100) NOT NULL,
    quantity INT NOT NULL CHECK (quantity > 0),
    unit_price DECIMAL(10, 2) NOT NULL CHECK (unit_price >= 0),
    sale_date DATE NOT NULL
);
```

### Current local status and required admin step

The host `warehouse_app` MySQL account does not have permission to create a
new database, and the `sudo mysql` command required interactive sudo
authentication. Run these commands once in your own terminal to create
`sales_db`, create the table, and grant the existing local and Airflow
container accounts access only to `sales_db`:

```bash
cd /home/lokeshwaran/sales-data-pipeline

sudo mysql -e "CREATE DATABASE IF NOT EXISTS sales_db; GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, REFERENCES ON sales_db.* TO 'warehouse_app'@'localhost'; GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, REFERENCES ON sales_db.* TO 'warehouse_app'@'172.18.0.%'; FLUSH PRIVILEGES;"

sudo mysql < sql/create_tables.sql
```

These commands do not modify any existing database or table.

Verify the table:

```bash
mysql --host=127.0.0.1 --user=warehouse_app --password --database=sales_db -e "SHOW TABLES; DESCRIBE sales;"
```

## 8. Kafka and ZooKeeper Startup Instructions

Kafka and ZooKeeper use the existing installation at
`/home/lokeshwaran/kafka_2.13-3.9.2`. They are already running in the current
session. To start them again after a reboot:

```bash
mkdir -p /tmp/zookeeper /tmp/kafka-logs

nohup /home/lokeshwaran/kafka_2.13-3.9.2/bin/zookeeper-server-start.sh \
  /home/lokeshwaran/kafka_2.13-3.9.2/config/zookeeper.properties \
  > /tmp/sales_pipeline_zookeeper.log 2>&1 &

nohup /home/lokeshwaran/kafka_2.13-3.9.2/bin/kafka-server-start.sh \
  /home/lokeshwaran/kafka_2.13-3.9.2/config/server.properties \
  > /tmp/sales_pipeline_kafka.log 2>&1 &
```

Check the ports:

```bash
ss -ltn | grep -E ':(2181|9092)'
```

Check the topic:

```bash
KAFKA_HOME=/home/lokeshwaran/kafka_2.13-3.9.2
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --list
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --describe --topic sales_topic
```

The `sales_topic` topic has already been created with one partition and a
replication factor of one. Only create it if it does not exist:

```bash
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 \
  --create --topic sales_topic --partitions 1 --replication-factor 1
```

Do not delete or alter existing topics.

## 9. How to Run the Producer

```bash
cd /home/lokeshwaran/sales-data-pipeline
python3 src/producer.py
```

Expected behavior:

- reads `data/sales.csv`,
- converts each row to a JSON object,
- publishes 20 messages to `sales_topic`,
- prints one line per published record,
- closes the Kafka producer at the end.

Two test runs were performed while building the project, so the local
`sales_topic` currently contains 40 messages for 20 unique `sale_id` values.
The consumer safely skips duplicates. You do not need to run the producer
again before the first consumer run, though running it again is safe.

## 10. How to Run the Consumer

After completing the MySQL setup in section 7:

```bash
cd /home/lokeshwaran/sales-data-pipeline
python3 src/consumer.py
```

The consumer reads from `sales_topic` using consumer group
`sales_consumer_group` and inserts records into `sales_db.sales`. Because
the local topic currently contains two copies of the 20 records, the first
run is expected to print 20 inserted records and then 20 duplicate-skipped
messages. Press `Ctrl+C` to stop the consumer; it closes the Kafka consumer
and MySQL connection in a `finally` block.

The insert uses:

```sql
INSERT INTO sales (sale_id, product_name, quantity, unit_price, sale_date)
VALUES (%s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE sale_id = sale_id;
```

This keeps duplicate messages from creating duplicate rows.

## 11. How to Verify Records in MySQL

Open the MySQL client:

```bash
mysql --host=127.0.0.1 --user=warehouse_app --password --database=sales_db
```

Useful checks:

```sql
SELECT COUNT(*) AS total_records FROM sales;

SELECT * FROM sales ORDER BY sale_id;

SELECT SUM(quantity * unit_price) AS total_revenue FROM sales;

SELECT sale_id, COUNT(*) AS copies
FROM sales
GROUP BY sale_id
HAVING COUNT(*) > 1;
```

The duplicate check should return no rows. The record count after consuming
the current topic should be 20.

## 12. How to Execute the Airflow DAG

The existing Astro project is `/home/lokeshwaran/airflow-learning`. Only the
new DAG is copied into its `dags/` folder, because the Airflow container
mounts that folder:

```bash
install -m 0644 \
  /home/lokeshwaran/sales-data-pipeline/dags/sales_pipeline_dag.py \
  /home/lokeshwaran/airflow-learning/dags/sales_pipeline_dag.py
```

The copy is already in place. Repeat the copy and reserialize only if you
edit the DAG in the new project:

```bash
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags reserialize
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags list-import-errors
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags list
```

The DAG has exactly these three tasks:

```text
check_mysql_connection >> validate_sales_records >> generate_sales_summary
```

After completing section 7, run the DAG manually:

```bash
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags unpause sales_pipeline_dag
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags test sales_pipeline_dag
```

Or trigger it as a normal Airflow run:

```bash
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags trigger sales_pipeline_dag
docker exec airflow-learning_5d02ec-scheduler-1 airflow dags list-runs -d sales_pipeline_dag
```

You can also open the Airflow UI at `http://localhost:8080` and trigger
`sales_pipeline_dag` from the DAG list. The DAG is manual (`schedule=None`)
and does not run automatically.

## 13. SQL Practice Queries

```sql
-- 1. Display all sales.
SELECT * FROM sales ORDER BY sale_id;

-- 2. Calculate total revenue.
SELECT SUM(quantity * unit_price) AS total_revenue
FROM sales;

-- 3. Calculate revenue by product.
SELECT product_name, SUM(quantity * unit_price) AS revenue
FROM sales
GROUP BY product_name
ORDER BY revenue DESC, product_name;

-- 4. Find the highest-value sale.
SELECT sale_id, product_name, quantity, unit_price,
       (quantity * unit_price) AS sale_value
FROM sales
ORDER BY sale_value DESC
LIMIT 1;

-- 5. Calculate total quantity sold.
SELECT SUM(quantity) AS total_quantity
FROM sales;

-- 6. Count sales records.
SELECT COUNT(*) AS total_sales
FROM sales;

-- 7. Find products with revenue greater than 10000.
SELECT product_name, SUM(quantity * unit_price) AS revenue
FROM sales
GROUP BY product_name
HAVING SUM(quantity * unit_price) > 10000
ORDER BY revenue DESC;
```

Revenue is always calculated as `quantity * unit_price`.

## 14. Expected Results

After the 20 unique CSV records are inserted:

- Total sales records: `20`
- Total quantity sold: `29`
- Total revenue: `357803.00`
- Revenue by product:

| Product | Revenue |
|---|---:|
| Laptop | 225000.00 |
| 27-inch Monitor | 55500.00 |
| Noise Cancelling Headphones | 25000.00 |
| External SSD 1TB | 13600.00 |
| Webcam | 10500.00 |
| Mechanical Keyboard | 9600.00 |
| USB-C Hub | 7200.00 |
| Wireless Mouse | 5103.00 |
| Desk Lamp | 4500.00 |
| Laptop Stand | 1800.00 |

The Airflow tasks should print a successful MySQL connection message, a
record count of 20, and the same sales summary values.

## 15. Common Errors and Basic Solutions

### `Access denied for user 'warehouse_app' ... to database 'sales_db'`

The database or grants have not been created yet. Run the two admin commands
in section 7. Both the host account (`warehouse_app@localhost`) and the
Airflow container account (`warehouse_app@172.18.0.%`) need access.

### `Unknown database 'sales_db'`

Create the database and table using section 7.

### `No records found in the sales table.`

Run the producer and consumer first, then run the Airflow validation task.

### Kafka connection refused on `localhost:9092`

Start ZooKeeper first, then Kafka, using section 8. Confirm ports `2181` and
`9092` are listening.

### Topic `sales_topic` already exists

This is expected after the topic has been created. Check it with
`kafka-topics.sh --describe`; do not recreate or delete it.

### Duplicate sales messages

The topic may contain repeated test messages, but MySQL keeps one row per
`sale_id`. The consumer prints `duplicate skipped` for repeated keys. Check
with the duplicate query in section 11.

### Airflow DAG is not listed

Confirm the DAG was copied to
`/home/lokeshwaran/airflow-learning/dags/sales_pipeline_dag.py`, then run
`airflow dags reserialize` inside the scheduler container and check
`airflow dags list-import-errors`.

### Airflow cannot connect to MySQL

The Airflow container must use `WAREHOUSE_MYSQL_HOST=172.18.0.1` (the
existing Astro `.env` already sets this). Host-run scripts use
`MYSQL_HOST=127.0.0.1`. Ensure MySQL listens on both interfaces and that
`warehouse_app@172.18.0.%` has privileges on `sales_db`.

### `ModuleNotFoundError`

Check the Python environment:

```bash
python3 -c "import kafka, pymysql, dotenv; print('OK')"
```

Install only the three required packages from `requirements.txt` if the
environment changed.
