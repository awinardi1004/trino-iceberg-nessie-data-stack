# load_parquet_to_trino.py
import pandas as pd
import trino
from datetime import datetime

# config Trino
TRINO_HOST = "localhost"
TRINO_PORT = 8080
TRINO_USER = "trino"
TRINO_CATALOG = "iceberg"
TRINO_SCHEMA = "sales"
TABLE = "sales_cafe"

# baca parquet (lokal host)
df = pd.read_parquet("warehouse/cleaned_cafe_sales.parquet")

# ubah tipe bila perlu
df['transaction_date'] = pd.to_datetime(df['transaction_date'])

# koneksi Trino
conn = trino.dbapi.connect(
    host=TRINO_HOST,
    port=TRINO_PORT,
    user=TRINO_USER,
    catalog=TRINO_CATALOG,
    schema=TRINO_SCHEMA,
)
cur = conn.cursor()

# fungsi bantu untuk escape value (simple)
def format_value(v):
    if pd.isna(v):
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    if isinstance(v, (float, int)):
        return str(v)
    if isinstance(v, pd.Timestamp) or isinstance(v, datetime):
        # format Trino TIMESTAMP literal
        return "TIMESTAMP '" + v.strftime("%Y-%m-%d %H:%M:%S") + "'"
    return "'" + str(v).replace("'", "''") + "'"

# batch insert
batch_size = 500
cols = ["transaction_id","item","quantity","price_per_unit","total_spent","payment_method","location","transaction_date"]

rows = df[cols].itertuples(index=False, name=None)
batch = []
count = 0

for r in rows:
    values = ", ".join(format_value(x) for x in r)
    batch.append("(" + values + ")")
    if len(batch) >= batch_size:
        sql = f"INSERT INTO {TABLE} ({', '.join(cols)}) VALUES " + ", ".join(batch)
        cur.execute(sql)
        conn.commit()
        count += len(batch)
        print("Inserted", count)
        batch = []

# insert remainder
if batch:
    sql = f"INSERT INTO {TABLE} ({', '.join(cols)}) VALUES " + ", ".join(batch)
    cur.execute(sql)
    conn.commit()
    count += len(batch)
    print("Inserted", count)

cur.close()
conn.close()
print("Done")
