import pandas as pd
import psycopg2
from psycopg2 import sql
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(message)s')
log = logging.getLogger(__name__)

# Database connection details
conn = psycopg2.connect(
    host='172.25.208.1',
    port=5437,
    dbname='araap',
    user='bhanu',
    password='12345'
)

files = {
    'accident.csv':                  'accident',
    'accident_location.csv':         'accident_location',
    'road_surface_cond.csv':         'road_surface_cond',
    'victorian_road_crash_data.csv': 'victorian_crash',
}

for filename, table_name in files.items():
    log.info(f'Loading {filename} into landing.{table_name}...')
    df = pd.read_csv(filename)
    df.columns = df.columns.str.lower()

    cur = conn.cursor()

    # Drop table if exists and recreate
    cur.execute(f'DROP TABLE IF EXISTS landing.{table_name} CASCADE')

    # Build CREATE TABLE from dataframe columns
    cols = ', '.join([f'"{c}" TEXT' for c in df.columns])
    cur.execute(f'CREATE TABLE landing.{table_name} ({cols})')

    # Insert rows in chunks
    rows = [tuple(row) for row in df.itertuples(index=False)]
    placeholders = ', '.join(['%s'] * len(df.columns))
    insert_sql = f'INSERT INTO landing.{table_name} VALUES ({placeholders})'

    chunk_size = 5000
    for i in range(0, len(rows), chunk_size):
        cur.executemany(insert_sql, rows[i:i+chunk_size])

    conn.commit()
    cur.close()
    log.info(f'Done — {len(df):,} rows loaded into landing.{table_name}')

conn.close()
log.info('All files loaded successfully.')
