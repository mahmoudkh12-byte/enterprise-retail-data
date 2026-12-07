#!/usr/bin/env python3
"""Build the local DuckDB database used by the `local` dbt target.

Two steps, both offline:
  1. generate the eleven contract-shaped source files into local_demo/
  2. create ./local_demo.duckdb with the silver and gold schemas and load them

Run from the dbt/ directory:   python scripts/build_local_demo.py

The data is synthetic and deterministic (fixed seed). It exists only to let the
dbt models and tests run on a laptop; it is not the project dataset.
Standard library plus the duckdb package. Nothing is downloaded.
"""

import csv
import datetime
import os
import random
import sys

try:
    import duckdb
except ImportError:
    sys.exit('The duckdb package is missing. Run: pip install duckdb')

HERE = os.path.dirname(os.path.abspath(__file__))
DBT_DIR = os.path.dirname(HERE)
DATA = os.path.join(DBT_DIR, 'local_demo')
DB_PATH = os.path.join(DBT_DIR, 'local_demo.duckdb')

START = datetime.date(2026, 9, 1)
END = datetime.date(2026, 11, 29)
SPAN = (END - START).days
TS = '2026-08-31 08:00:00'
CITIES = [
    ('Cairo', 30.0444, 31.2357), ('Giza', 30.0131, 31.2089), ('Alexandria', 31.2001, 29.9187),
    ('Shibin El Kom', 30.5588, 31.0095), ('Tanta', 30.7865, 31.0004),
    ('Mansoura', 31.0409, 31.3785), ('Port Said', 31.2653, 32.3019),
    ('Suez', 29.9668, 32.5498), ('Luxor', 25.6872, 32.6396), ('Aswan', 24.0889, 32.8998),
]
CATS = [('Beverages', 'bottled_water'), ('Beverages', 'soft_drinks'), ('Snacks', 'chips'),
        ('Household', 'cleaning'), ('Dairy', 'milk')]

TABLES = [
    ('silver', 'products', 'products.csv', '''(
        product_id VARCHAR, sku VARCHAR, product_name VARCHAR, description VARCHAR,
        category VARCHAR, subcategory VARCHAR, brand VARCHAR,
        unit_price DECIMAL(12,2), unit_cost DECIMAL(12,2), currency_code VARCHAR,
        unit_of_measure VARCHAR, is_active BOOLEAN, created_at TIMESTAMP, updated_at TIMESTAMP)'''),
    ('silver', 'stores', 'stores.csv', '''(
        store_id VARCHAR, store_code VARCHAR, store_name VARCHAR, store_type VARCHAR,
        country VARCHAR, city VARCHAR, address VARCHAR, postal_code VARCHAR,
        phone VARCHAR, email VARCHAR, opening_date DATE, is_active BOOLEAN,
        created_at TIMESTAMP, updated_at TIMESTAMP)'''),
    ('silver', 'customers', 'customers.csv', '''(
        customer_id VARCHAR, customer_code VARCHAR, first_name VARCHAR, last_name VARCHAR,
        email VARCHAR, phone VARCHAR, gender VARCHAR, date_of_birth DATE, country VARCHAR,
        city VARCHAR, address VARCHAR, registration_date DATE, is_active BOOLEAN,
        created_at TIMESTAMP, updated_at TIMESTAMP)'''),
    ('silver', 'pos_transactions', 'pos_transactions.csv', '''(
        transaction_id VARCHAR, store_id VARCHAR, customer_id VARCHAR,
        transaction_datetime TIMESTAMP, transaction_status VARCHAR, payment_method VARCHAR)'''),
    ('silver', 'pos_transaction_lines', 'pos_transaction_lines.csv', '''(
        transaction_line_id VARCHAR, transaction_id VARCHAR, product_id VARCHAR,
        quantity DECIMAL(12,3), unit_price DECIMAL(12,2), discount_amount DECIMAL(12,2),
        line_total DECIMAL(12,2), currency_code VARCHAR)'''),
    ('silver', 'online_orders', 'online_orders.csv', '''(
        order_id VARCHAR, customer_id VARCHAR, order_datetime TIMESTAMP,
        order_status VARCHAR, sales_channel VARCHAR, payment_method VARCHAR)'''),
    ('silver', 'online_order_items', 'online_order_items.csv', '''(
        order_item_id VARCHAR, order_id VARCHAR, product_id VARCHAR, quantity DECIMAL(12,3),
        unit_price DECIMAL(12,2), discount_amount DECIMAL(12,2), line_total DECIMAL(12,2),
        currency_code VARCHAR)'''),
    ('silver', 'inventory_cdc_change_record', 'inventory_cdc_change_record.csv', '''(
        product_id VARCHAR, store_id VARCHAR, op VARCHAR, seq BIGINT, ts TIMESTAMP,
        quantity_on_hand DECIMAL(18,3))'''),
    ('silver', 'fx_rates', 'fx_rates.csv', '''(
        rate_date DATE, base_currency_code VARCHAR, target_currency_code VARCHAR,
        exchange_rate DECIMAL(18,8), source_name VARCHAR, retrieved_at TIMESTAMP)'''),
    ('silver', 'weather_observations', 'weather_observations.csv', '''(
        observation_date DATE, city VARCHAR, latitude DECIMAL(9,6), longitude DECIMAL(9,6),
        temperature_mean DECIMAL(5,2), temperature_max DECIMAL(5,2), temperature_min DECIMAL(5,2),
        rainfall DECIMAL(8,2), weather_code INTEGER, source_name VARCHAR, retrieved_at TIMESTAMP)'''),
    ('gold', 'fact_inventory_snapshot', 'fact_inventory_snapshot.csv', '''(
        snapshot_date DATE, product_id VARCHAR, store_id VARCHAR,
        quantity_on_hand DECIMAL(18,3), quantity_reserved DECIMAL(18,3),
        reorder_level DECIMAL(18,3), unit_cost DECIMAL(12,2))'''),
]


def write_csv(name, header, rows, out_dir):
    path = os.path.join(out_dir, name)
    with open(path, 'w', newline='', encoding='utf-8') as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        for row in rows:
            writer.writerow(['' if v is None else v for v in row])
    return len(rows)


def generate(out_dir, seed_dir):
    rng = random.Random(20261130)
    counts = {}

    products = []
    for i in range(1, 21):
        cat, sub = CATS[(i - 1) % len(CATS)]
        price = round(8 + (i * 7) % 180 + 0.99, 2)
        cost = round(price * 0.62, 2)
        name = 'Bottled Water 1.5L' if i == 3 else 'Product %02d' % i
        products.append(['P%03d' % i, 'SKU-P%03d' % i, name, 'Synthetic product %02d' % i, cat, sub,
                         'Brand%d' % ((i % 4) + 1), '%.2f' % price, '%.2f' % cost, 'EGP', 'EA',
                         'true', TS, TS])
    counts['products.csv'] = write_csv('products.csv',
        ['product_id','sku','product_name','description','category','subcategory','brand','unit_price',
         'unit_cost','currency_code','unit_of_measure','is_active','created_at','updated_at'], products, out_dir)

    stores = []
    for ci, (city, lat, lon) in enumerate(CITIES, start=1):
        for n in (1, 2):
            sid = 'S%03d' % len(stores)
            stores.append([sid, 'ST%s%02d' % (str(ci).zfill(2), n), 'Store %s %d' % (city, n), 'Physical',
                           'Egypt', city, '%d Nile St' % (n * 10), '1%04d' % (ci * 100 + n),
                           '0100%07d' % len(stores), 'store%s@example.com' % sid.lower(),
                           '2024-01-15', 'true', TS, TS])
    counts['stores.csv'] = write_csv('stores.csv',
        ['store_id','store_code','store_name','store_type','country','city','address','postal_code',
         'phone','email','opening_date','is_active','created_at','updated_at'], stores, out_dir)

    customers = []
    for i in range(1, 31):
        city = CITIES[(i - 1) % len(CITIES)][0]
        customers.append(['C%03d' % i, 'CU%03d' % i, 'Cust%02d' % i, 'Last%02d' % i,
                          'cust%02d@example.com' % i, '0100%07d' % i,
                          'male' if i % 2 else 'female', '1990-0%d-1%d' % ((i % 9) + 1, i % 9),
                          'Egypt', city, '%d Market St' % i, '2025-06-01', 'true', TS, TS])
    counts['customers.csv'] = write_csv('customers.csv',
        ['customer_id','customer_code','first_name','last_name','email','phone','gender','date_of_birth',
         'country','city','address','registration_date','is_active','created_at','updated_at'], customers, out_dir)

    txns, lines = [], []
    ln = 0
    for i in range(1, 161):
        sid = stores[rng.randrange(len(stores))][0]
        day = START + datetime.timedelta(days=rng.randrange(SPAN + 1))
        dt = '%s %02d:%02d:00' % (day.isoformat(), rng.randrange(9, 21), rng.randrange(0, 60))
        cust = '' if rng.random() < 0.3 else customers[rng.randrange(len(customers))][0]
        status = 'completed' if rng.random() < 0.9 else 'cancelled'
        tid = 'T%05d' % i
        txns.append([tid, sid, cust, dt, status, 'Cash' if rng.random() < 0.5 else 'Card'])
        for _ in range(rng.randrange(1, 4)):
            ln += 1
            p = products[rng.randrange(len(products))]
            qty = rng.randrange(1, 5)
            price = float(p[7])
            disc = round(rng.choice([0, 0, 0, 2.5, 5.0]), 2)
            lines.append(['L%06d' % ln, tid, p[0], qty, '%.2f' % price, '%.2f' % disc,
                          '%.2f' % round(qty * price - disc, 2), 'EGP'])
    counts['pos_transactions.csv'] = write_csv('pos_transactions.csv',
        ['transaction_id','store_id','customer_id','transaction_datetime','transaction_status',
         'payment_method'], txns, out_dir)
    counts['pos_transaction_lines.csv'] = write_csv('pos_transaction_lines.csv',
        ['transaction_line_id','transaction_id','product_id','quantity','unit_price','discount_amount',
         'line_total','currency_code'], lines, out_dir)

    orders, items = [], []
    it = 0
    for i in range(1, 61):
        day = START + datetime.timedelta(days=rng.randrange(SPAN + 1))
        dt = '%s %02d:%02d:00' % (day.isoformat(), rng.randrange(8, 23), rng.randrange(0, 60))
        roll = rng.random()
        status = ('delivered' if roll < 0.7 else 'cancelled' if roll < 0.8
                  else 'shipped' if roll < 0.9 else 'pending')
        oid = 'O%05d' % i
        orders.append([oid, customers[rng.randrange(len(customers))][0], dt, status,
                       'Website' if rng.random() < 0.6 else 'Mobile App', 'Card'])
        for _ in range(rng.randrange(1, 3)):
            it += 1
            p = products[rng.randrange(len(products))]
            qty = rng.randrange(1, 4)
            price = float(p[7])
            disc = round(rng.choice([0, 0, 3.0]), 2)
            items.append(['I%06d' % it, oid, p[0], qty, '%.2f' % price, '%.2f' % disc,
                          '%.2f' % round(qty * price - disc, 2), 'EGP'])
    counts['online_orders.csv'] = write_csv('online_orders.csv',
        ['order_id','customer_id','order_datetime','order_status','sales_channel','payment_method'],
        orders, out_dir)
    counts['online_order_items.csv'] = write_csv('online_order_items.csv',
        ['order_item_id','order_id','product_id','quantity','unit_price','discount_amount',
         'line_total','currency_code'], items, out_dir)

    pairs, seen = [], set()
    while len(pairs) < 50:
        p = products[rng.randrange(len(products))][0]
        s = stores[rng.randrange(len(stores))][0]
        if (p, s) in seen:
            continue
        seen.add((p, s))
        pairs.append((p, s))
    cdc = []
    for idx, (p, s) in enumerate(pairs):
        seq = 1
        qty = rng.randrange(0, 200)
        cdc.append([p, s, 'I', seq, '2026-08-31 23:59:59', qty])
        for _ in range(rng.randrange(0, 4)):
            seq += 1
            day = START + datetime.timedelta(days=rng.randrange(SPAN + 1))
            qty = max(0, qty + rng.randrange(-30, 40))
            cdc.append([p, s, 'U', seq, '%s 12:00:00' % day.isoformat(), qty])
        if idx % 10 == 0:
            seq += 1
            day = START + datetime.timedelta(days=rng.randrange(SPAN + 1))
            cdc.append([p, s, 'D', seq, '%s 18:00:00' % day.isoformat(), ''])
    counts['inventory_cdc_change_record.csv'] = write_csv('inventory_cdc_change_record.csv',
        ['product_id','store_id','op','seq','ts','quantity_on_hand'], cdc, out_dir)

    fx = []
    day = START
    while day <= END:
        fx.append([day.isoformat(), 'EGP', 'USD', '%.8f' % (0.0203 + rng.random() * 0.0004),
                   'Frankfurter V2', '%s 06:00:00' % day.isoformat()])
        day += datetime.timedelta(days=1)
    counts['fx_rates.csv'] = write_csv('fx_rates.csv',
        ['rate_date','base_currency_code','target_currency_code','exchange_rate','source_name',
         'retrieved_at'], fx, out_dir)

    weather = []
    day = START
    while day <= END:
        for city, lat, lon in CITIES:
            tmean = 18 + rng.random() * 14
            weather.append([day.isoformat(), city, '%.6f' % lat, '%.6f' % lon,
                            '%.2f' % tmean, '%.2f' % (tmean + 6), '%.2f' % (tmean - 5),
                            '%.2f' % round(rng.choice([0, 0, 0, 0.4, 2.1]), 2), rng.randrange(0, 4),
                            'Open-Meteo Historical', '%s 07:00:00' % day.isoformat()])
        day += datetime.timedelta(days=1)
    counts['weather_observations.csv'] = write_csv('weather_observations.csv',
        ['observation_date','city','latitude','longitude','temperature_mean','temperature_max',
         'temperature_min','rainfall','weather_code','source_name','retrieved_at'], weather, out_dir)

    snaps = []
    reorder = {p[0]: rng.randrange(10, 60) for p in products}
    cost = {p[0]: p[8] for p in products}
    day = datetime.date(2026, 9, 6)
    while day <= END:
        for p, s in pairs:
            qoh = rng.randrange(0, 200)
            snaps.append([day.isoformat(), p, s, qoh, rng.randrange(0, max(1, qoh)), reorder[p], cost[p]])
        day += datetime.timedelta(days=7)
    counts['fact_inventory_snapshot.csv'] = write_csv('fact_inventory_snapshot.csv',
        ['snapshot_date','product_id','store_id','quantity_on_hand','quantity_reserved',
         'reorder_level','unit_cost'], snaps, out_dir)

    dates = []
    day = START
    while day <= END:
        dates.append([day.isoformat(), day.strftime('%B'), day.strftime('%A'),
                      'true' if day.weekday() in (4, 5) else 'false', day.isocalendar()[1]])
        day += datetime.timedelta(days=1)
    with open(os.path.join(seed_dir, 'dates.csv'), 'w', newline='', encoding='utf-8') as handle:
        writer = csv.writer(handle)
        writer.writerow(['date_day', 'month_name', 'day_name', 'is_weekend', 'week_of_year'])
        for row in dates:
            writer.writerow(row)
    return counts


def load(counts):
    if os.path.isfile(DB_PATH):
        os.remove(DB_PATH)
    con = duckdb.connect(DB_PATH)
    con.execute('CREATE SCHEMA IF NOT EXISTS silver')
    con.execute('CREATE SCHEMA IF NOT EXISTS gold')
    for schema, table, filename, ddl in TABLES:
        path = os.path.join(DATA, filename)
        con.execute('CREATE TABLE %s.%s %s' % (schema, table, ddl))
        with open(path, newline='', encoding='utf-8') as handle:
            reader = csv.reader(handle)
            header = next(reader)
            rows = [[None if v == '' else v for v in row] for row in reader]
        placeholders = ', '.join(['?'] * len(header))
        con.executemany('INSERT INTO %s.%s VALUES (%s)' % (schema, table, placeholders), rows)
        loaded = con.execute('SELECT count(*) FROM %s.%s' % (schema, table)).fetchone()[0]
        print('  %-7s %-31s %6d rows' % (schema, table, loaded))
    con.close()


def main():
    seed_dir = os.path.join(DBT_DIR, 'seeds')
    if not os.path.isdir(seed_dir):
        sys.exit('No seeds/ folder next to scripts/. Run this from the dbt/ directory.')
    if not os.path.isdir(DATA):
        os.makedirs(DATA)

    print('Generating local_demo/ ...')
    counts = generate(DATA, seed_dir)
    for name in sorted(counts):
        print('  %-36s %6d rows' % (name, counts[name]))
    print('  %-36s %6d rows' % ('../seeds/dates.csv', 90))

    print('')
    print('Loading ' + DB_PATH + ' ...')
    load(counts)

    print('')
    print('Done. Next:')
    print('  set DBT_TARGET=local        (PowerShell: $env:DBT_TARGET="local")')
    print('  dbt seed && dbt run && dbt test')


if __name__ == '__main__':
    main()
