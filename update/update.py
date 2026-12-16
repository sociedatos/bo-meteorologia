import io
import os
import re
import time
import zipfile
from pathlib import Path

import geopandas as gpd
import pandas as pd
import requests

BASE_URL = 'https://senab.senamhi.gob.bo/'
QUERY_URL = BASE_URL + 'api/generateshp'
QUERY_HEADERS = {
    'Accept': 'application/json',
    'Referer': 'https://sena.senamhi.gob.bo/public/public-geoanalisys',
    'Origin': 'https://sena.senamhi.gob.bo',
}
QUERY_TIMEOUT = (30, 180)
MAX_ATTEMPTS = 3
WINDOW = pd.Timedelta(days=3)
OUTPUT_DIR = Path('data')
QUERIES = {
    1: 'precipitacion',
    2: 'temperatura',
    6: 'humedad_relativa',
    14: 'presion',
    15: 'viento_direccion',
    16: 'viento_velocidad',
}
DF_COLUMNS = [
    'fecha', 'estacion', 'viento_direccion', 'viento_velocidad',
    'temperatura', 'humedad_relativa', 'precipitacion', 'presion',
]


def request_with_rate_limit(method, url, **kwargs):
    # Both ZIP generation and download count against SENAMHI's request limit.
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = method(url, timeout=QUERY_TIMEOUT, **kwargs)
        except requests.Timeout as exc:
            if attempt == MAX_ATTEMPTS:
                raise
            delay = 5 * attempt
            print(f'SENAMHI {type(exc).__name__} on attempt {attempt}/{MAX_ATTEMPTS}. '
                  f'Retrying in {delay}s.', flush=True)
            time.sleep(delay)
            continue
        if response.status_code != 429 or attempt == MAX_ATTEMPTS:
            response.raise_for_status()
            return response
        retry = response.headers.get('Retry-After', '')
        reset = response.headers.get('X-RateLimit-Reset', '')
        delay = int(retry) if retry.isdigit() else 60
        if not retry.isdigit() and reset.isdigit():
            delay = max(0, int(reset) - int(time.time()))
        print(f'SENAMHI rate limit reached. Retrying in {delay + 1}s.', flush=True)
        time.sleep(delay + 1)


def download_variable(session, variable_id, start, end):
    payload = {
        'date': [d.strftime('%Y-%m-%dT%H:%M:%SZ') for d in (start, end)],
        'idVariable': variable_id,
        'table': 'horario',
        'name': 'variable',
    }
    response = request_with_rate_limit(session.post, QUERY_URL, json=payload, headers=QUERY_HEADERS)
    try:
        body = response.json()
    except ValueError:
        raise RuntimeError(f'Invalid JSON from {QUERY_URL} (HTTP {response.status_code})') from None

    # Each generated ZIP has its own server-relative path.
    if not isinstance(body, dict) or not body.get('succes'):
        raise RuntimeError(f'SENAMHI failed to generate the archive for {QUERIES[variable_id]}')
    path = body.get('data')
    if not isinstance(path, str) or not re.fullmatch(r'/?api/shp/[\w.-]+\.zip', path):
        raise RuntimeError(f'Unexpected ZIP path for {QUERIES[variable_id]}')
    archive = request_with_rate_limit(session.get, BASE_URL + path.lstrip('/'))
    if not zipfile.is_zipfile(io.BytesIO(archive.content)):
        raise RuntimeError(f'Invalid ZIP for {QUERIES[variable_id]}')

    frame = gpd.read_file(io.BytesIO(archive.content), encoding='UTF-8', ignore_geometry=True)
    frame = frame[['ESTACION', 'TIME', 'VALOR_VARI']].dropna().copy()
    if frame.empty:
        raise RuntimeError(f'No observations for {QUERIES[variable_id]}')
    frame['TIME'] = pd.to_datetime(frame['TIME'])
    frame['QUERY_VARIABLE'] = QUERIES[variable_id]
    print(f'{QUERIES[variable_id]}: {len(frame)} observations')
    return frame


def download_latest(session, start, end):
    # Finish all six downloads before changing any CSV for this window.
    return pd.concat(
        [download_variable(session, key, start, end) for key in QUERIES],
        ignore_index=True,
    )


def format_df(update_df):
    values = update_df.set_index(['TIME', 'ESTACION', 'QUERY_VARIABLE'])['VALOR_VARI']
    values = values[~values.index.duplicated()]
    values = pd.to_numeric(values.str.strip('{}')).round(2)
    frame = values.unstack('QUERY_VARIABLE').rename_axis(['fecha', 'estacion']).reset_index()
    return frame.reindex(columns=DF_COLUMNS)


def decode_station(name):
    # Older DBF reads interpreted UTF-8 station names as Latin-1.
    if 'Ã' in name:
        try:
            return name.encode('latin-1').decode('utf-8')
        except UnicodeError:
            pass
    return name


def merge_df(update_df):
    for month, frame in update_df.groupby(update_df['fecha'].dt.strftime('%Y%m')):
        path = OUTPUT_DIR / f'{month}.csv'
        if path.is_file():
            stored = pd.read_csv(path, parse_dates=['fecha'])
            stored['estacion'] = stored['estacion'].map(decode_station)
            frame = pd.concat([stored, frame])
        # Prefer revised values without erasing existing observations in other columns.
        frame = frame.groupby(['fecha', 'estacion']).last()
        frame.to_csv(path)


def date_windows(start_date, end_date):
    if not start_date and not end_date:
        end = pd.Timestamp.now(tz='UTC').floor('s')
        yield end - WINDOW, end
        return
    if not start_date or not end_date:
        raise ValueError('Set both START_DATE and END_DATE for a backfill')
    start = pd.to_datetime(start_date, format='%Y-%m-%d', utc=True)
    stop = pd.to_datetime(end_date, format='%Y-%m-%d', utc=True) + pd.Timedelta(days=1)
    if pd.isna(start) or pd.isna(stop) or start >= stop:
        raise ValueError('Invalid backfill date range')
    while start < stop:
        next_start = min(start + WINDOW, stop)
        yield start, next_start - pd.Timedelta(seconds=1)
        start = next_start


def main():
    windows = date_windows(os.getenv('START_DATE'), os.getenv('END_DATE'))
    with requests.Session() as session:
        for start, end in windows:
            print(f'Requesting observations from {start} to {end}')
            merge_df(format_df(download_latest(session, start, end)))


if __name__ == '__main__':
    main()
