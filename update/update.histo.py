import os
import re
import time
from pathlib import Path

import pandas as pd
import requests

BASE_URL = 'https://senab.senamhi.gob.bo/api'
STATIONS_URL = BASE_URL + '/stations/datatable'
METEO_URL = BASE_URL + '/stations/exportxlsx'
STATIONS_DATA = {
    'offset': 0,
    'limit': 2000,
    'order': None,
    'query': {'station': {'value': '', 'op': '*'}},
}
BATCH_SIZE = 150
QUERY_TIMEOUT = (30, 120)
MAX_ATTEMPTS = 3
OUTPUT_DIR = Path('data_historical')
REQUESTER_FIELDS = {
    'requesterName': 'SENAMHI_REQUESTER_NAME',
    'requesterEmail': 'SENAMHI_REQUESTER_EMAIL',
}
VARIABLES = {
    'Temperatura Máxima': 'temperatura_maxima',
    'Temperatura Mínima': 'temperatura_minima',
    'Humedad Relativa Máxima': 'humedad_relativa_maxima',
    'Humedad Relativa Mínima': 'humedad_relativa_minima',
    'Precipitación': 'precipitacion',
}


def requester_data():
    fields = {key: os.getenv(name, '').strip() for key, name in REQUESTER_FIELDS.items()}
    for key, name in REQUESTER_FIELDS.items():
        if not 1 <= len(fields[key]) <= 150:
            raise ValueError(f'Set {name} to a value of 1–150 characters')
    if not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+', fields['requesterEmail']):
        raise ValueError('Invalid SENAMHI_REQUESTER_EMAIL')
    return {
        **fields,
        'requesterInstitution': 'Sociedatos',
        'requestPurpose': 'Recopilación, sistematización y actualización periódica automatizada de datos meteorológicos',
        'acceptTerms': True,
    }


def post_data(url, payload):
    if url not in (STATIONS_URL, METEO_URL):
        raise ValueError('Historical updates only support the INADHI station list and export')
    headers = {'Accept': 'application/json'}
    if url == METEO_URL:
        headers['X-SENA-Public-Request'] = 'true'
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.post(
                url, json=payload, headers=headers, timeout=QUERY_TIMEOUT, allow_redirects=False
            )
        except requests.Timeout as exc:
            if attempt == MAX_ATTEMPTS:
                raise
            delay = 5 * attempt
            print(f'SENAMHI {type(exc).__name__} on attempt {attempt}/{MAX_ATTEMPTS}. '
                  f'Retrying in {delay}s.', flush=True)
            time.sleep(delay)
            continue
        if response.status_code != 429 or attempt == MAX_ATTEMPTS:
            break
        delay = response.headers.get('Retry-After', '')
        if not delay.isdigit():
            break
        time.sleep(int(delay) + 1)

    # Error bodies may echo requester details. Never log the payload or response.
    if response.status_code != 200:
        raise RuntimeError(f'SENAMHI {url} returned HTTP {response.status_code}')
    try:
        body = response.json()
    except ValueError:
        raise RuntimeError(f'SENAMHI {url} returned invalid JSON') from None
    if (not isinstance(body, dict) or body.get('succes') is False
            or body.get('success') is False or not isinstance(body.get('data'), list)):
        raise RuntimeError(f'SENAMHI {url} returned an unsuccessful or unexpected response')
    return body, response.headers


def get_stations():
    body, _ = post_data(STATIONS_URL, STATIONS_DATA)
    rows = body['data']
    if len(rows) < int(body.get('count', len(rows))):
        raise RuntimeError('Incomplete SENAMHI station list')
    return [row['id'] for row in rows if row['startDate']]


def format_station_data(rows):
    # INADHI has returned column names with literal double quotes.
    station_data = pd.DataFrame(
        {key.strip('"'): value for key, value in row.items()} for row in rows
    )
    dates = station_data[['gestion', 'mes', 'dia']].rename(
        columns={'gestion': 'year', 'mes': 'month', 'dia': 'day'}
    )
    station_data['fecha'] = pd.to_datetime(dates)
    values = station_data.set_index(['fecha', 'estacion'])[list(VARIABLES)].astype(float)
    values.loc[values['Precipitación'] == 0, 'Precipitación'] = float('nan')
    values = values.dropna(how='all').rename(columns=VARIABLES)
    return values[~values.index.duplicated()].sort_index()


def download_stations_data(stations, requester):
    # The public form accepts daily observations through yesterday in Bolivia.
    today = pd.Timestamp.now(tz='America/La_Paz').normalize()
    dates = [today - pd.DateOffset(years=1), today - pd.Timedelta(days=1)]
    payload = {
        'data': 'diarios',
        'idVariable': [1, 3, 4, 7, 8],
        'date': [d.tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S.000Z') for d in dates],
        'multiDim': False,
        **requester,
    }
    rows = []
    for offset in range(0, len(stations), BATCH_SIZE):
        batch = stations[offset:offset + BATCH_SIZE]
        body, headers = post_data(METEO_URL, {**payload, 'idStation': batch})
        rows.extend(body['data'])
        print(f'Processed {offset + len(batch)}/{len(stations)} stations, {len(rows)} rows')
        if offset + len(batch) < len(stations) and headers.get('X-RateLimit-Remaining') == '0':
            reset = int(headers['X-RateLimit-Reset'])
            time.sleep(max(0, reset - time.time() + 1))
    if not rows:
        raise RuntimeError('SENAMHI returned no historical records')
    result = format_station_data(rows)
    if result.empty:
        raise RuntimeError('No usable historical measurements')
    return result


def write_station_data(station_data):
    for year, data_df in station_data.groupby(station_data.index.get_level_values('fecha').year):
        if year < 2023:
            continue
        file_name = OUTPUT_DIR / f'{year}.csv'
        if file_name.is_file():
            stored_df = pd.read_csv(file_name, index_col=['fecha', 'estacion'], parse_dates=['fecha'])
            data_df = stored_df.combine_first(data_df)
        data_df = data_df[~data_df.index.duplicated()]
        data_df.sort_index().to_csv(file_name)


def main():
    requester = requester_data()
    stations = get_stations()
    station_data = download_stations_data(stations, requester)
    write_station_data(station_data)


if __name__ == '__main__':
    main()
