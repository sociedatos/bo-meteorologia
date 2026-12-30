import json
import os
import re
import time
from pathlib import Path

import pandas as pd
import requests

try:
    from senamhi_http import QUERY_TIMEOUT, SenamhiHTTP, rate_limit_delay
except ModuleNotFoundError:
    from update.senamhi_http import QUERY_TIMEOUT, SenamhiHTTP, rate_limit_delay

BASE_URL = 'https://senab.senamhi.gob.bo/api'
STATIONS_URL = BASE_URL + '/stations/datatable'
METEO_URL = BASE_URL + '/stations/exportxlsx'
STATIONS_DATA = {
    'offset': 0,
    'limit': 2000,
    'order': None,
    'query': {'station': {'value': '', 'op': '*'}},
}
# 1,266 station IDs fit in ten annual exports, SENAMHI's current quota.
BATCH_SIZE = 127
SMALL_BATCH = 75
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


class BatchTimeout(RuntimeError):
    """A large annual export received repeated HTTP 408 responses."""


def post_data(url, payload, http=None):
    if url not in (STATIONS_URL, METEO_URL):
        raise ValueError('Historical updates only support the INADHI station list and export')
    http = http or SenamhiHTTP()
    headers = {
        'Accept': 'application/json',
        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64)'
    }
    if url == METEO_URL:
        headers['X-SENA-Public-Request'] = 'true'

    can_shrink = url == METEO_URL and len(payload['idStation']) > SMALL_BATCH
    # Keep large exports compact on the wire without changing the form fields.
    if can_shrink:
        headers['Content-Type'] = 'application/json'
        request_body = {'data': json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode()}
    else:
        request_body = {'json': payload}
    for attempt in range(1, MAX_ATTEMPTS + 1):
        response = http.post(url, headers=headers, timeout=QUERY_TIMEOUT,
                             return_on_408=can_shrink, **request_body)
        if can_shrink and response.status_code == 408 and not response.headers.get('Retry-After'):
            raise BatchTimeout('SENAMHI export timed out')

        if response.status_code != 429 or attempt == MAX_ATTEMPTS:
            break

        delay = rate_limit_delay(response.headers)
        print(f'SENAMHI rate limit reached. Retrying in {delay}s.', flush=True)
        time.sleep(delay)

    # Error bodies may echo requester details. Never log the payload or response.
    if response.status_code != 200:
        raise RuntimeError(f'SENAMHI {url} returned HTTP {response.status_code}')

    try:
        body = response.json()
    except ValueError:
        raise RuntimeError(f'SENAMHI {url} returned invalid JSON') from None

    if (
        not isinstance(body, dict) or
        body.get('succes') is False or
        body.get('success') is False or
        not isinstance(body.get('data'), list)
    ):
        raise RuntimeError(f'SENAMHI {url} returned an unsuccessful or unexpected response')

    return body, response.headers


def get_stations(http=None):
    body, _ = post_data(STATIONS_URL, STATIONS_DATA, http)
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


def download_stations_data(stations, requester, http=None):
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
    http = http or SenamhiHTTP()
    rows = []

    offset = 0
    batch_size = BATCH_SIZE
    while offset < len(stations):
        batch = stations[offset:offset + batch_size]
        try:
            body, headers = post_data(METEO_URL, {**payload, 'idStation': batch}, http)
        except BatchTimeout:
            batch_size = SMALL_BATCH
            print(f'SENAMHI HTTP 408 twice. Retrying from station {offset + 1} '
                  f'in batches of {batch_size}.', flush=True)
            continue
        rows.extend(body['data'])
        offset += len(batch)
        print(f'Processed {offset}/{len(stations)} stations, {len(rows)} rows', flush=True)
        if offset < len(stations) and headers.get('X-RateLimit-Remaining') == '0':
            delay = rate_limit_delay(headers)
            print(f'SENAMHI rate limit reached. Resuming in {delay}s.', flush=True)
            time.sleep(delay)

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


def main(session=requests):
    requester = requester_data()
    http = SenamhiHTTP(session)
    stations = get_stations(http)
    station_data = download_stations_data(stations, requester, http)
    write_station_data(station_data)


if __name__ == '__main__':
    with requests.Session() as session:
        main(session)
