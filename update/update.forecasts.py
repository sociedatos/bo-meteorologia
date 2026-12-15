from pathlib import Path

import pandas as pd
import requests

BASE_URL = 'https://senamhi.gob.bo'
STATIONS_URLS = (
    BASE_URL + '/api/pronostico/diario?dias=1',
    BASE_URL + '/pronjsondiario.php',
)
FORECAST_URLS = (
    BASE_URL + '/api/pronostico/extendido',
    BASE_URL + '/pronosticojson.php',
)
OUTPUT_DIR = Path('data_forecast')
KEYS = ['estacion', 'fecha', 'fecha_diff']
FIELDS = {
    'Humedad Relativa': 'humedad_relativa',
    'Precipitación': 'precipitacion',
    'Temperatura': 'temperatura',
    'Vi': 'vi',
    'Vientos': 'vientos',
}
MEASUREMENTS = list(FIELDS.values())


def fetch(session, urls, parse, station=None):
    params = {'ciudad': station} if station else None
    label = station or 'station list'
    for url in urls:
        try:
            response = session.get(url, params=params, timeout=(5, 20))
            response.raise_for_status()
        except requests.RequestException as exc:
            print(f'{label}: {url} failed ({exc})')
            continue
        try:
            data = response.json()
            if not isinstance(data, list) or not data:
                raise ValueError('expected a nonempty list')
            return parse(data)
        except (KeyError, ValueError, TypeError) as exc:
            print(f'{label}: {url} returned HTTP {response.status_code}, '
                  f'{response.headers.get("Content-Type")}, {len(response.content)} bytes ({exc})')
    raise RuntimeError(f'Both SENAMHI routes failed for {label}')


def station_names(rows):
    names = [row['estacion'] for row in rows]
    if any(not isinstance(name, str) or not name.strip() for name in names):
        raise ValueError('invalid station name')
    return list(dict.fromkeys(names))


def get_stations(session):
    try:
        return fetch(session, STATIONS_URLS, station_names)
    except RuntimeError:
        # The last weekly CSV is available on a fresh Actions runner.
        for path in sorted(OUTPUT_DIR.glob('*/*.csv'), reverse=True):
            names = pd.read_csv(path, usecols=['estacion'])['estacion'].dropna().unique()
            if len(names):
                print(f'::warning::Using {len(names)} station names from {path}')
                return names.tolist()
        raise


def parse_forecast(rows, station, now):
    if any(not isinstance(row, dict) for row in rows):
        raise ValueError('expected forecast objects')
    arrays = {key: values for row in rows for key, values in row.items()}
    dates = arrays['Fecha']
    if not isinstance(dates, list) or not dates:
        raise ValueError('missing forecast timestamps')
    values = {}
    for key, column in FIELDS.items():
        series = arrays[key]
        if not isinstance(series, list) or len(series) != len(dates):
            raise ValueError(f'inconsistent forecast array for {key}')
        values[column] = pd.to_numeric(series)
    frame = pd.DataFrame(values)
    frame['fecha_diff'] = (pd.to_datetime(dates) - now) / pd.Timedelta(hours=1)
    frame = frame.loc[frame['fecha_diff'] >= 1].dropna(subset=MEASUREMENTS, how='all')
    if frame.empty:
        raise ValueError('no future measurements')
    frame['fecha_diff'] = frame['fecha_diff'].astype(int)
    frame['fecha'] = now
    frame['estacion'] = station
    return frame[KEYS + MEASUREMENTS]


def get_forecasts(session, stations, now):
    frames = []
    for index, station in enumerate(stations, 1):
        try:
            frame = fetch(session, FORECAST_URLS,
                          lambda rows: parse_forecast(rows, station, now), station)
            frames.append(frame)
        except RuntimeError as exc:
            print(f'::warning::{exc}')
        if index % 10 == 0:
            print(f'Checked {index}/{len(stations)} stations', flush=True)
    if not frames:
        raise RuntimeError('No station returned a usable forecast')
    print(f'Received forecasts for {len(frames)}/{len(stations)} stations')
    return pd.concat(frames, ignore_index=True)


def process_for_storage(frame):
    # Keep one observation per issue time. A later run in the same hour may
    # contain corrections, but missing measurements must not erase older ones.
    frame = frame.loc[frame['fecha_diff'] > 0].dropna(subset=MEASUREMENTS, how='all')
    frame = frame.groupby(KEYS, as_index=False)[MEASUREMENTS].last()
    # Store only changes for the same station and forecast target time. Forward
    # fill solely for comparison because older CSV rows are already sparse.
    target = frame['fecha'] + pd.to_timedelta(frame['fecha_diff'], unit='h')
    groups = [frame['estacion'], target]
    previous = frame.groupby(groups)[MEASUREMENTS].ffill().groupby(groups).shift()
    frame[MEASUREMENTS] = frame[MEASUREMENTS].mask(frame[MEASUREMENTS].eq(previous))
    return frame.dropna(subset=MEASUREMENTS, how='all')


def update_store(forecasts, now):
    directory = OUTPUT_DIR / str(now.year)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / now.strftime('%Y%W.csv')
    if path.is_file():
        stored = pd.read_csv(path, parse_dates=['fecha'])
        forecasts = pd.concat([stored, forecasts], ignore_index=True)
    result = process_for_storage(forecasts)
    if result.empty:
        raise RuntimeError('No valid forecasts to store')
    result.to_csv(path, index=False)


def main():
    now = pd.Timestamp.now(tz='America/La_Paz').tz_localize(None).floor('h')
    with requests.Session() as session:
        session.headers.update({'Accept': 'application/json', 'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64)'})
        stations = get_stations(session)
        forecasts = get_forecasts(session, stations, now)
    update_store(forecasts, now)


if __name__ == '__main__':
    main()
