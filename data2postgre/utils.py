import re
import numpy as np

from connections.utils import *
from datetime import datetime, timedelta, timezone, date, time


def get_target_date_columns(config):
    source_idx = [config['source']['fields'].index(_f) for _f in config['source'].get('date_columns', [])]
    target_date_columns = [config['target']['columns'][idx].split(' ')[0] for idx in source_idx]

    return target_date_columns


def get_date_to_update(config, obj, table, config_datetime, days_rewrite=0):
    date_columns = get_target_date_columns(config)
    if date_columns:

        last_table_datetime = get_last_date(obj, table, date_columns)
        if isinstance(config_datetime, datetime):
            if isinstance(last_table_datetime, datetime):
                last_table_datetime = last_table_datetime.replace(tzinfo=config_datetime.tzinfo)
            elif isinstance(last_table_datetime, date):
                last_table_datetime = datetime.combine(last_table_datetime, time.min, tzinfo=config_datetime.tzinfo)

        date_to_update = max((x for x in (config_datetime, last_table_datetime) if x is not None), default=None)
        if isinstance(config_datetime, datetime):
            date_to_update = date_to_update - timedelta(days=days_rewrite)

        return date_to_update

    else:
        return config_datetime


def normalize_df(df, config):
    fields = [list(c.keys())[0] if isinstance(c, dict) else c for c in config['source']['fields']] + \
             [list(c.keys())[0] if isinstance(c, dict) else c for c in config['source'].get('add_fields', [])]
    df = df.rename(columns={
        old_c: new_c.split(' ')[0] for old_c, new_c in zip(fields, config['target']['columns'])
    })

    columns = []
    not_null_columns = []
    for col in config['target']['columns']:
        name, _type = re.sub(r'\s+', ' ', col).split(' ', maxsplit=1)
        columns.append(name)

        if name not in df.columns:
            col_series = pd.Series([
                ([] if 'Array' in _type else np.nan) for _ in range(len(df))
            ], name=name)
        else:
            col_series = df[name].copy()

        if 'Array' in _type:
            df[name] = [x if isinstance(x, list) else [] for x in col_series]
        else:
            if 'text' in _type:
                df[name] = col_series.astype(str).where(pd.notnull(col_series), None)
            elif 'timestamp' in _type or 'Date' in _type:
                df[name] = pd.to_datetime(col_series, errors='coerce')
            elif 'integer' in _type:
                df[name] = col_series.astype('Int64').fillna(np.nan)
            elif 'numeric' in _type:
                df[name] = pd.to_numeric(col_series, errors='coerce').astype(float).fillna(np.nan)
            elif 'boolean' in _type:
                df[name] = col_series.astype('boolean').fillna(np.nan)

        if 'Nullable' not in _type:
            not_null_columns.append(name)

        df = df.dropna(subset=not_null_columns)

    df = df[columns]

    return df


def merge_data(engine, target_table, staging_table, config):
    query = (
            f'INSERT INTO {target_table}\n' + config.get('merge_rule', {}).get(
                'sql', f'SELECT * FROM {staging_table}'
            )
    ).format(**{'target_table': target_table, 'staging_table': staging_table})

    run_query(engine, query)