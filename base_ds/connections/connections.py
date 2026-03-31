import os
import clickhouse_connect

import sqlalchemy as sa

from pymongo import MongoClient
from pathlib import Path
from yaml import load as yload, Loader


def get_base_config(base, user, password, base_type='default'):
    CONFIG_DIR = Path(__file__).parent.absolute()
    with open(CONFIG_DIR / 'credentials.yml', 'r') as f:
        raw_config = f.read()
        raw_config = raw_config.replace('${CONFIG_DIR}', str(CONFIG_DIR))
        creds = yload(raw_config, Loader=Loader)

    if base not in creds:
        raise ('Not correct base. There is no this base in connections')
    else:
        config = {
            **{k: v for k, v in creds[base][base_type].items() if k != 'options'},
            **(
                creds[base][base_type].get('options', {})
                if "sys" not in creds[base][base_type]
                else {'options': creds[base][base_type].get('options', {})}
            ),
            **{'user': user, 'password': password}
        }

    return config


def get_url_string(base, user, password, base_type='default'):

    config = get_base_config(base, user, password, base_type=base_type)
    if 'options' in config:
        add_string = '?' + '&'.join([f'{o}={v}' for o, v in config['options'].items()])
    else:
        add_string = ''

    if "TNS" in config:
        conn_string = "{sys}+{dri}://{user}:{password}@{TNS}".format(**config)
    elif "mongo" in config.get('sys', ''):
        conn_string = "{sys}+{dri}://{user}:{password}@{host}/{database}".format(**config)
    else:
        conn_string = "{sys}+{dri}://{user}:{password}@{host}:{port}/{database}".format(**config)

    conn_string += add_string

    return conn_string


def get_engine(base, user, password, base_type='default', **kwargs):
    conn_string = get_url_string(base=base, user=user, password=password, base_type=base_type)
    engine = sa.create_engine(conn_string, connect_args={**kwargs})
    engine.initialization_params = {**{'url': conn_string}, **kwargs}
    return engine


def get_credentials(prefix):
    credentials = dict()
    if (os.environ.get(f'{prefix}__user') is not None) and \
            (os.environ.get(f'{prefix}__pass') is not None):
        credentials['db_user'] = os.environ.get(f'{prefix}__user')
        credentials['db_pass'] = os.environ.get(f'{prefix}__pass')
    else:
        raise ValueError(f"Not setup evirons: {prefix}__user and {prefix}__pass")


    return credentials


# def get_mongo_client(base, credentials):
#     conn_string = get_url_string(base=base,  user=credentials['mongo_user'], password=credentials['mongo_pass'])
#     mongo_client = MongoClient(conn_string)
#     return mongo_client
#
#
# def get_clickhouse_engine(base, credentials, base_type='native', **kwargs):
#     engine = get_engine(
#         base=base, user=credentials['clickhouse_user'], password=credentials['clickhouse_pass'], base_type=base_type,
#         **kwargs
#     )
#     return engine
#
#
# def get_clickhouse_client(base, credentials, base_type='default', **kwargs):
#     config = get_base_config(
#         base=base,  user=credentials['clickhouse_user'], password=credentials['clickhouse_pass'], base_type=base_type,
#     )
#
#     client = clickhouse_connect.get_client(**{**config, **kwargs})
#     client.initialization_params = {**config, **kwargs}
#
#     return client


def get_postgresql_engine(base, credentials, base_type='default', **kwargs):
    engine = get_engine(
        base=base, user=credentials['db_user'], password=credentials['db_pass'], base_type=base_type,
        **kwargs
    )
    return engine