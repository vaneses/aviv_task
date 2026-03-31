import threading
import time
import clickhouse_connect
import re

import sqlalchemy as sa
import pandas as pd

from functools import singledispatch
from tqdm import tqdm

def sqlcol(dfparam, string_length=None):
    dtypedict = {}
    for i, j in zip(dfparam.columns, dfparam.dtypes):
        if "object" in str(j):
            if string_length is None:
                dtypedict.update({i: sa.types.NVARCHAR(length=2 * dfparam[i].str.len().max())})
            elif string_length == 0:
                dtypedict.update({i: sa.types.NVARCHAR(length=dfparam[i].str.len().max())})
            elif string_length > 0:
                dtypedict.update({i: sa.types.NVARCHAR(length=string_length)})
            else:
                dtypedict.update({i: sa.types.NVARCHAR(length=256)})
        if "datetime" in str(j):
            dtypedict.update({i: sa.types.DateTime()})
        if "float" in str(j) or "int" in str(j):
            dtypedict.update({i: sa.types.FLOAT()})
    return dtypedict


@singledispatch
def run_query(obj, query):
    raise TypeError(f"Unsupported object type: {type(obj)}")


@run_query.register
def _(obj: sa.engine.base.Engine, query):
    with obj.begin() as con:
        return con.execute(sa.text(query))


@run_query.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, query):
    return obj.query(query)


def if_clickhouse_table_exists(obj, full_table_name):
    result = run_query(obj, f'EXISTS {full_table_name}')

    return process_existing_result(obj, result)


def if_postgresql_table_exists(obj, full_table_name):
    result = run_query(obj, f"SELECT to_regclass('{full_table_name}')")

    return process_existing_result(obj, result)


@singledispatch
def process_existing_result(obj, result):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@process_existing_result.register
def _(obj: sa.engine.base.Engine, result):
    return bool(list(result)[0][0])


@process_existing_result.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, result):
    return bool(result.result_rows[0][0])


@singledispatch
def get_one_column_values(obj, result):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@get_one_column_values.register
def _(obj: sa.engine.base.Engine, result):
    cols = [line[0] for line in list(result)]
    return cols


@get_one_column_values.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, result):
    cols = [line[0] for line in result.result_rows]
    return cols


def get_table_columns(obj, full_table_name):
    schema, table = full_table_name.split('.')
    sql = f"""
    SELECT name
    FROM system.columns
    WHERE database = '{schema}'
      AND table = '{table}'
    """

    result = run_query(obj, sql)

    return get_one_column_values(obj, result)


def get_table_partitions(obj, full_table_name):
    schema, table = full_table_name.split('.')
    sql = f"""
    SELECT DISTINCT partition
    FROM system.parts
    WHERE database = '{schema}'
      AND table = '{table}'
    """

    result = run_query(obj, sql)

    return get_one_column_values(obj, result)


# def get_last_date(obj, full_table_name, columns, condition=None):
#     query = 'SELECT\n' + \
#             ',\n'.join([f'max(toNullable({c})) as col_{n}' for n, c in enumerate(columns)]) + \
#             f'\nFROM {full_table_name}'
#     if condition:
#         query += f'\nWHERE {condition}'
#     last_date = process_get_last_date(obj, query)
#
#     return last_date


def get_last_date(obj, full_table_name, columns, condition=None):
    query = 'SELECT\n' + \
            ',\n'.join([f'max({c}) as col_{n}' for n, c in enumerate(columns)]) + \
            f'\nFROM {full_table_name}'
    if condition:
        query += f'\nWHERE {condition}'
    last_date = process_get_last_date(obj, query)

    return last_date


@singledispatch
def process_get_last_date(obj, query):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@process_get_last_date.register
def _(obj: sa.engine.base.Engine, query):
    query_res = run_query(obj, query)
    last_date = min((x for x in list(query_res)[0] if x is not None), default=None)
    return last_date


@process_get_last_date.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, query):
    query_res = run_query(obj, query)
    last_date = min((x for x in list(query_res.result_rows[0][0]) if x is not None), default=None)

    return last_date


def query_to_create(tablename, columns, engine_ch=None, partitioning=None, ordering=None):
    sql = f"CREATE TABLE {tablename}"

    fields_statement = ',\n'.join(columns)
    sql += f"\n(\n{fields_statement}\n)\n"

    if engine_ch:
        sql += f"ENGINE = {engine_ch}\n"
    if partitioning:
        sql += f"PARTITION BY {partitioning}\n"

    if ordering:
        sql += f"ORDER BY ({ordering})\n"

    return sql


def create_table(obj, tablename, columns, engine_ch=None, partitioning=None, ordering=None):
    query = query_to_create(tablename, columns, engine_ch=engine_ch, partitioning=partitioning, ordering=ordering)
    run_query(obj, query)


@singledispatch
def get_data(obj, query):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@get_data.register
def _(obj: sa.engine.base.Engine, query):
    with obj.connect() as con:
        df = pd.read_sql(sa.text(query), con)

    return df


@get_data.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, query):
    return obj.query_df(query)


def write_data_to_existing_table(df, obj, table):
    if if_postgresql_table_exists(obj, table):
        process_write_data(obj, df, table)
    else:
        raise ValueError('Table doesn`t exist')


@singledispatch
def process_write_data(obj, df, table):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@process_write_data.register
def _(obj: sa.engine.base.Engine, df, table):
    schema, name = table.split('.')
    with obj.connect() as con:
        df.to_sql(name, con, schema=schema, if_exists='append', index=False)


@process_write_data.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient, df, table):
    obj.insert_df(table, df)


@singledispatch
def copy_conn_obj(obj):
    raise TypeError(f"Unsupported object type for result processing: {type(obj)}")


@copy_conn_obj.register
def _(obj: sa.engine.base.Engine):
    obj_copy = sa.create_engine(**{k:(f'monitor_{v}' if k == 'session_id' else v) for k, v in obj.initialization_params.items()})

    return obj_copy


@copy_conn_obj.register
def _(obj: clickhouse_connect.driver.httpclient.HttpClient):
    obj_copy = clickhouse_connect.get_client(**{k:(f'monitor_{v}' if k == 'session_id' else v) for k, v in obj.initialization_params.items()})
    return obj_copy


def with_progress(time_pause=5):
    def decorator(func):
        def wrapper(obj, query, *args, **kwargs):

            progress_bar = tqdm(desc="ClickHouse Query", total=100, unit="%", position=0, leave=True, ncols=100)

            def monitor():
                while True:
                    obj_monitor = copy_conn_obj(obj)

                    query_escaped = query[0:query.find("'")] + '%'
                    resp_df = get_data(obj_monitor, f"""
                        SELECT 
                            read_rows, total_rows_approx, 
                            toString(round(memory_usage/1024/1024, 2)) || ' MB' AS memory_MB_usage
                        FROM system.processes
                        WHERE query ILIKE '{query_escaped}'
                    """)

                    if not resp_df.empty:
                        read_rows, total_rows, memory = resp_df.values[0]
                        if total_rows:
                            progress_bar.n = min(int(read_rows / total_rows * 100), 100)
                            progress_bar.set_postfix(memory=memory)
                            progress_bar.refresh()
                            if progress_bar.n >= 100:
                                break
                    else:
                        break

                    time.sleep(time_pause)

                progress_bar.n = 100
                progress_bar.refresh()
                progress_bar.close()

            monitor_thread = threading.Thread(target=monitor)
            monitor_thread.start()

            result = func(obj, query, *args, **kwargs)

            monitor_thread.join()

            return result

        return wrapper

    return decorator


@with_progress()
def monitored_get_data(obj, query):
    return get_data(obj, query)


@with_progress()
def monitored_run_query(obj, query):
    return run_query(obj, query)