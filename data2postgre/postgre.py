import argparse
import logging
import sys

from datetime import datetime, timedelta
from yaml import load, Loader, Dumper

import utils
from connections import connections as cons

RUN_MODE_INITIAL = 'initial'
RUN_MODE_INCREMENTAL = 'incremental'


# def valid_date(date_string, date_format):
#     try:
#         return datetime.strptime(date_string, date_format).strftime(date_format)
#     except ValueError:
#         raise argparse.ArgumentTypeError(f"Not a valid to date format format '{date_format}': '{date_string}'.")


def get_arguments():
    parser = argparse.ArgumentParser(description='Run sqoop import job from YAML definition')
    parser.add_argument('-f', '--file', required=True, metavar='JOB_DEFINITON_FILE',
                        help='Job definition file in YAML format')
    parser.add_argument('-m', '--mode', help='Mode of operation',
                        choices=[RUN_MODE_INITIAL, RUN_MODE_INCREMENTAL],
                        default=RUN_MODE_INCREMENTAL)
    parser.add_argument('-db', '--database', help='Database name', required=False,
                        default='aviv_task')
    # parser.add_argument('-cdt', "--calc_datetime", default=None,
    #                     help="The calс date in format, which you provide in yaml config")
    arguments = parser.parse_args()

    # with open(arguments.file) as f:
    #     config = load(f, Loader=Loader)
    #
    # date_format = config['params'].get('date_format', '%Y-%m-%d %H:%M:%S')
    # config['params']['date_format'] = date_format

    # if arguments.calc_datetime:
    #     arguments.calc_datetime = valid_date(arguments.calc_datetime, date_format)
    # else:
    #     arguments.calc_datetime = datetime.now().strftime(date_format)

    return arguments


def setup_logging():
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s\t[%(levelname)s] %(message)s")
    log = logging.getLogger(__name__)

    return log


def get_dts_to_update_old(update_datetime, calc_datetime, params):

    datetimes = []
    current_dt = datetime.strptime(update_datetime, params['date_format'])
    while current_dt < datetime.strptime(calc_datetime, params['date_format']):
        datetimes.append(current_dt.strftime(params['date_format']))
        current_dt += timedelta(**params['frequency'])

    return datetimes


def get_dts_to_update(update_datetime_str, calc_datetime_str, params):
    datetimes = []
    current_datetime = datetime.strptime(update_datetime_str, params['date_format'])
    calc_datetime = datetime.strptime(calc_datetime_str, params['date_format'])

    if current_datetime < calc_datetime:
        if 'frequency' in params:
            next_datetime = current_datetime + timedelta(**params['frequency'])

            while next_datetime < calc_datetime:
                datetimes.append(
                    (current_datetime.strftime(params['date_format']), next_datetime.strftime(params['date_format']))
                )
                current_datetime, next_datetime = next_datetime, next_datetime + timedelta(**params['frequency'])

        datetimes.append(
            (current_datetime.strftime(params['date_format']), calc_datetime.strftime(params['date_format']))
        )

    return datetimes


def fill_staging_table(obj, config, target_table):

    query = config['source']['sql'].format(
        **{
            **config['source'].get('params', {}), **config.get('params', {}),
            **{'target_table': f"{config['target']['schema']}.{config['target']['name']}"}
        }
    )
    utils.run_query(obj, query)


if __name__ == '__main__':
    logger = setup_logging()
    args = get_arguments()

    logger.info("Definition file: " + args.file)
    with open(args.file) as f:
        cfg = load(f, Loader=Loader)

    logger.info("Definition file: " + args.file)
    logger.info("Mode: " + args.mode)
    logger.info("Setting postgre connection")

    creds = cons.get_credentials(prefix=args.database)
    eng = cons.get_postgresql_engine(args.database, creds)

    full_tbl = f"{cfg['target']['schema']}.{cfg['target']['name']}"
    st_full_tbl = f'{full_tbl}_staging'
    sch, st_tbl = st_full_tbl.split('.')

    flag_exist = utils.if_postgresql_table_exists(eng, full_tbl)
    if not flag_exist:
        if args.mode == RUN_MODE_INCREMENTAL:
            logger.info("Target table does not exist, but mode setup to incremental, switch to initial")
            args.mode = RUN_MODE_INITIAL
    else:
        if args.mode == RUN_MODE_INITIAL:
            logger.info("Target table exists, but mode setup to initial, table is going to be reload")
            logger.info(f"Removing existing table {full_tbl}")
            utils.run_query(eng, f'DROP TABLE IF EXISTS {full_tbl}')

    if args.mode == RUN_MODE_INITIAL:
        logger.info("Creating target table")
        utils.create_table(eng, full_tbl, cfg['target']['columns'])

    logger.info("Creating staging table")
    utils.run_query(eng, f'DROP TABLE IF EXISTS {st_full_tbl}')
    utils.create_table(eng, st_full_tbl, cfg['target']['columns'])

    logger.info("Filling staging table")
    fill_staging_table(eng, cfg, st_full_tbl)


    logger.info("Copying data to target table")
    utils.merge_data(eng, full_tbl, st_full_tbl, cfg)

    logger.info("Droping staging table")
    utils.run_query(eng, f'DROP TABLE {st_full_tbl}')

    logger.info("All done!")
