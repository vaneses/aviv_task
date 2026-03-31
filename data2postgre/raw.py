import argparse
import logging
import sys
import os
import requests
import shutil

import pandas as pd

from datetime import datetime
from yaml import load, Loader, Dumper
from pathlib import Path

import utils
import s3_tools as s3_tools
from connections import connections as cons

CLOUDFARE_BUCKET = 'aviv-task'
CLOUDFARE_ENDPOINT_URL = 'https://2ea3cf3a993da06ab307d63c7da1a748.r2.cloudflarestorage.com'

def get_arguments():
    parser = argparse.ArgumentParser(description='Run sqoop import job from YAML definition')
    parser.add_argument('-f', '--file', required=True, metavar='JOB_DEFINITON_FILE',
                        help='Job definition file in YAML format')
    parser.add_argument('-db', '--database', help='Database name', required=False,
                        default='aviv_task')
    parser.add_argument('-td', "--tmp_dir", help='Tmp dir for save filen',
                        default='tmp_dir')
    parser.add_argument('-s3p', "--s3_prefix", help='Prefix of s3 credentials',
                        default='s3_access_key')
    arguments = parser.parse_args()

    return arguments


def setup_logging():
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s\t[%(levelname)s] %(message)s")
    log = logging.getLogger(__name__)

    return log


def get_s3_keys(s3_prefix):
    if os.environ.get(f'{s3_prefix}__id') is not None and os.environ.get(f'{s3_prefix}__id') != '' \
            and os.environ.get(f'{s3_prefix}__secret') is not None and os.environ.get(f'{s3_prefix}__secret') != '':
        return {
            "id": os.environ.get(f'{s3_prefix}__id'),
            "secret": os.environ.get(f'{s3_prefix}__secret')
        }
    else:
        raise ValueError(f"Not setup evirons: {s3_prefix}__id and {s3_prefix}__secret")


def get_s3_data(keys, config, loaded_files, tmp_dir,
                bucket=CLOUDFARE_BUCKET, endpoint_url=CLOUDFARE_ENDPOINT_URL):

    files = s3_tools.list_files_in_directory(
        bucket,
        directory=config["source"]["directory"],
        region='auto',
        endpoint_url=endpoint_url,
        access_key=keys['id'],
        secret_key=keys['secret']
    )

    new_files = [
        f for f in files
        if f['Filename'] not in loaded_files
           and f['Filename'].startswith(config["source"]["prefix_file"])
    ]

    if not new_files:
        return None

    else:
        df = None
        for new_file in new_files:
            dest = f'{tmp_dir}/download.csv'
            s3_tools.download_file(
                bucket, new_file['Key'], dest,
                region='auto',
                endpoint_url=endpoint_url,
                access_key=keys['id'],
                secret_key=keys['secret']
            )
            df = pd.read_csv(dest)[config["source"]["fields"]]

            if not df.empty:
                break

        if df is None or df.empty:
            return None

        else:
            df['file_name'] = new_file['Filename']
            df['load_dt'] = datetime.now()
            df = utils.normalize_df(df, config)

            return df


def get_all_loaded_files(eng, table):
    sql = f'SELECT DISTINCT file_name from {table}'

    files = utils.get_data(eng, sql)['file_name'].tolist()

    return files


if __name__ == '__main__':
    logger = setup_logging()
    args = get_arguments()

    logger.info("Definition file: " + args.file)
    with open(args.file) as f:
        cfg = load(f, Loader=Loader)

    logger.info("Setting engine")
    creds = cons.get_credentials(prefix=args.database)
    eng = cons.get_postgresql_engine(args.database, creds)

    full_tbl = f"{cfg['target']['schema']}.{cfg['target']['name']}"
    st_full_tbl = f'{full_tbl}_staging'
    sch, st_tbl = st_full_tbl.split('.')

    logger.info("Getting loading files")
    loaded_files = get_all_loaded_files(eng, full_tbl)

    logger.info("Getting s3 key")
    s3_keys = get_s3_keys(args.s3_prefix)

    logger.info("Getting s3 data")
    s3_df = get_s3_data(s3_keys, cfg, loaded_files, args.tmp_dir)

    if s3_df is None:
        logger.info("There is no new data")

    else:
        logger.info("Creating staging table")
        utils.run_query(eng, f'DROP TABLE IF EXISTS {st_full_tbl}')
        utils.create_table(eng, st_full_tbl, cfg['target']['columns'])

        logger.info("Filling staging table")

        utils.write_data_to_existing_table(s3_df, eng, st_full_tbl)

        logger.info("Copying data to target table")
        utils.merge_data(eng, full_tbl, st_full_tbl, cfg)

        logger.info("Droping staging table")
        utils.run_query(eng, f'DROP TABLE {st_full_tbl}')

    logging.info("All done!")
