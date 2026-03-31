import argparse
import logging
import sys
from yaml import load, Loader, Dumper

import utils
from connections import connections as cons


logger = logging.getLogger(__name__)

def get_argumentss():
    parser = argparse.ArgumentParser(description='Run sqoop import job from YAML definition')
    parser.add_argument('-f', '--file', required=True, metavar='JOB_DEFINITON_FILE',
                        help='Job definition file in YAML format')
    parser.add_argument('-db', '--database', help='Database name', required=False,
                        default='aviv_task')
    parser.add_argument('-r', '--rewrite', action='store_true', help='Overwrite existing tables')
    arguments = parser.parse_args()

    return arguments


def setup_logging():
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s\t[%(levelname)s] %(message)s")


if __name__ == '__main__':
    setup_logging()
    args = get_argumentss()

    logger.info("Definition file: " + args.file)
    with open(args.file) as f:
        cfg = load(f, Loader=Loader)

    logger.info("Setting engine")
    creds = cons.get_credentials(prefix=args.database)
    eng = cons.get_postgresql_engine(args.database, creds)

    logger.info("Creating tables")
    for name, table in cfg['tables'].items():
        f_tbl = f"{table['schema']}.{table['name']}"

        if utils.if_postgresql_table_exists(eng, f_tbl):
            if args.rewrite:
                logger.info(f"Droping {f_tbl} table")
                utils.run_query(eng, f'DROP TABLE {f_tbl}')
            else:
                raise ValueError(f"Table {f_tbl} exists")

        utils.create_table(eng, f_tbl, table['columns'])
        logger.info(f"Table {f_tbl} is created")

    logger.info("All done!")