#!/usr/bin/env python3
'''
@author: Winter Snowfall
@version: 5.21
@date: 22/11/2026
'''

import json
import multiprocessing
import queue
import sqlite3
import signal
import requests
import logging
import argparse
import platform
import difflib
import re
import os
from sys import argv
from configparser import ConfigParser
from datetime import datetime
from time import sleep
from collections import OrderedDict
from logging.handlers import RotatingFileHandler
# uncomment for debugging purposes only
#import traceback

from common.gog_constants_interface import ConstantsInterface

# attempt to import an HTTPS proxy interface implementation
try:
    from common.gog_proxy_interface import ProxyInterface
    PROXY_INTERFACE_IS_IMPORTED = True
except ImportError:
    PROXY_INTERFACE_IS_IMPORTED = False

# conf file block
CONF_FILE_PATH = os.path.join('..', 'conf', 'gog_builds_scan.conf')

# logging configuration block
LOG_FILE_PATH = os.path.join('..', 'logs', 'gog_builds_scan.log')
logger_file_handler = RotatingFileHandler(LOG_FILE_PATH, maxBytes=25165824, backupCount=1, encoding='utf-8')
LOGGER_FORMAT = '%(asctime)s %(levelname)s >>> %(message)s'
logger_file_handler.setFormatter(logging.Formatter(LOGGER_FORMAT))
# logging level for other modules
logging.basicConfig(format=LOGGER_FORMAT, level=logging.ERROR)
logger = logging.getLogger(__name__)
# logging level defaults to INFO, but can be later modified through config file values
logger.setLevel(logging.INFO) # DEBUG, INFO, WARNING, ERROR, CRITICAL
logger.addHandler(logger_file_handler)

# db configuration block
DB_FILE_PATH = os.path.join('..', 'output_db', 'gog_gles.db')

# CONSTANTS
INSERT_BUILD_QUERY = 'INSERT INTO gog_builds VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)'

UPDATE_BUILD_QUERY = ('UPDATE gog_builds SET gb_int_updated = ?, '
                      'gb_int_json_payload = ?, '
                      'gb_int_json_diff = ?, '
                      'gb_total_count = ?, '
                      'gb_count = ?, '
                      'gb_main_version_names = ?, '
                      'gb_branch_version_names = ?, '
                      'gb_has_private_branches = ? '
                      'WHERE gb_int_id = ? AND gb_int_os = ?')

INSERT_INSTALLERS_DELTA_QUERY = 'INSERT INTO gog_installers_delta VALUES (?,?,?,?,?,?,?,?,?,?,?)'

UPDATE_INSTALLERS_DELTA_QUERY = ('UPDATE gog_installers_delta SET gid_int_updated = ?, '
                                 'gid_int_latest_galaxy_build = ?, '
                                 'gid_int_latest_installer_version = ? '
                                 'WHERE gid_int_id = ? AND gid_int_os = ? AND gid_int_fixed IS NULL')

# supported build OSes, with valid API endpoints
SUPPORTED_OSES = ('windows', 'osx')

def sigterm_handler(signum, frame):
    # exceptions may happen here as well due to logger syncronization mayhem on shutdown
    try:
        logger.debug('Stopping scan due to SIGTERM...')
    except:
        pass

    raise SystemExit(0)

def sigint_handler(signum, frame):
    # exceptions may happen here as well due to logger syncronization mayhem on shutdown
    try:
        logger.debug('Stopping scan due to SIGINT...')
    except:
        pass

    raise SystemExit(0)

def gog_builds_query(process_tag, product_id, os_value, scan_mode,
                     https_proxy, db_lock, session, db_connection):

    builds_url = f'https://content-system.gog.com/products/{product_id}/os/{os_value}/builds?generation=2'

    try:
        # use an HTTPS proxy if configured to do so
        if https_proxy:
            response = session.get(builds_url, headers=ConstantsInterface.HEADERS, cookies=ConstantsInterface.COOKIES,
                                   proxies=ProxyInterface.PROXIES, timeout=HTTP_TIMEOUT)
        else:
            response = session.get(builds_url, headers=ConstantsInterface.HEADERS, cookies=ConstantsInterface.COOKIES,
                                   timeout=HTTP_TIMEOUT)

        logger.debug(f'{process_tag}BQ >>> HTTP response code: {response.status_code}.')

        if response.status_code == ConstantsInterface.HTTP_OK:
            try:
                json_parsed = json.loads(response.text, object_pairs_hook=OrderedDict)

                total_count = json_parsed['total_count']
                logger.debug(f'{process_tag}BQ >>> Total count: {total_count}.')
            except:
                logger.warning(f'{process_tag}BQ >>> Unable to retrieve total_count for {product_id}, {os_value}.')
                raise Exception()

            if total_count > 0:
                logger.debug(f'{process_tag}BQ >>> Found builds for id {product_id}, {os_value}...')

                db_cursor = db_connection.execute('SELECT COUNT(*) FROM gog_builds WHERE gb_int_id = ? AND gb_int_os = ?',
                                                  (product_id, os_value))
                entry_count = db_cursor.fetchone()[0]

                # no need to do any processing if an entry is found in 'full' or 'products' scan modes,
                # since that entry will be skipped anyway
                if not (entry_count == 1 and (scan_mode == 'full' or scan_mode == 'products')):

                    json_formatted = json.dumps(json_parsed, sort_keys=True, indent=4, separators=(',', ': '), ensure_ascii=False)

                    count = json_parsed['count']

                    # main and branch version names splitting and annotation logic
                    if len(json_parsed['items']) != 0:
                        main_item_list = []
                        branch_item_list = []

                        for item in json_parsed['items']:
                            if item['version_name'] != '':
                                current_branch = item['branch']
                                current_version_name = item['version_name'].strip()
                                # there are no blank string branches as of now, only null ones
                                if current_branch is not None:
                                    branch_item_list.append(f'{current_version_name} ||| {current_branch}')
                                else:
                                    main_item_list.append(current_version_name)

                        main_version_names = ConstantsInterface.MVF_VALUE_SEPARATOR.join(main_item_list)
                        branch_version_names = ConstantsInterface.MVF_VALUE_SEPARATOR.join(branch_item_list)
                        # older entries may contain only a single un-named version
                        if main_version_names == '': main_version_names = None
                        if branch_version_names == '': branch_version_names = None
                    else:
                        main_version_names = None
                        branch_version_names = None

                    has_private_branches = json_parsed['has_private_branches']

                    db_cursor.execute('SELECT gp_v2_title FROM gog_products WHERE gp_id = ?', (product_id,))
                    result = db_cursor.fetchone()
                    # entries with just hidden builds will not link to any gog_product entry
                    product_name = result[0] if result is not None else None

                if entry_count == 0:
                    # gb_int_nr, gb_int_added, gb_int_removed, gb_int_updated,
                    # gb_int_json_payload, gb_int_json_diff, gb_int_id, gb_int_title,
                    # gb_int_os, gb_total_count, gb_count, gb_main_version_names,
                    # gb_branch_version_names, gb_has_private_branches
                    with db_lock:
                        db_cursor.execute(INSERT_BUILD_QUERY, (None, datetime.now().isoformat(' '), None, None,
                                                               json_formatted, None, product_id, product_name,
                                                               os_value, total_count, count, main_version_names,
                                                               branch_version_names, has_private_branches))
                        db_connection.commit()
                    logger.info(f'{process_tag}BQ +++ Added a new DB entry for {product_id}: {product_name}, {os_value}.')

                elif entry_count == 1:
                    # do not update existing entries in a full or products scan since update/delta scans will take care of that
                    if scan_mode == 'full' or scan_mode == 'products':
                        logger.info(f'{process_tag}BQ >>> Found an existing db entry with id {product_id}, {os_value}. Skipping.')
                    # manual scans will be treated as update scans
                    else:
                        db_cursor.execute('SELECT gb_int_removed, gb_int_json_payload, gb_int_title FROM gog_builds '
                                          'WHERE gb_int_id = ? AND gb_int_os = ?', (product_id, os_value))
                        existing_removed, existing_json_formatted, existing_product_name = db_cursor.fetchone()

                        if existing_removed is not None:
                            logger.debug(f'{process_tag}BQ >>> Found a previously removed entry for {product_id}, {os_value}. Clearing removed status...')
                            with db_lock:
                                db_cursor.execute('UPDATE gog_builds SET gb_int_removed = NULL WHERE gb_int_id = ? AND gb_int_os = ?',
                                                  (product_id, os_value))
                                db_connection.commit()
                            logger.info(f'{process_tag}BQ *** Cleared removed status for {product_id}, {os_value}: {product_name}')

                        if product_name is not None and existing_product_name != product_name:
                            logger.info(f'{process_tag}BQ >>> Found a valid (or new) product name: {product_name}. Updating...')
                            with db_lock:
                                db_cursor.execute('UPDATE gog_builds SET gb_int_title = ? WHERE gb_int_id = ? AND gb_int_os = ?',
                                               (product_name, product_id, os_value))
                                db_connection.commit()
                            logger.info(f'{process_tag}BQ ~~~ Successfully updated product name for DB entry with id {product_id}, {os_value}.')

                        if existing_json_formatted != json_formatted:
                            logger.debug(f'{process_tag}BQ >>> Existing entry for {product_id}, {os_value} is outdated. Updating...')

                            # calculate the diff between the new json and the previous one
                            # (applying the diff on the new json will revert to the previous version)
                            diff_formatted = ''.join([line for line in difflib.unified_diff(json_formatted.splitlines(1),
                                                                                           existing_json_formatted.splitlines(1), n=0)])

                            # gb_int_updated, gb_int_json_payload, gb_int_json_diff,
                            # gb_total_count, gb_count, gb_main_version_names, gb_branch_version_names,
                            # gb_has_private_branches, gb_id (WHERE clause), gb_os (WHERE clause)
                            with db_lock:
                                db_cursor.execute(UPDATE_BUILD_QUERY, (datetime.now().isoformat(' '), json_formatted, diff_formatted,
                                                                       total_count, count, main_version_names, branch_version_names,
                                                                       has_private_branches, product_id, os_value))
                                db_connection.commit()
                            logger.info(f'{process_tag}BQ ~~~ Updated the DB entry for {product_id}: {product_name}, {os_value}.')

            elif scan_mode == 'update' and total_count == 0:

                db_cursor = db_connection.execute('SELECT COUNT(*) FROM gog_builds WHERE gb_int_id = ? AND gb_int_os = ?',
                                                  (product_id, os_value))
                entry_count = db_cursor.fetchone()[0]

                if entry_count == 1:
                    # check to see the existing value for gb_int_removed
                    db_cursor = db_connection.execute('SELECT gb_int_removed, gb_int_title FROM gog_builds WHERE gb_int_id = ? AND gb_int_os = ?',
                                                      (product_id, os_value))
                    existing_delisted, product_name = db_cursor.fetchone()

                    # only alter the entry if not already marked as removed
                    if existing_delisted is None:
                        logger.debug(f'{process_tag}BQ >>> All builds for {product_id}, {os_value} have been removed...')
                        with db_lock:
                            # also reset/clear all other attributes (and diff field) in order to reflect the removal;
                            # previous values will still be stored as part of the attached json payload
                            db_cursor.execute('UPDATE gog_builds SET gb_int_removed = ?, gb_int_json_diff = NULL, gb_total_count = 0, gb_count = 0, '
                                              'gb_main_version_names = NULL, gb_branch_version_names = NULL, gb_has_private_branches = 0 '
                                              'WHERE gb_int_id = ? AND gb_int_os = ?', (datetime.now().isoformat(' '), product_id, os_value))
                            db_connection.commit()
                        logger.warning(f'{process_tag}BQ --- Marked the builds for {product_id}, {os_value}: {product_name} as removed.')
                    else:
                        logger.debug(f'{process_tag}BQ >>> Builds for {product_id}, {os_value} are already marked as removed.')

        else:
            logger.warning(f'{process_tag}BQ >>> HTTP error code {response.status_code} received for {product_id}, {os_value}.')
            raise Exception()

        return True

    # atempt a proxy restart in case of a timeout by raising an exception to the workload_dispatcher
    except requests.Timeout:
        logger.warning(f'{process_tag}BQ >>> HTTP request timed out after {HTTP_TIMEOUT} seconds for {product_id}, {os_value}.')
        raise Exception()

    # sometimes the HTTPS connection encounters SSL errors
    except requests.exceptions.SSLError:
        logger.warning(f'{process_tag}BQ >>> Connection SSL error encountered for {product_id}, {os_value}.')
        return False

    # sometimes the HTTPS connection gets rejected/terminated
    except requests.exceptions.ConnectionError:
        logger.warning(f'{process_tag}BQ >>> Connection error encountered for {product_id}, {os_value}.')
        return False

    except:
        logger.debug(f'{process_tag}BQ >>> Builds query has failed for {product_id}, {os_value}.')
        # uncomment for debugging purposes only
        #logger.error(traceback.format_exc())

        # raise exception to the workload_dispatcher in case the proxy server needs to be restarted -
        # HTTP 429/509 errors will be returned in case of throttling
        if (scan_mode == 'full' and response.status_code is not None and
            response.status_code in ConstantsInterface.PROXY_RESTART_HTTP_CODES):
            raise Exception()

        return False

def worker_process(process_tag, scan_mode, id_queue, db_lock, config_lock,
                   proxy_lock, https_proxy, proxy_event, fail_event, terminate_event):
    # catch SIGTERM and exit gracefully
    signal.signal(signal.SIGTERM, sigterm_handler)
    # catch SIGINT and exit gracefully
    signal.signal(signal.SIGINT, sigint_handler)

    # only scan the first supported OS ('windows') and let update scans detect additional OS builds
    FULL_SCAN_OS_VALUE = SUPPORTED_OSES[0];

    processConfigParser = ConfigParser()

    with requests.Session() as processSession, sqlite3.connect(DB_FILE_PATH) as process_db_connection:
        logger.info(f'{process_tag}>>> Starting worker process...')

        try:
            while not terminate_event.is_set():
                product_id = id_queue.get(True, ConstantsInterface.QUEUE_WAIT_TIMEOUT)

                retry_counter = 0
                retry_counter_validation = True
                proxy_retry_counter = 0
                retries_complete = False
                proxy_restart = False

                while not retries_complete and not terminate_event.is_set():
                    if retry_counter > 0:
                        logger.debug(f'{process_tag}>>> Retry count: {retry_counter}.')

                        if https_proxy:
                            if not proxy_event.is_set():
                                # reset HTTP session
                                processSession = requests.Session()
                                # prevent the retry counter on idle scan threads from
                                # triggering a scan abort during a proxy restart
                                retry_counter_validation = False
                                logger.debug(f'{process_tag}>>> Waiting for HTTPS proxy event...')
                            else:
                                # non-incremental sleep, in case of unexpected HTTP errors
                                # (such as 500) that will not trigger a proxy restart
                                sleep(RETRY_SLEEP_INTERVAL)

                            proxy_event.wait()

                        else:
                            # main iteration incremental sleep
                            sleep((INCREMENTAL_RETRY_BASE ** (retry_counter - 1)) * RETRY_SLEEP_INTERVAL)

                    # skip any processing on wakeup of unsuccessful proxy restarts
                    if not terminate_event.is_set():
                        try:
                            retries_complete = gog_builds_query(process_tag, product_id, FULL_SCAN_OS_VALUE, scan_mode, https_proxy,
                                                                db_lock, processSession, process_db_connection)
                        # exceptions should only be raised to trigger a proxy restart
                        except:
                            if https_proxy:
                                # determine event state in a lock to avoid multiple processes performing proxy restarts
                                with proxy_lock:
                                    if proxy_event.is_set():
                                        proxy_event.clear()
                                        proxy_restart = True

                                # restart the proxy only on the process that has cleared the proxy_event
                                if proxy_restart:
                                    while not retries_complete and not terminate_event.is_set():
                                        proxy_retry_counter += 1

                                        if proxy_retry_counter > RETRY_COUNT:
                                            logger.warning(f'{process_tag}>>> HTTPS proxy IP refresh unsuccessful.')
                                            terminate_event.set()
                                            fail_event.set()
                                            # allow other worker threads to terminate instead of waiting
                                            proxy_event.set()

                                        else:
                                            logger.debug(f'{process_tag}>>> HTTPS proxy retry count: {proxy_retry_counter}.')
                                            # proxy iteration incremental sleep
                                            sleep((INCREMENTAL_RETRY_BASE ** (proxy_retry_counter - 1)) * RETRY_SLEEP_INTERVAL)

                                            logger.warning((f'{process_tag}>>> HTTPS proxy trigger received. '
                                                            f'Refreshing HTTPS proxy IP ({proxy_retry_counter})...'))
                                            ProxyInterface.get_new_proxy_ip()
                                            logger.info(f'{process_tag}>>> HTTPS proxy IP refresh complete.')

                                            try:
                                                # reset HTTP session
                                                processSession = requests.Session()
                                                retries_complete = gog_builds_query(process_tag, product_id, FULL_SCAN_OS_VALUE, scan_mode, https_proxy,
                                                                                    db_lock, processSession, process_db_connection)
                                            except:
                                                retries_complete = False

                            else:
                                logger.critical(f'{process_tag}>>> HTTP exception received. Stopping script...')
                                fail_event.set()
                                terminate_event.set()

                        if retries_complete:
                            # should only worry about proxy_event in case the proxy_iteration_counter is not 0
                            if proxy_retry_counter > 0:
                                logger.info(f'{process_tag}>>> Succesfully retried for {product_id}, {FULL_SCAN_OS_VALUE}.')

                                # reset the proxy_event if a query is successful
                                if not proxy_event.is_set():
                                    # mark the proxy_event as no longer pending
                                    proxy_event.set()
                                    logger.debug(f'{process_tag}>>> HTTPS proxy retry released.')

                            elif retry_counter > 0:
                                logger.info(f'{process_tag}>>> Succesfully retried for {product_id}, {FULL_SCAN_OS_VALUE}.')

                        else:
                            retry_counter += 1
                            # terminate the scan if the RETRY_COUNT limit is exceeded
                            if retry_counter_validation and retry_counter > RETRY_COUNT:
                                logger.critical(f'{process_tag}>>> Request most likely blocked/invalidated by GOG. Terminating process.')
                                fail_event.set()
                                terminate_event.set()
                                if https_proxy:
                                    # mark the proxy_event as no longer pending
                                    proxy_event.set()

                    else:
                        logger.info(f'{process_tag}>>> Terminating after unsuccessful HTTPS proxy IP refresh...')

                if product_id % ID_SAVE_INTERVAL == 0 and not terminate_event.is_set():
                    with config_lock:
                        processConfigParser.read(CONF_FILE_PATH)
                        processConfigParser['FULL_SCAN']['start_id'] = str(product_id)

                        with open(CONF_FILE_PATH, 'w') as file:
                            processConfigParser.write(file)

                    logger.info(f'{process_tag}>>> Processed up to id: {product_id}...')

        # the main process has stopped populating the queue if this exception is raised
        except queue.Empty:
            logger.debug(f'{process_tag}>>> Timed out while waiting for queue.')

        except SystemExit:
            pass

        logger.info(f'{process_tag}>>> Stopping worker process...')

        with db_lock:
            process_db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

if __name__ == "__main__":
    # catch SIGTERM and exit gracefully
    signal.signal(signal.SIGTERM, sigterm_handler)
    # catch SIGINT and exit gracefully
    signal.signal(signal.SIGINT, sigint_handler)

    if platform.system() == 'Linux':
        multiprocessing.set_start_method('fork')

    parser = argparse.ArgumentParser(description=('GOG builds scan (part of gog_gles) - a script to call publicly available GOG APIs '
                                                  'in order to retrieve builds information and updates.'))

    group = parser.add_mutually_exclusive_group()
    group.add_argument('-f', '--full', help='Perform a full builds scan', action='store_true')
    group.add_argument('-u', '--update', help='Perform an update builds scan', action='store_true')
    group.add_argument('-p', '--products', help='Perform a products-based builds scan', action='store_true')
    group.add_argument('-d', '--delta', help='Produce a list of ids whose latest builds are exclusive to Galaxy', action='store_true')
    group.add_argument('-m', '--manual', help='Perform a manual builds scan', action='store_true')
    group.add_argument('-r', '--removed', help='Perform a scan on all the removed builds', action='store_true')

    args = parser.parse_args()

    configParser = ConfigParser()

    try:
        configParser.read(CONF_FILE_PATH)

        # parsing generic parameters
        general_section = configParser['GENERAL']
        LOGGING_LEVEL = general_section.get('logging_level').upper()

        # DEBUG, INFO, WARNING, ERROR, CRITICAL
        # remains set to INFO if none of the other valid log levels are specified
        if LOGGING_LEVEL == 'INFO':
            pass
        elif LOGGING_LEVEL == 'DEBUG':
            logger.setLevel(logging.DEBUG)
        elif LOGGING_LEVEL == 'WARNING':
            logger.setLevel(logging.WARNING)
        elif LOGGING_LEVEL == 'ERROR':
            logger.setLevel(logging.ERROR)
        elif LOGGING_LEVEL == 'CRITICAL':
            logger.setLevel(logging.CRITICAL)

        scan_mode = general_section.get('scan_mode')
        # ids that will be skipped, for one reason or another
        SKIP_IDS = [int(product_id.strip()) for product_id in
                    general_section.get('skip_ids').split(',') if product_id != '']
        HTTP_TIMEOUT = general_section.getint('http_timeout')
        RETRY_COUNT = general_section.getint('retry_count')
        RETRY_SLEEP_INTERVAL = general_section.getint('retry_sleep_interval')
        INCREMENTAL_RETRY_BASE = general_section.getint('incremental_retry_base')

        # parsing proxy parameters
        proxy_section = configParser['PROXY']
        HTTPS_PROXY = PROXY_INTERFACE_IS_IMPORTED and proxy_section.getboolean('https_proxy')
        START_PROXY = proxy_section.getboolean('start_proxy')
        # these paths can be relative to the user's home folder
        PROXY_BINARY_PATH = os.path.expanduser(proxy_section.get('proxy_binary_path'))
        PROXY_CONF_PATH = os.path.expanduser(proxy_section.get('proxy_conf_path'))
        # parsing constants
        PROXY_STARTUP_DELAY = proxy_section.getint('proxy_startup_delay')
    except:
        logger.critical('Could not parse configuration file. Please make sure the appropriate structure is in place!')
        raise SystemExit(1)

    logger.info('*** Running BUILDS scan script ***')

    # detect any parameter overrides and set the scan_mode accordingly
    if len(argv) > 1:
        logger.info('Command-line parameter mode override detected.')

        if args.full:
            scan_mode = 'full'
        elif args.update:
            scan_mode = 'update'
        elif args.products:
            scan_mode = 'products'
        elif args.delta:
            scan_mode = 'delta'
        elif args.manual:
            scan_mode = 'manual'
        elif args.removed:
            scan_mode = 'removed'

    # inter-process resources locks
    db_lock = multiprocessing.Lock()
    config_lock = multiprocessing.Lock()
    proxy_lock = multiprocessing.Lock()
    # shared process events
    proxy_event = multiprocessing.Event()
    proxy_event.set()
    terminate_event = multiprocessing.Event()
    terminate_event.clear()
    fail_event = multiprocessing.Event()
    fail_event.clear()

    # for HTTPS proxy use
    if HTTPS_PROXY:
        logger.warning('+++ HTTPS proxy mode enabled +++')

        # set up the proxy interface
        ProxyInterface.logger = logger
        ProxyInterface.proxy_binary_path = PROXY_BINARY_PATH
        ProxyInterface.proxy_conf_path = PROXY_CONF_PATH
        ProxyInterface.proxy_startup_delay = PROXY_STARTUP_DELAY

        if START_PROXY:
            logger.info('Starting HTTPS proxy process...')
            # optionally also stop any existing proxy instances
            #ProxyInterface.stop_proxy_process()
            ProxyInterface.start_proxy_process()

    match scan_mode:
        case 'full':
            logger.info('--- Running in FULL scan mode ---')

            full_scan_section = configParser['FULL_SCAN']
            ID_SAVE_INTERVAL = full_scan_section.getint('id_save_interval')
            # number of active connection processes
            CONNECTION_PROCESSES = full_scan_section.getint('connection_processes')
            # STOP_ID = 2147483647, in order to scan the full range,
            # stopping at the upper limit of a 32 bit signed integer type
            STOP_ID = full_scan_section.getint('stop_id')
            # product_id will restart from scan_id
            product_id = full_scan_section.getint('start_id')
            # reduce starting point by a save interval to account for any process overlap
            if product_id > ID_SAVE_INTERVAL: product_id -= ID_SAVE_INTERVAL

            logger.info(f'Restarting scan from id: {product_id}.')

            stop_id_reached = False
            id_queue = multiprocessing.Queue(CONNECTION_PROCESSES * 2)
            process_list = []

            try:
                for process_no in range(CONNECTION_PROCESSES):
                    # apply spacing to single digit process_no for nicer logging in case of 10+ processes
                    PROCESS_LOGGING_FILLER = '0' if CONNECTION_PROCESSES > 9 and process_no < 9 else ''
                    process_tag_nice = ''.join(('P#', PROCESS_LOGGING_FILLER, str(process_no + 1), ' '))

                    process = multiprocessing.Process(target=worker_process,
                                                      args=(process_tag_nice, scan_mode, id_queue, db_lock, config_lock,
                                                            proxy_lock, HTTPS_PROXY, proxy_event, fail_event, terminate_event),
                                                      daemon=True)
                    process.start()
                    process_list.append(process)
                    sleep(ConstantsInterface.PROCESS_START_WAIT_INTERVAL)

                while not stop_id_reached and not terminate_event.is_set():
                    try:
                        if product_id not in SKIP_IDS:
                            id_queue.put(product_id, True, ConstantsInterface.QUEUE_WAIT_TIMEOUT)
                            logger.debug(f'Processing the following id: {product_id}.')
                        else:
                            logger.warning(f'Skipping the following id: {product_id}.')

                        product_id += 1

                        if product_id > STOP_ID:
                            logger.info(f'Stop id of {STOP_ID} reached. Halting processing...')
                            stop_id_reached = True

                    except queue.Full:
                        logger.debug('Timed out on queue insert.')

            except SystemExit:
                try:
                    terminate_event.set()
                    logger.info('Stopping full scan...')
                except:
                    terminate_event.set()

            finally:
                logger.info('Waiting for the worker processes to complete...')

                for process in process_list:
                    process.join()

                logger.info('The worker processes have been stopped.')

        case 'update':
            logger.info('--- Running in UPDATE scan mode ---')

            update_scan_section = configParser['UPDATE_SCAN']

            try:
                last_id = update_scan_section.getint('last_id')
            except ValueError:
                last_id = 0

            ID_SAVE_FREQUENCY = update_scan_section.getint('id_save_frequency')

            if last_id > 0:
                logger.info(f'Restarting update scan from id: {last_id}.')

            try:
                with requests.Session() as session, sqlite3.connect(DB_FILE_PATH) as db_connection:
                    db_cursor = db_connection.execute('SELECT DISTINCT gb_int_id FROM gog_builds WHERE gb_int_removed IS NULL AND '
                                                      'gb_int_id > ? ORDER BY 1', (last_id,))
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all applicable product ids from the DB...')

                    last_id_counter = 0

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.debug(f'Now processing id {current_product_id}...')

                            for os_value in SUPPORTED_OSES:
                                retries_complete = False
                                retry_counter = 0

                                while not retries_complete and not terminate_event.is_set():
                                    if retry_counter > 0:
                                        sleep_interval = (INCREMENTAL_RETRY_BASE ** (retry_counter - 1)) * RETRY_SLEEP_INTERVAL
                                        logger.info(f'Sleeping for {sleep_interval} seconds due to throttling...')
                                        sleep(sleep_interval)

                                    retries_complete = gog_builds_query('', current_product_id, os_value, scan_mode,
                                                                        HTTPS_PROXY, db_lock, session, db_connection)

                                    if retries_complete:
                                        if retry_counter > 0:
                                            logger.info(f'Succesfully retried for {current_product_id}, {os_value}.')

                                        last_id_counter += 1

                                    else:
                                        retry_counter += 1
                                        # terminate the scan if the RETRY_COUNT limit is exceeded
                                        if retry_counter > RETRY_COUNT:
                                            logger.critical('Retry count exceeded, terminating scan!')
                                            fail_event.set()
                                            terminate_event.set()
                        else:
                            logger.warning(f'Skipping the following id: {current_product_id}.')

                        if last_id_counter % ID_SAVE_FREQUENCY == 0 and not terminate_event.is_set():
                            configParser.read(CONF_FILE_PATH)
                            configParser['UPDATE_SCAN']['last_id'] = str(current_product_id)

                            with open(CONF_FILE_PATH, 'w') as file:
                                configParser.write(file)

                            logger.info(f'Saved scan up to last_id of {current_product_id}.')

                    db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

            except SystemExit:
                terminate_event.set()
                logger.info('Stopping update scan...')

        case 'products':
            logger.info('--- Running in PRODUCTS scan mode ---')

            try:
                with requests.Session() as session, sqlite3.connect(DB_FILE_PATH) as db_connection:
                    # select all existing ids from the gog_products table which are not already present in the
                    # gog_builds table and atempt to scan them from matching builds API entries
                    db_cursor = db_connection.execute('SELECT gp_id FROM gog_products WHERE gp_id NOT IN '
                                                      '(SELECT DISTINCT gb_int_id FROM gog_builds ORDER BY 1) '
                                                      'ORDER BY 1')
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all applicable product ids from the DB...')

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.debug(f'Now processing id {current_product_id}...')

                            for os_value in SUPPORTED_OSES:
                                retries_complete = False
                                retry_counter = 0

                                while not retries_complete and not terminate_event.is_set():
                                    if retry_counter > 0:
                                        sleep_interval = (INCREMENTAL_RETRY_BASE ** (retry_counter - 1)) * RETRY_SLEEP_INTERVAL
                                        logger.info(f'Sleeping for {sleep_interval} seconds due to throttling...')
                                        sleep(sleep_interval)

                                    retries_complete = gog_builds_query('', current_product_id, os_value, scan_mode,
                                                                        HTTPS_PROXY, db_lock, session, db_connection)

                                    if retries_complete:
                                        if retry_counter > 0:
                                            logger.info(f'Succesfully retried for {current_product_id}, {os_value}.')
                                    else:
                                        retry_counter += 1
                                        # terminate the scan if the RETRY_COUNT limit is exceeded
                                        if retry_counter > RETRY_COUNT:
                                            logger.critical('Retry count exceeded, terminating scan!')
                                            fail_event.set()
                                            terminate_event.set()
                        else:
                            logger.warning(f'Skipping the following id: {current_product_id}.')

                    db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

            except SystemExit:
                terminate_event.set()
                logger.info('Stopping products scan...')

        case 'delta':
            logger.info('--- Running in DELTA scan mode ---')

            # strip any punctuation or other grouping characters from builds/versions
            STRIP_OUT_CHARS = [' ', ',', '.', '-', '_', '[', ']', '(', ')', '{', '}', '/', '\\']
            # build a dictionary for translation-based removal
            STRIP_OUT_DICT = {ord(strip_out_char): None for strip_out_char in STRIP_OUT_CHARS}
            # static regex pattern for removing end-of-string RC identifier from builds/installers
            GOG_RC_REMOVAL_REGEX = re.compile(r'RC[0-9]{1}$')
            # static regex pattern for removing end-of-string GOG version strings from builds/installers
            GOG_VERSION_REMOVAL_REGEX = re.compile(r'GOG[0-9]{0,5}$')

            detected_discrepancies = {'windows': [], 'osx': []}

            try:
                with sqlite3.connect(DB_FILE_PATH) as db_connection:
                    # select all existing ids from the gog_builds table (with valid builds) that are also present in the gog_files table
                    db_cursor = db_connection.execute('SELECT gb_int_id, gb_int_os, gb_int_title, gb_main_version_names FROM gog_builds '
                                                      'WHERE gb_main_version_names IS NOT NULL AND gb_int_id IN '
                                                      '(SELECT DISTINCT gf_int_id FROM gog_files WHERE gf_int_removed IS NULL ORDER BY 1)'
                                                      ' ORDER BY 1')
                    delta_list = db_cursor.fetchall()
                    logger.debug('Retrieved all applicable product ids from the DB...')

                    for delta_entry in delta_list:
                        current_product_id = delta_entry[0]
                        current_os_value = delta_entry[1]
                        # 'osx' compatible products have installer OS field values of 'mac', not 'osx'...
                        current_os_files = 'mac' if current_os_value == 'osx' else current_os_value
                        logger.debug(f'Now processing id {current_product_id}, {current_os_value}...')

                        current_product_title = delta_entry[2]

                        current_main_version_names = delta_entry[3].split(ConstantsInterface.MVF_VALUE_SEPARATOR)
                        logger.debug(f'Current builds main version names are: {current_main_version_names}.')

                        # restricing languages to 'en' only will solve a lot of version discrepancy problems,
                        # as some installers get misversioned non-english languages added at later points in time,
                        # however the following titles will no longer be tracked because of this
                        # (mentioning them here for future reference):
                        #
                        # Kajko i Kokosz    1720224179    pl
                        # Wolfenstein II: The New Colossus German Edition    1285433790    de
                        # Anstoss 2 Gold Edition    1808817480    de
                        # ANSTOSS 3: Der Fußballmanager    1886141726    de
                        #
                        db_cursor = db_connection.execute('SELECT DISTINCT gf_version FROM gog_files WHERE gf_int_id = ? AND gf_int_removed IS NULL '
                                                          'AND gf_language = \'en\' AND gf_int_download_type = \'installer\' AND gf_os = ? '
                                                          'AND gf_version IS NOT NULL ORDER BY gf_int_added DESC LIMIT 1',
                                                          (current_product_id, current_os_files))
                        latest_version = db_cursor.fetchone()

                        if latest_version is not None:
                            current_latest_build_version_orig = current_main_version_names[0].strip()
                            logger.debug(f'Current latest main build version is: {current_latest_build_version_orig}.')
                            current_latest_file_version_orig = latest_version[0].strip()
                            logger.debug(f'Current latest file version is: {current_latest_file_version_orig}.')

                            excluded = False

                            # convert to uppercase for comparisons
                            current_latest_build_version = current_latest_build_version_orig.upper()
                            current_latest_file_version = current_latest_file_version_orig.upper()

                            # remove any (A) identifiers from builds/installers
                            current_latest_build_version = current_latest_build_version.replace('(A)', '')
                            current_latest_file_version = current_latest_file_version.replace('(A)', '')

                            # remove any 'GALAXY HOTFIX' and 'GOG HOTFIX' strings from builds/installers
                            current_latest_build_version = current_latest_build_version.replace('GALAXY HOTFIX', '')
                            current_latest_file_version = current_latest_file_version.replace('GALAXY HOTFIX', '')
                            current_latest_build_version = current_latest_build_version.replace('GOG HOTFIX', '')
                            current_latest_file_version = current_latest_file_version.replace('GOG HOTFIX', '')

                            # remove punctuation/formatting/grouping characters
                            current_latest_build_version = current_latest_build_version.translate(STRIP_OUT_DICT)
                            current_latest_file_version = current_latest_file_version.translate(STRIP_OUT_DICT)

                            # strip any version/build set that starts with the letter 'V'
                            if current_latest_build_version.startswith('V') and current_latest_file_version.startswith('V'):
                                current_latest_build_version = current_latest_build_version[1:]
                                current_latest_file_version = current_latest_file_version[1:]

                            # strip any version/build set that ends with the letter 'A'
                            if current_latest_build_version.endswith('A') and current_latest_file_version.endswith('A'):
                                current_latest_build_version = current_latest_build_version[:-1]
                                current_latest_file_version = current_latest_file_version[:-1]

                            # remove RCX strings
                            current_latest_build_version = GOG_RC_REMOVAL_REGEX.sub('', current_latest_build_version)
                            logger.debug(f'Post RCX comparison build version is: {current_latest_build_version}.')
                            current_latest_file_version = GOG_RC_REMOVAL_REGEX.sub('', current_latest_file_version)
                            logger.debug(f'Post RCX comparison file version is: {current_latest_file_version}.')

                            # remove (GOG-X) strings
                            current_latest_build_version = GOG_VERSION_REMOVAL_REGEX.sub('', current_latest_build_version)
                            logger.debug(f'Post GOG-X comparison build version is: {current_latest_build_version}.')
                            current_latest_file_version = GOG_VERSION_REMOVAL_REGEX.sub('', current_latest_file_version)
                            logger.debug(f'Post GOG-X comparison file version is: {current_latest_file_version}.')

                            # exclude any blank entries (blanked after previous filtering)
                            # as well as some weird corner-case matches due to GOG's versioning madness
                            if current_latest_file_version == '' or current_latest_build_version == '':
                                excluded = True
                            elif current_latest_build_version[0] == 'V' and current_latest_build_version[1:] == current_latest_file_version:
                                excluded = True
                            elif current_latest_build_version[-1] == 'A' and current_latest_build_version[:-1] == current_latest_file_version:
                                excluded = True
                            elif current_latest_build_version[-1] == 'G' and current_latest_build_version[:-1] == current_latest_file_version:
                                excluded = True
                            elif current_latest_file_version[0] == 'V' and current_latest_file_version[1:] == current_latest_build_version:
                                excluded = True
                            elif current_latest_file_version[-1] == 'A' and current_latest_file_version[:-1] == current_latest_build_version:
                                excluded = True

                            if not excluded and current_latest_file_version != current_latest_build_version:
                                # add detected discrepancy to its OS list
                                detected_discrepancies[current_os_value].append(current_product_id)
                                # use MAX on gid_int_false_positive, although there should only ever be one entry
                                db_cursor.execute('SELECT COUNT(*), MAX(gid_int_false_positive) FROM gog_installers_delta WHERE gid_int_id = ? '
                                                  'AND gid_int_os = ? AND gid_int_fixed IS NULL', (current_product_id, current_os_value))
                                installer_delta_entry_count, current_false_positive = db_cursor.fetchone()

                                # false positive status should be set to False for new entries
                                current_false_positive = False if current_false_positive is None else current_false_positive

                                if installer_delta_entry_count != 0:
                                    db_cursor.execute('SELECT COUNT(*) FROM gog_installers_delta WHERE gid_int_id = ? AND gid_int_os = ? '
                                                      'AND gid_int_latest_galaxy_build = ? AND gid_int_latest_installer_version = ? AND gid_int_fixed IS NULL',
                                                      (current_product_id, current_os_value, current_latest_build_version_orig, current_latest_file_version_orig))
                                    installer_version_delta_entry_count = db_cursor.fetchone()[0]

                                    if installer_version_delta_entry_count != 0:
                                        logger.debug(f'Discrepancy already logged for {current_product_id}: {current_product_title}, {current_os_value}. Skipping.')
                                    else:
                                        logger.debug(f'Found outdated discrepancy for {current_product_id}: {current_product_title}, {current_os_value}.')
                                        # gid_int_updated, gid_int_latest_galaxy_build,
                                        # gid_int_latest_installer_version, gid_int_id, gid_int_os
                                        db_cursor.execute(UPDATE_INSTALLERS_DELTA_QUERY, (datetime.now().isoformat(' '), current_latest_build_version_orig,
                                                                                          current_latest_file_version_orig, current_product_id, current_os_value))
                                        db_connection.commit()
                                        logger.info(f'~~~ Successfully updated the entry for {current_product_id}: {current_product_title}, {current_os_value}.')

                                        if current_false_positive:
                                            # any update to a discrepancy should reset the false positive state of an entry,
                                            # but leave the false positive reason in place for tracking purposes
                                            db_cursor.execute('UPDATE gog_installers_delta SET gid_int_false_positive = 0 '
                                                              'WHERE gid_int_id = ? AND gid_int_os = ? AND gid_int_fixed IS NULL',
                                                              (current_product_id, current_os_value))
                                            db_connection.commit()
                                            logger.warning(f'False positive status has been reset for {current_product_id}, {current_os_value}.')

                                else:
                                    logger.debug(f'Found new discrepancy for {current_product_id}: {current_product_title}, {current_os_value}.')
                                    # gid_int_nr, gid_int_added, gid_int_fixed, gid_int_updated, gid_int_id, gid_int_title,
                                    # gid_int_os, gid_int_latest_galaxy_build, gid_int_latest_installer_version,
                                    # gid_int_false_positive, gid_int_false_positive_reason
                                    db_cursor.execute(INSERT_INSTALLERS_DELTA_QUERY, (None, datetime.now().isoformat(' '), None, None, current_product_id, current_product_title,
                                                                                      current_os_value, current_latest_build_version_orig, current_latest_file_version_orig,
                                                                                      current_false_positive, None))
                                    db_connection.commit()
                                    logger.info(f'+++ Successfully added an entry for {current_product_id}: {current_product_title}, {current_os_value}.')

                        else:
                            logger.debug(f'Product with id {current_product_id} is on the exclusion list. Skipping.')

                    # verify if previosly logged discrepancies have been fixed
                    db_cursor.execute('SELECT DISTINCT gid_int_id, gid_int_title, gid_int_os FROM gog_installers_delta WHERE gid_int_fixed IS NULL ORDER BY 1')
                    discrepancy_list = db_cursor.fetchall()

                    for discrepancy in discrepancy_list:
                        current_product_id = discrepancy[0]
                        current_product_title = discrepancy[1]
                        current_os_value = discrepancy[2]

                        if current_product_id not in detected_discrepancies[current_os_value]:
                            logger.debug(f'Discrepancy for {current_product_id}: {current_product_title}, {current_os_value} has been fixed.')
                            # also clear any existing manually set reason if a false positive entry is marked as resolved
                            db_cursor.execute('UPDATE gog_installers_delta SET gid_int_fixed = ?, gid_int_false_positive = 0, gid_int_false_positive_reason = NULL '
                                              'WHERE gid_int_id = ? AND gid_int_os = ? AND gid_int_fixed IS NULL',
                                              (datetime.now().isoformat(' '), current_product_id, current_os_value))
                            db_connection.commit()
                            logger.info(f'--- Successfully updated fixed status for {current_product_id}: {current_product_title}, {current_os_value}.')

                    db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

            except SystemExit:
                terminate_event.set()
                logger.info('Stopping delta scan...')

        case 'manual':
            logger.info('--- Running in MANUAL scan mode ---')

            manual_scan_section = configParser['MANUAL_SCAN']
            id_list = []

            try:
                id_list = [int(product_id.strip()) for product_id in
                        manual_scan_section.get('id_list').split(',') if product_id != '']
            except ValueError:
                logger.critical('Could not parse id list!')
                raise SystemExit(2)

            if len(id_list) == 0:
                logger.warning('Nothing to scan!')
                raise SystemExit(0)

            try:
                with requests.Session() as session, sqlite3.connect(DB_FILE_PATH) as db_connection:
                    for product_id in id_list:
                        logger.info(f'Running scan for id {product_id}...')

                        for os_value in SUPPORTED_OSES:
                            retries_complete = False
                            retry_counter = 0

                            while not retries_complete and not terminate_event.is_set():
                                if retry_counter > 0:
                                    logger.warning(f'Retry number {retry_counter}. Sleeping for {RETRY_SLEEP_INTERVAL}s...')
                                    sleep(RETRY_SLEEP_INTERVAL)
                                    logger.warning(f'Reprocessing id {product_id}...')

                                retries_complete = gog_builds_query('', product_id, os_value, scan_mode,
                                                                    HTTPS_PROXY, db_lock, session, db_connection)

                                if retries_complete:
                                    if retry_counter > 0:
                                        logger.info(f'Succesfully retried for {product_id}, {os_value}.')
                                else:
                                    retry_counter += 1
                                    # terminate the scan if the RETRY_COUNT limit is exceeded
                                    if retry_counter > RETRY_COUNT:
                                        logger.critical('Retry count exceeded, terminating scan!')
                                        fail_event.set()
                                        terminate_event.set()

                    db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

            except SystemExit:
                terminate_event.set()
                logger.info('Stopping manual scan...')

        case 'removed':
            logger.info('--- Running in REMOVED scan mode ---')

            try:
                with requests.Session() as session, sqlite3.connect(DB_FILE_PATH) as db_connection:
                    db_cursor = db_connection.execute('SELECT DISTINCT gb_int_id FROM gog_builds WHERE gb_int_removed IS NOT NULL ORDER BY 1')
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all removed build ids from the DB...')

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.info(f'Running scan for id {current_product_id}...')

                            for os_value in SUPPORTED_OSES:
                                retries_complete = False
                                retry_counter = 0

                                while not retries_complete and not terminate_event.is_set():
                                    if retry_counter > 0:
                                        logger.warning(f'Retry number {retry_counter}. Sleeping for {RETRY_SLEEP_INTERVAL}s...')
                                        sleep(RETRY_SLEEP_INTERVAL)
                                        logger.warning(f'Reprocessing id {current_product_id}...')

                                    retries_complete = gog_builds_query('', current_product_id, os_value, scan_mode,
                                                                        HTTPS_PROXY, db_lock, session, db_connection)

                                    if retries_complete:
                                        if retry_counter > 0:
                                            logger.info(f'Succesfully retried for {current_product_id}, {os_value}.')
                                    else:
                                        retry_counter += 1
                                        # terminate the scan if the RETRY_COUNT limit is exceeded
                                        if retry_counter > RETRY_COUNT:
                                            logger.critical('Retry count exceeded, terminating scan!')
                                            fail_event.set()
                                            terminate_event.set()
                        else:
                            logger.warning(f'Skipping the following id: {current_product_id}.')

                    db_connection.execute(ConstantsInterface.OPTIMIZE_QUERY)

            except SystemExit:
                terminate_event.set()
                logger.info('Stopping removed scan...')

        case _:
            logger.error('Invalid scan mode. Please correct the value in the configuration file!')
            raise SystemExit(3)

    if HTTPS_PROXY and START_PROXY:
        ProxyInterface.stop_proxy_process()

    if not terminate_event.is_set() and scan_mode == 'update':
        logger.info('Resetting last_id parameter...')
        configParser.read(CONF_FILE_PATH)
        configParser['UPDATE_SCAN']['last_id'] = ''

        with open(CONF_FILE_PATH, 'w') as file:
            configParser.write(file)

    logger.info('All done! Exiting...')

    # return a non-zero exit code if a scan failure was encountered
    if terminate_event.is_set() and fail_event.is_set():
        raise SystemExit(4)
