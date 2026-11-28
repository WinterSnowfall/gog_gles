#!/usr/bin/env python3
'''
@author: Winter Snowfall
@version: 5.22
@date: 28/11/2026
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
CONF_FILE_PATH = os.path.join('..', 'conf', 'gog_releases_scan.conf')

# logging configuration block
LOG_FILE_PATH = os.path.join('..', 'logs', 'gog_releases_scan.log')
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

INSERT_ID_QUERY = 'INSERT INTO gog_releases VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)'

UPDATE_ID_QUERY = ('UPDATE gog_releases SET gr_int_updated = ?, '
                   'gr_int_json_payload = ?, '
                   'gr_int_json_diff = ?, '
                   'gr_title = ?, '
                   'gr_type = ?, '
                   'gr_supported_oses = ?, '
                   'gr_genres = ?, '
                   'gr_series = ?, '
                   'gr_first_release_date = ?, '
                   'gr_visible_in_library = ?, '
                   'gr_aggregated_rating = ? WHERE gr_external_id = ?')

# CONSTANTS
# non-standard unicode values (either encoded or not) which need to be purged from the JSON API output;
# the state of being encoded or not encoded in the original text output seems to depend on some form
# of unicode string black magic that I can't quite understand...
JSON_UNICODE_REMOVAL_REGEX = re.compile(r'|\\u0092|\\u0093|\\u0094|\\u0097')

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

def gog_releases_query(process_tag, release_id, scan_mode, https_proxy, db_lock, session, db_connection):

    releases_url = f'https://gamesdb.gog.com/platforms/gog/external_releases/{release_id}'

    try:
        # use an HTTPS proxy if configured to do so
        if https_proxy:
            response = session.get(releases_url, headers=ConstantsInterface.HEADERS, cookies=ConstantsInterface.COOKIES,
                                   proxies=ProxyInterface.PROXIES, timeout=HTTP_TIMEOUT)
        else:
            response = session.get(releases_url, headers=ConstantsInterface.HEADERS, cookies=ConstantsInterface.COOKIES,
                                   timeout=HTTP_TIMEOUT)

        logger.debug(f'{process_tag}RQ >>> HTTP response code: {response.status_code}.')

        if response.status_code == ConstantsInterface.HTTP_OK:
            if scan_mode == 'full':
                logger.info(f'{process_tag}RQ >>> Releases query for id {release_id} has returned a valid response...')

            db_cursor = db_connection.execute('SELECT COUNT(*) FROM gog_releases WHERE gr_external_id = ?', (release_id,))
            entry_count = db_cursor.fetchone()[0]

            if not (entry_count == 1 and scan_mode == 'full'):
                # ignore unicode control characters which can be part of release summaries;
                # these chars do absolutely nothing relevant but can mess with SQL imports/export and sometimes
                # even with unicode conversions from and to the db... why do you do this, GOG, why???
                filtered_response = JSON_UNICODE_REMOVAL_REGEX.sub('', response.text)

                json_parsed = json.loads(filtered_response, object_pairs_hook=OrderedDict)
                json_formatted = json.dumps(json_parsed, sort_keys=True, indent=4, separators=(',', ': '), ensure_ascii=False)

                # process unmodified fields
                #release_id = json_parsed['external_id']
                release_title = json_parsed['title']['*'].strip()
                release_type = json_parsed['type']
                # process supported oses
                supported_oses = ConstantsInterface.MVF_VALUE_SEPARATOR.join(sorted([os['slug'] for os in json_parsed['supported_operating_systems']]))
                if supported_oses == '': supported_oses = None
                # process genres
                genres = ConstantsInterface.MVF_VALUE_SEPARATOR.join(sorted([genre['name']['*'] for genre in json_parsed['game']['genres']]))
                if genres == '': genres = None
                # process unmodified fields
                try:
                    series = json_parsed['game']['series']['name']
                except KeyError:
                    series = None
                first_release_date = json_parsed['game']['first_release_date']
                if first_release_date is not None:
                    # ISO 8601 allows omitting the T delimiter in the extended format
                    # and sqlite datetime functions use RFC 3339, which omits it by default
                    first_release_date = first_release_date.replace('T', ' ')
                visible_in_library = json_parsed['game']['visible_in_library']
                aggregated_rating = json_parsed['game']['aggregated_rating']

            if entry_count == 0:
                with db_lock:
                    # gr_int_nr, gr_int_added, gr_int_delisted, gr_int_updated,
                    # gr_int_json_payload, gr_int_json_diff, gr_external_id, gr_title,
                    # gr_type, gr_supported_oses, gr_genres, gr_series,
                    # gr_first_release_date, gr_visible_in_library, gr_aggregated_rating
                    db_cursor.execute(INSERT_ID_QUERY, (None, datetime.now().isoformat(' '), None, None,
                                                        json_formatted, None, release_id, release_title,
                                                        release_type, supported_oses, genres, series,
                                                        first_release_date, visible_in_library, aggregated_rating))
                    db_connection.commit()
                logger.info(f'{process_tag}RQ +++ Added a new DB entry for {release_id}: {release_title}.')

            elif entry_count == 1:
                # do not update existing entries in a full scan, since update/delta scans will take care of that
                if scan_mode == 'full':
                    logger.info(f'{process_tag}RQ >>> Found an existing db entry with id {release_id}. Skipping.')

                else:
                    db_cursor.execute('SELECT gr_int_delisted, gr_int_json_payload FROM gog_releases WHERE gr_external_id = ?', (release_id,))
                    existing_delisted, existing_json_formatted = db_cursor.fetchone()

                    # clear the delisted status if an id is relisted (should only happen rarely)
                    if existing_delisted is not None:
                        logger.debug(f'{process_tag}RQ >>> Found a previously delisted entry with id {release_id}. Removing delisted status...')
                        with db_lock:
                            db_cursor.execute('UPDATE gog_releases SET gr_int_delisted = NULL WHERE gr_external_id = ?', (release_id,))
                            db_connection.commit()
                        logger.info(f'{process_tag}RQ *** Removed delisted status for {release_id}: {release_title}.')

                    if existing_json_formatted != json_formatted:
                        logger.debug(f'{process_tag}RQ >>> Existing entry for {release_id} is outdated. Updating...')

                        # calculate the diff between the new json and the previous one
                        # (applying the diff on the new json will revert to the previous version)
                        if existing_json_formatted is not None:
                            diff_formatted = ''.join([line for line in difflib.unified_diff(json_formatted.splitlines(1),
                                                                                            existing_json_formatted.splitlines(1), n=0)])
                        else:
                            diff_formatted = None

                        with db_lock:
                            # gr_int_updated, gr_int_json_payload, gr_int_json_diff,
                            # gr_title, gr_type, gr_supported_oses, gr_genres, gr_series,
                            # gr_first_release_date, gr_visible_in_library, gr_aggregated_rating, gr_external_id (WHERE clause)
                            db_cursor.execute(UPDATE_ID_QUERY, (datetime.now().isoformat(' '), json_formatted, diff_formatted,
                                                                release_title, release_type, supported_oses, genres, series,
                                                                first_release_date, visible_in_library, aggregated_rating, release_id))
                            db_connection.commit()
                        logger.info(f'{process_tag}RQ ~~~ Updated the DB entry for {release_id}: {release_title}.')

        # existing ids return a 404 HTTP error code on removal
        elif scan_mode == 'update' and response.status_code == ConstantsInterface.HTTP_NOT_FOUND:
            # check to see the existing value for gp_int_no_longer_listed
            db_cursor = db_connection.execute('SELECT gr_title, gr_int_delisted FROM gog_releases WHERE gr_external_id = ?', (release_id,))
            release_title, existing_delisted = db_cursor.fetchone()

            # only alter the entry if not already marked as no longer listed
            if existing_delisted is None:
                logger.debug(f'{process_tag}RQ >>> Release with id {release_id} has been delisted...')
                with db_lock:
                    # also clear diff field when marking a release as delisted
                    db_cursor.execute('UPDATE gog_releases SET gr_int_delisted = ?, gr_int_json_diff = NULL '
                                      'WHERE gr_external_id = ?', (datetime.now().isoformat(' '), release_id))
                    db_connection.commit()
                logger.info(f'{process_tag}RQ --- Delisted the DB entry for: {release_id}: {release_title}.')
            else:
                logger.debug(f'{process_tag}RQ >>> Release with id {release_id} is already marked as delisted.')

        # unmapped ids will also return a 404 HTTP error code
        elif response.status_code == ConstantsInterface.HTTP_NOT_FOUND:
            logger.debug(f'{process_tag}RQ >>> Release with id {release_id} returned an HTTP 404 error code. Skipping.')

        else:
            logger.warning(f'{process_tag}RQ >>> HTTP error code {response.status_code} received for {release_id}.')
            raise Exception()

        return True

    # atempt a proxy restart in case of a timeout by raising an exception to the workload_dispatcher
    except requests.Timeout:
        logger.warning(f'{process_tag}RQ >>> HTTP request timed out after {HTTP_TIMEOUT} seconds for {release_id}.')
        raise Exception()

    # sometimes the HTTPS connection encounters SSL errors
    except requests.exceptions.SSLError:
        logger.warning(f'{process_tag}RQ >>> Connection SSL error encountered for {release_id}.')
        return False

    # sometimes the HTTPS connection gets rejected/terminated
    except requests.exceptions.ConnectionError:
        logger.warning(f'{process_tag}RQ >>> Connection error encountered for {release_id}.')
        return False

    except:
        logger.debug(f'{process_tag}RQ >>> External releases query has failed for {release_id}.')
        # uncomment for debugging purposes only
        #logger.error(traceback.format_exc())

        # raise exception to the workload_dispatcher in case the proxy server needs to be restarted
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
                            retries_complete = gog_releases_query(process_tag, product_id, scan_mode, https_proxy, db_lock,
                                                                  processSession, process_db_connection)
                        # exceptions should only be raised to trigger proxy restarts
                        except:
                            if https_proxy:
                                # determine event state in a lock to avoid multiple processes performing proxy restarts
                                with proxy_lock:
                                    if proxy_event.is_set():
                                        proxy_event.clear()
                                        proxy_restart = True

                                if proxy_restart:
                                    while not retries_complete and not terminate_event.is_set():
                                        proxy_retry_counter += 1

                                        if proxy_retry_counter > RETRY_COUNT:
                                            logger.warning(f'{process_tag}>>> HTTPS proxy IP refresh unsuccessful.')
                                            fail_event.set()
                                            terminate_event.set()
                                            # allow other worker threads to terminate instead of waiting
                                            proxy_event.set()

                                        else:
                                            logger.debug(f'{process_tag}>>> HTTPS proxy retry count: {proxy_retry_counter}.')
                                            # proxy iteration incremental sleep
                                            sleep((INCREMENTAL_RETRY_BASE ** (proxy_retry_counter - 1)) * RETRY_SLEEP_INTERVAL)

                                            logger.warning(f'{process_tag}>>> HTTPS proxy trigger received. '
                                                           f'Refreshing HTTPS proxy IP ({proxy_retry_counter})...')
                                            ProxyInterface.get_new_proxy_ip()
                                            logger.info(f'{process_tag}>>> HTTPS proxy IP refresh complete.')

                                            try:
                                                # reset HTTP session
                                                processSession = requests.Session()
                                                retries_complete = gog_releases_query(process_tag, product_id, scan_mode, https_proxy, db_lock,
                                                                                      processSession, process_db_connection)
                                            except:
                                                retries_complete = False

                            else:
                                logger.critical(f'{process_tag}>>> HTTP exception received. Stopping script!')
                                fail_event.set()
                                terminate_event.set()

                        if retries_complete:
                            # should only worry about proxy_restart in case the proxy_iteration_counter is not 0
                            if proxy_retry_counter > 0:
                                logger.info(f'{process_tag}>>> Succesfully retried for {product_id}.')

                                # reset the proxy_event if a query is successful
                                if not proxy_event.is_set():
                                    # mark the proxy_event as no longer pending
                                    proxy_event.set()
                                    logger.debug(f'{process_tag}>>> HTTPS proxy retry released.')

                            elif retry_counter > 0:
                                logger.info(f'{process_tag}>>> Succesfully retried for {product_id}.')

                        else:
                            retry_counter += 1
                            # terminate the scan if the RETRY_COUNT limit is exceeded
                            if retry_counter_validation and retry_counter > RETRY_COUNT:
                                logger.critical(f'{process_tag}>>> Request most likely blocked/invalidated by GOG. Terminating process!')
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

    parser = argparse.ArgumentParser(description=('GOG releases scan (part of gog_gles) - a script to call publicly available GOG APIs '
                                                  'in order to retrieve releases information and updates.'))

    group = parser.add_mutually_exclusive_group()
    group.add_argument('-f', '--full', help='Perform a full releases scan using the Galaxy external releases endpoint', action='store_true')
    group.add_argument('-u', '--update', help='Run an update scan for existing releases', action='store_true')
    group.add_argument('-p', '--products', help='Perform a products-based releases scan', action='store_true')
    group.add_argument('-m', '--manual', help='Perform a manual releases scan', action='store_true')
    group.add_argument('-r', '--removed', help='Perform a scan on all the removed releases', action='store_true')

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

    logger.info('*** Running RELEASES scan script ***')

    # detect any parameter overrides and set the scan_mode accordingly
    if len(argv) > 1:
        logger.info('Command-line parameter mode override detected.')

        if args.full:
            scan_mode = 'full'
        elif args.update:
            scan_mode = 'update'
        elif args.products:
            scan_mode = 'products'
        elif args.manual:
            scan_mode = 'manual'
        elif args.removed:
            scan_mode = 'removed'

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
            # reduce starting point by a batch to account for any process overlap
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
                    # skip releases which are no longer listed
                    db_cursor = db_connection.execute('SELECT gr_external_id FROM gog_releases WHERE gr_external_id > ? '
                                                      'AND gr_int_delisted IS NULL ORDER BY 1', (last_id,))
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all existing product ids from the DB...')

                    last_id_counter = 0

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.debug(f'Now processing id {current_product_id}...')
                            retries_complete = False
                            retry_counter = 0

                            while not retries_complete and not terminate_event.is_set():
                                if retry_counter > 0:
                                    logger.warning(f'Retry number {retry_counter}. Sleeping for {RETRY_SLEEP_INTERVAL}s...')
                                    sleep(RETRY_SLEEP_INTERVAL)
                                    logger.warning(f'Reprocessing id {current_product_id}...')

                                retries_complete = gog_releases_query('', current_product_id, scan_mode, HTTPS_PROXY,
                                                                      db_lock, session, db_connection)

                                if retries_complete:
                                    if retry_counter > 0:
                                        logger.info(f'Succesfully retried for {current_product_id}.')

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
                    # gog_releases table and atempt to scan them from matching releases API entries
                    db_cursor = db_connection.execute('SELECT gp_id FROM gog_products WHERE gp_id NOT IN '
                                                      '(SELECT gr_external_id FROM gog_releases ORDER BY 1) '
                                                      'ORDER BY 1')
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all applicable product ids from the DB...')

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.debug(f'Now processing id {current_product_id}...')
                            retries_complete = False
                            retry_counter = 0

                            while not retries_complete and not terminate_event.is_set():
                                if retry_counter > 0:
                                    sleep_interval = (INCREMENTAL_RETRY_BASE ** (retry_counter - 1)) * RETRY_SLEEP_INTERVAL
                                    logger.info(f'Sleeping for {sleep_interval} seconds due to throttling...')
                                    sleep(sleep_interval)

                                retries_complete = gog_releases_query('', current_product_id, scan_mode, HTTPS_PROXY,
                                                                      db_lock, session, db_connection)

                                if retries_complete:
                                    if retry_counter > 0:
                                        logger.info(f'Succesfully retried for {current_product_id}.')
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
                        retries_complete = False
                        retry_counter = 0

                        while not retries_complete and not terminate_event.is_set():
                            if retry_counter > 0:
                                logger.warning(f'Retry number {retry_counter}. Sleeping for {RETRY_SLEEP_INTERVAL}s...')
                                sleep(RETRY_SLEEP_INTERVAL)
                                logger.warning(f'Reprocessing id {product_id}...')

                            retries_complete = gog_releases_query('', product_id, scan_mode, HTTPS_PROXY,
                                                                  db_lock, session, db_connection)

                            if retries_complete:
                                if retry_counter > 0:
                                    logger.info(f'Succesfully retried for {product_id}.')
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
                    # select all existing ids from the gog_products table which are not already present in the
                    # gog_releases table and atempt to scan them from matching releases API entries
                    db_cursor = db_connection.execute('SELECT gr_external_id FROM gog_releases WHERE gr_int_delisted IS NOT NULL ORDER BY 1')
                    id_list = db_cursor.fetchall()
                    logger.debug('Retrieved all removed release ids from the DB...')

                    for id_entry in id_list:
                        current_product_id = id_entry[0]

                        if current_product_id not in SKIP_IDS:
                            logger.debug(f'Now processing id {current_product_id}...')
                            retries_complete = False
                            retry_counter = 0

                            while not retries_complete and not terminate_event.is_set():
                                if retry_counter > 0:
                                    sleep_interval = (INCREMENTAL_RETRY_BASE ** (retry_counter - 1)) * RETRY_SLEEP_INTERVAL
                                    logger.info(f'Sleeping for {sleep_interval} seconds due to throttling...')
                                    sleep(sleep_interval)

                                retries_complete = gog_releases_query('', current_product_id, scan_mode, HTTPS_PROXY,
                                                                      db_lock, session, db_connection)

                                if retries_complete:
                                    if retry_counter > 0:
                                        logger.info(f'Succesfully retried for {current_product_id}.')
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
