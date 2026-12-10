#!/usr/bin/env python3
"""Build and deliver deduplicated outputs from two to four completed requests."""
import json
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

import pymysql
from config import S3_BASE
from utils import send_success_email
from MERGE_OUTPUT.merge_output import (_snowflake_merge, _download_merged_export,
    _set_doordash_storage, _set_merge_status, update_orange_merge_source_storage)
from REQUEST_PROCESSOR.request_processor import (fetch_request_details, get_db_with_retry,
    setup_processor_main_logging, setup_processor_channel_logging, update_request_status, update_channel_storage,
    update_ftp_path, _post_to_ftp, _write_orange_delivery)
from Doordash.doordash_zips import _archive_delivery_csv


def _source_rows(ids):
    connection = get_db_with_retry()
    try:
        with connection.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute('SELECT * FROM requests WHERE id IN (' + ','.join(['%s'] * len(ids)) + ')', tuple(ids))
            rows = {int(row['id']): row for row in cursor.fetchall()}
        if len(rows) != len(ids):
            raise RuntimeError('One or more previous requests are no longer available.')
        return [rows[value] for value in ids]
    finally:
        connection.close()


def _source_path(row, artifact):
    if artifact == 'ORANGE':
        return row.get('ORANGE_MERGE_SOURCE_FILEPATH') or row.get('ORANGE_FILEPATH')
    if artifact == 'DOORDASH_EMAIL':
        return row.get('DOORDASH_EMAIL_FILEPATH')
    if artifact == 'DOORDASH_MD5HASH':
        return row.get('DOORDASH_MD5HASH_FILEPATH')
    return row.get(artifact + '_FILEPATH')


def _legacy_orange(path, request_type, artifact):
    return (request_type == 'Doordash' and artifact == 'ORANGE' and
            path.rstrip('/').upper().endswith('/ORANGE_COMPLETE'))


def _close_channel_log(channel_log):
    for handler in list(channel_log.handlers):
        channel_log.removeHandler(handler)
        handler.close()


def merge_artifact(paths, artifact, request_type, request_id, base, work, log):
    """Merge in source order; preserve legacy DoorDash Orange column order."""
    if not paths:
        return None
    # Duplicating a sole source through the same deduplication path creates a
    # new independent output without altering the original S3 prefix.
    sequence = list(paths) if len(paths) > 1 else [paths[0], paths[0]]
    accumulator = sequence[0]
    for index, current in enumerate(sequence[1:], 1):
        destination = '{0}/{1}/step_{2}_{3}'.format(base.rstrip('/'), artifact,
                                                    index, uuid.uuid4().hex)
        _snowflake_merge(accumulator, current, destination, artifact, request_id, log,
                         previous_doordash_orange_complete=_legacy_orange(accumulator, request_type, artifact),
                         current_doordash_orange_complete=_legacy_orange(current, request_type, artifact),
                         # Merge-only requests skip blank required values for
                         # every type, including email and MD5 artifacts.
                         skip_blank_rows=True,
                         require_each_source=True)
        accumulator = destination
    destination_file = work / (artifact + '.csv')
    count = _download_merged_export(accumulator, destination_file, artifact, work, log)
    return accumulator, destination_file, count


def process(request_id):
    request = fetch_request_details(request_id)
    if not request or request.get('criteria_type') != 'merge_only':
        raise RuntimeError('Invalid merge-only request.')
    selection = json.loads(request.get('criteria_json') or '{}')
    ids = selection.get('merge_source_ids')
    if not isinstance(ids, list) or not 2 <= len(ids) <= 4 or any(type(x) is not int for x in ids) or len(set(ids)) != len(ids):
        raise ValueError('Merge-only requests require two to four distinct source IDs.')
    rows = _source_rows(ids)
    kind = request['request_type']
    if any(r.get('request_type') != kind or r.get('overall_status') != 'completed' for r in rows):
        raise RuntimeError('Every source must be completed and have the selected request type.')
    if kind == 'Doordash' and len({bool(r.get('doordash_orange_email_only')) for r in rows}) != 1:
        raise RuntimeError('DoorDash sources must use the same Orange output format.')
    root = Path(request['output_dir']) / ('merge_only_' + str(request_id))
    final = root / 'FINAL_FILES'; final.mkdir(parents=True, exist_ok=True)
    work = root / 'work'; work.mkdir(parents=True, exist_ok=True)
    log = setup_processor_main_logging(root)
    path_date = datetime.now().strftime('%Y%m%d')
    base = '{0}/{1}/{2}/{3}/MERGE_ONLY_{4}_{5}'.format(
        S3_BASE.rstrip('/'), kind, path_date, request['request_name'], request_id, uuid.uuid4().hex)
    artifacts = (['DOORDASH_EMAIL', 'DOORDASH_MD5HASH', 'ORANGE'] if kind == 'Doordash'
                 else ['GREEN', 'BLUE', 'ARCAMAX', 'ORANGE'])
    tasks = {}
    for artifact in artifacts:
        paths = [str(path).rstrip('/') for row in rows if (path := _source_path(row, artifact))]
        if paths:
            tasks[artifact] = paths
        else:
            log.info('No source output for %s; skipping.', artifact)
            channel_log = setup_processor_channel_logging(root, artifact)
            try:
                channel_log.info('No source output for %s; skipping.', artifact)
            finally:
                _close_channel_log(channel_log)
    if not tasks:
        raise RuntimeError('No compatible source files are available for these requests.')

    def process_artifact(artifact, paths):
        channel_log = setup_processor_channel_logging(root, artifact)
        log.info('Merge-only artifact started: %s', artifact)
        # Each worker gets a private workspace: Orange creates temporary files
        # with fixed names, so sharing a directory would corrupt concurrent jobs.
        try:
            artifact_work = work / artifact
            artifact_work.mkdir(parents=True, exist_ok=True)
            channel_log.info('Merge-only artifact started: request=%s artifact=%s sources=%s',
                             request_id, artifact, len(paths))
            if artifact in ('GREEN', 'BLUE', 'ARCAMAX', 'ORANGE'):
                update_request_status(request_id, 'Merging', artifact + '_STATUS', channel_log)
            result = merge_artifact(paths, artifact, kind, request_id, base, artifact_work, channel_log)
            s3_path, raw, count = result
            filename = '{0}_Merge_{1}_{2}.csv'.format(request['client_name'], artifact, path_date)
            if artifact == 'ORANGE':
                context = {'final_files_dir': final, 'channel_tmp': artifact_work, 'output_file': filename,
                           'request_data': request}
                filename, delivery, count = _write_orange_delivery(raw, context, kind, channel_log)
            else:
                delivery = final / filename
                raw.replace(delivery)
                if kind == 'Doordash':
                    delivery = _archive_delivery_csv(delivery, channel_log)
                    filename = delivery.name
                    delivery.with_suffix('.csv').unlink()
            ftp = _post_to_ftp(final, path_date, filename, channel_log, request_type=kind)
            if artifact.startswith('DOORDASH_'):
                key = artifact.removeprefix('DOORDASH_')
                _set_doordash_storage(request_id, key, s3_path, 'MERGED', channel_log)
                update_ftp_path(request_id, artifact, ftp, channel_log, count)
            else:
                update_channel_storage(request_id, artifact, s3_path, count, channel_log)
                _set_merge_status(request_id, artifact, 'MERGED', channel_log)
                if artifact == 'ORANGE':
                    update_orange_merge_source_storage(request_id, s3_path, channel_log)
                update_ftp_path(request_id, artifact, ftp, channel_log, count)
                update_request_status(request_id, 'Completed', artifact + '_STATUS', channel_log)
            channel_log.info('Merge-only artifact completed: artifact=%s rows=%s file=%s', artifact, count, filename)
            log.info('Merge-only artifact completed: artifact=%s rows=%s', artifact, count)
            return {'channel': artifact, 'file': filename, 'final_file_path': str(delivery),
                    'count': count, 'status': 'SUCCESS', 'ftp_path': ftp,
                    's3_path': s3_path, 'final_s3_path': s3_path, 'merge_mode': 'MERGED'}
        except Exception:
            if artifact in ('GREEN', 'BLUE', 'ARCAMAX', 'ORANGE'):
                update_request_status(request_id, 'Failed', artifact + '_STATUS', channel_log)
            channel_log.exception('Merge-only delivery failed for %s', artifact)
            log.error('Merge-only artifact failed: %s; see its channel log', artifact)
            raise
        finally:
            _close_channel_log(channel_log)
    outputs, errors = {}, []
    worker_count = min(4, len(tasks))
    log.info('Merge-only parallel processing started: workers=%s artifacts=%s',
             worker_count, ','.join(tasks))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        futures = {executor.submit(process_artifact, artifact, paths): artifact
                   for artifact, paths in tasks.items()}
        for future in as_completed(futures):
            artifact = futures[future]
            try:
                outputs[artifact] = future.result()
            except Exception as exc:
                errors.append('{}: {}'.format(artifact, exc))
    if errors:
        raise RuntimeError('Merge-only request failed for: ' + '; '.join(errors))
    send_success_email(request, outputs, root)


if __name__ == '__main__':
    if len(sys.argv) != 2: raise SystemExit('Usage: merge_only_runner.py <request_id>')
    process(int(sys.argv[1]))
