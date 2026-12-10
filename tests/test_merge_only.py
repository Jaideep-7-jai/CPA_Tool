import ast
import json
import logging
import re
import sys
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import patch
import uuid

try:
    import pymysql
except ImportError:
    sys.modules['pymysql'] = types.ModuleType('pymysql')

import merge_only_runner as runner


def load_functions(names, scope):
    tree = ast.parse(Path('app.py').read_text())
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    for n in nodes: n.decorator_list = []
    exec(compile(ast.Module(body=nodes, type_ignores=[]), 'app.py', 'exec'), scope)


class Cursor:
    def __init__(self, rows): self.rows = rows
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def execute(self, sql, args): self.current = self.rows.get(args[0])
    def fetchone(self): return self.current


class MergeOnlyTests(unittest.TestCase):
    def test_source_validation(self):
        rows = {'one': (1, 'one', 'Mailing', 'completed', 'GREEN', 0),
                'two': (2, 'two', 'Mailing', 'completed', 'BLUE', 0),
                'three': (5, 'three', 'Mailing', 'completed', 'ORANGE', 0),
                'four': (6, 'four', 'Mailing', 'completed', 'ARCAMAX', 0),
                'other': (3, 'other', 'Suppression', 'completed', 'ALL', 0),
                'failed': (4, 'failed', 'Mailing', 'failed', 'ALL', 0)}
        conn = types.SimpleNamespace(cursor=lambda: Cursor(rows), close=lambda: None)
        scope = {'get_db': lambda: conn, '_request_scope': lambda u: ('WHERE u.username=%s', [u])}
        load_functions({'_merge_only_sources'}, scope)
        resolve = scope['_merge_only_sources']
        self.assertEqual([r[0] for r in resolve(['one', 'two'], 'Mailing', 'user')], [1, 2])
        self.assertEqual([r[0] for r in resolve(['one', 'two', 'three', 'four'], 'Mailing', 'user')], [1, 2, 5, 6])
        for names in (['one'], ['one', 'one'], ['one', 'other'], ['one', 'failed'],
                      ['one', 'two', 'one', 'two', 'one']):
            with self.subTest(names=names), self.assertRaises(ValueError): resolve(names, 'Mailing', 'user')

    def test_doordash_source_format_mismatch(self):
        rows = {'one': (1, 'one', 'Doordash', 'completed', 'ALL', 0),
                'two': (2, 'two', 'Doordash', 'completed', 'ALL', 1)}
        conn = types.SimpleNamespace(cursor=lambda: Cursor(rows), close=lambda: None)
        scope = {'get_db': lambda: conn, '_request_scope': lambda u: ('', [])}
        load_functions({'_merge_only_sources'}, scope)
        with self.assertRaisesRegex(ValueError, 'same Orange output format'):
            scope['_merge_only_sources'](['one', 'two'], 'Doordash', 'user')

    def test_submit_validates_names_and_starts_worker_with_source_ids(self):
        data = {'request_name': 'new', 'client_name': 'client', 'request_type': 'Mailing', 'sources':['one','two']}
        records = []; jobs = []
        scope = {'request': types.SimpleNamespace(get_json=lambda **kw: data), 'jsonify': lambda x: x,
                 're': re, 'json': json, 'uuid': uuid, 'BASE_DIR': Path('/test'), 'PYTHON_BIN':'python3',
                 'session': {'user_id': 7, 'username':'user'}, 'is_request_name_taken': lambda n: False,
                 'is_client_name_taken_today': lambda n: False,
                 '_merge_only_sources': lambda *args: [(1,'one','Mailing','completed','GREEN',0),(2,'two','Mailing','completed','BLUE',0)],
                 'insert_request': lambda r: records.append(r) or 5, 'launch_job': lambda *a: jobs.append(a)}
        load_functions({'submit_merge_only'}, scope)
        self.assertTrue(scope['submit_merge_only']()['ok'])
        self.assertEqual(records[0]['channel'], 'GREEN,BLUE')
        self.assertEqual(json.loads(records[0]['criteria_json'])['merge_source_ids'], [1,2])
        self.assertIn('merge_only_runner.py', jobs[0][2][1])
        scope['is_request_name_taken'] = lambda n: True
        self.assertEqual(scope['submit_merge_only']()[1], 400)
        scope['is_request_name_taken'] = lambda n: False
        scope['is_client_name_taken_today'] = lambda n: True
        self.assertEqual(scope['submit_merge_only']()[1], 400)
        self.assertEqual(len(records), 1)

    def test_multiple_sources_use_separate_outputs_and_legacy_orange_columns(self):
        calls = []
        def merge(*args, **kwargs): calls.append((args, kwargs))
        with patch.object(runner, '_snowflake_merge', side_effect=merge), \
             patch.object(runner, '_download_merged_export', return_value=3):
            path, filename, count = runner.merge_artifact(
                ['s3://bucket/a/ORANGE_COMPLETE', 's3://bucket/b/ORANGE_COMPLETE', 's3://bucket/c/ORANGE_FINAL'],
                'ORANGE', 'Doordash', 10, 's3://bucket/new', Path('/tmp'), logging.getLogger('test'))
        self.assertEqual(len(calls), 2)
        self.assertTrue(calls[0][1]['previous_doordash_orange_complete'])
        self.assertTrue(calls[0][1]['current_doordash_orange_complete'])
        self.assertFalse(calls[1][1]['previous_doordash_orange_complete'])
        self.assertTrue(calls[1][1]['skip_blank_rows'])
        self.assertEqual(calls[1][0][0], calls[0][0][2])
        self.assertTrue(path.startswith('s3://bucket/new/'))
        self.assertEqual(count, 3)

    def test_merge_only_skips_blanks_for_all_request_types_and_artifacts(self):
        for kind, artifact in (('Suppression', 'GREEN'), ('Mailing', 'ORANGE'),
                               ('Doordash', 'ORANGE'), ('Doordash', 'DOORDASH_EMAIL'),
                               ('Doordash', 'DOORDASH_MD5HASH')):
            with self.subTest(kind=kind, artifact=artifact), \
                 patch.object(runner, '_snowflake_merge') as merge, \
                 patch.object(runner, '_download_merged_export', return_value=1):
                runner.merge_artifact(['s3://bucket/a', 's3://bucket/b'], artifact,
                                      kind, 1, 's3://bucket/output', Path('/tmp'),
                                      logging.getLogger('test'))
                self.assertTrue(merge.call_args.kwargs['skip_blank_rows'])
                self.assertTrue(merge.call_args.kwargs['require_each_source'])

    def test_merge_only_process_delivers_saved_outputs_for_each_type(self):
        for kind in ('Suppression', 'Mailing', 'Doordash'):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                request = {'id': 10, 'request_type': kind, 'request_name': 'new',
                           'client_name': 'client', 'criteria_type': 'merge_only',
                           'criteria_json': json.dumps({'merge_source_ids':[1,2]}),
                           'output_dir': tmp, 'doordash_orange_email_only': 1}
                rows = [{'id': n, 'request_type':kind, 'overall_status':'completed',
                         'doordash_orange_email_only':1, 'GREEN_FILEPATH':'s3://source/green',
                         'ORANGE_FILEPATH':'s3://source/ORANGE_FINAL',
                         'DOORDASH_EMAIL_FILEPATH':'s3://source/email',
                         'DOORDASH_MD5HASH_FILEPATH':'s3://source/md5'} for n in (1,2)]
                def merge(paths, artifact, kind, request_id, base, work, log):
                    raw = work / (artifact + '.csv'); raw.write_text('email\na@example.com\n')
                    return base + '/' + artifact, raw, 1
                def orange(raw, ctx, kind, log):
                    dest = ctx['final_files_dir'] / 'orange.zip'; dest.write_bytes(b'zip')
                    return dest.name, dest, 1
                def archive(path, log):
                    dest = path.with_suffix('.zip'); dest.write_bytes(b'zip'); return dest
                with patch.object(runner, 'fetch_request_details', return_value=request), \
                     patch.object(runner, '_source_rows', return_value=rows), \
                     patch.object(runner, 'setup_processor_main_logging', return_value=logging.getLogger('test')), \
                     patch.object(runner, 'merge_artifact', side_effect=merge), \
                     patch.object(runner, '_write_orange_delivery', side_effect=orange), \
                     patch.object(runner, '_archive_delivery_csv', side_effect=archive), \
                     patch.object(runner, '_post_to_ftp', return_value='ftp/path') as ftp, \
                     patch.object(runner, 'update_channel_storage'), \
                     patch.object(runner, 'update_request_status'), \
                     patch.object(runner, 'update_ftp_path'), \
                     patch.object(runner, '_set_doordash_storage'), \
                     patch.object(runner, '_set_merge_status'), \
                     patch.object(runner, 'update_orange_merge_source_storage'), \
                     patch.object(runner, 'send_success_email') as email:
                    runner.process(10)
                self.assertEqual(ftp.call_count, 3 if kind == 'Doordash' else 2)
                self.assertTrue(email.called)
                logs = Path(tmp) / 'merge_only_10' / 'logs'
                self.assertTrue(list(logs.glob('ORANGE_request_processor_*.log')))
                if kind == 'Doordash':
                    self.assertTrue(list(logs.glob('DOORDASH_EMAIL_request_processor_*.log')))
                    self.assertTrue(list(logs.glob('DOORDASH_MD5HASH_request_processor_*.log')))

    def test_independent_artifacts_run_concurrently_with_private_workspaces(self):
        barrier = threading.Barrier(2, timeout=3)
        workspaces = {}
        with tempfile.TemporaryDirectory() as tmp:
            request = {'id': 10, 'request_type':'Suppression', 'request_name':'new',
                       'client_name':'client', 'criteria_type':'merge_only',
                       'criteria_json':json.dumps({'merge_source_ids':[1,2]}),
                       'output_dir':tmp}
            rows = [{'id':n, 'request_type':'Suppression', 'overall_status':'completed',
                     'GREEN_FILEPATH':'s3://source/green', 'BLUE_FILEPATH':'s3://source/blue'} for n in (1,2)]
            def merge(paths, artifact, kind, request_id, base, work, log):
                workspaces[artifact] = work
                barrier.wait()
                log.info('Channel detail: %s', artifact)
                raw = work / (artifact + '.csv'); raw.write_text('email\na@example.com\n')
                return base + '/' + artifact, raw, 1
            with patch.object(runner, 'fetch_request_details', return_value=request), \
                 patch.object(runner, '_source_rows', return_value=rows), \
                 patch.object(runner, 'setup_processor_main_logging', return_value=logging.getLogger('test')), \
                 patch.object(runner, 'merge_artifact', side_effect=merge), \
                 patch.object(runner, '_post_to_ftp', return_value='ftp/path') as ftp, \
                 patch.object(runner, 'update_channel_storage'), \
                 patch.object(runner, 'update_request_status'), \
                 patch.object(runner, 'update_ftp_path'), \
                 patch.object(runner, '_set_merge_status'), \
                 patch.object(runner, 'send_success_email') as success:
                runner.process(10)
            self.assertEqual(ftp.call_count, 2)
            self.assertNotEqual(workspaces['GREEN'], workspaces['BLUE'])
            self.assertEqual(set(success.call_args.args[1]), {'GREEN', 'BLUE'})
            logs = Path(tmp) / 'merge_only_10' / 'logs'
            green = next(logs.glob('GREEN_request_processor_*.log')).read_text()
            blue = next(logs.glob('BLUE_request_processor_*.log')).read_text()
            self.assertIn('Channel detail: GREEN', green)
            self.assertNotIn('Channel detail: BLUE', green)
            self.assertIn('Channel detail: BLUE', blue)
            self.assertNotIn('Channel detail: GREEN', blue)
            self.assertIn('skipping', next(logs.glob('ORANGE_request_processor_*.log')).read_text())

    def test_parallel_failure_waits_for_other_artifact_and_no_success_mail(self):
        barrier = threading.Barrier(2, timeout=3)
        completed = []
        with tempfile.TemporaryDirectory() as tmp:
            request = {'id': 10, 'request_type':'Suppression', 'request_name':'new',
                       'client_name':'client', 'criteria_type':'merge_only',
                       'criteria_json':json.dumps({'merge_source_ids':[1,2]}), 'output_dir':tmp}
            rows = [{'id':n, 'request_type':'Suppression', 'overall_status':'completed',
                     'GREEN_FILEPATH':'s3://source/green', 'BLUE_FILEPATH':'s3://source/blue'} for n in (1,2)]
            def merge(paths, artifact, kind, request_id, base, work, log):
                barrier.wait()
                if artifact == 'GREEN': raise RuntimeError('simulated error')
                raw = work / (artifact + '.csv'); raw.write_text('email\na@example.com\n')
                completed.append(artifact)
                return base + '/' + artifact, raw, 1
            with patch.object(runner, 'fetch_request_details', return_value=request), \
                 patch.object(runner, '_source_rows', return_value=rows), \
                 patch.object(runner, 'setup_processor_main_logging', return_value=logging.getLogger('test')), \
                 patch.object(runner, 'merge_artifact', side_effect=merge), \
                 patch.object(runner, '_post_to_ftp', return_value='ftp/path'), \
                 patch.object(runner, 'update_channel_storage'), \
                 patch.object(runner, 'update_request_status') as statuses, \
                 patch.object(runner, 'update_ftp_path'), \
                 patch.object(runner, '_set_merge_status'), \
                 patch.object(runner, 'send_success_email') as success:
                with self.assertRaisesRegex(RuntimeError, 'GREEN: simulated error'):
                    runner.process(10)
            self.assertEqual(completed, ['BLUE'])
            self.assertTrue(any(call.args[:3] == (10, 'Failed', 'GREEN_STATUS')
                                for call in statuses.call_args_list))
            logs = Path(tmp) / 'merge_only_10' / 'logs'
            self.assertIn('simulated error', next(logs.glob('GREEN_request_processor_*.log')).read_text())
            success.assert_not_called()


if __name__ == '__main__': unittest.main()
