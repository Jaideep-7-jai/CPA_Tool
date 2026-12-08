import ast
import json
import re
import tempfile
import types
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock


def load_function(name, scope):
    tree = ast.parse(Path('app.py').read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'app.py', 'exec'), scope)
    return scope[name]


class Form(dict):
    def getlist(self, key):
        return [self[key]] if key in self else []


class Cursor:
    def __init__(self, row): self.row = row
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def execute(self, sql, params): pass
    def fetchone(self): return self.row


class Connection:
    def __init__(self, row): self.row = row
    def cursor(self): return Cursor(self.row)
    def close(self): pass


class DoorDashMergeFormatTests(unittest.TestCase):
    def test_request_list_returns_stored_orange_format(self):
        for stored, expected in ((1, True), (0, False), (None, None)):
            with self.subTest(stored=stored):
                row = [None] * 61
                row[2], row[4], row[59], row[60] = 'Doordash', 'zips', 10, stored
                class ListCursor:
                    def __enter__(self): return self
                    def __exit__(self, *args): return False
                    def execute(self, sql, params):
                        self.sql = sql
                    def fetchall(self): return [row]
                cursor = ListCursor()
                connection = types.SimpleNamespace(cursor=lambda: cursor, close=lambda: None)
                scope = {'get_db': lambda: connection,
                         '_request_scope': lambda username: ('', []),
                         '_criteria_display': lambda *args: ('-', '-')}
                result = load_function('fetch_all_requests', scope)()
                self.assertIn('r.doordash_orange_email_only', cursor.sql)
                self.assertIs(result[0]['doordash_orange_email_only'], expected)
                self.assertEqual(result[0]['zip_radius'], 10)

    def test_ui_validation_requires_matching_format_both_directions(self):
        for previous, selected in [(0, 0), (1, 1), (0, 1), (1, 0)]:
            with self.subTest(previous=previous, selected=selected):
                scope = {'request': types.SimpleNamespace(args={'name': 'previous',
                         'request_type': 'Doordash', 'doordash_orange_email_only': str(selected)}),
                         'get_db': lambda: Connection(('Doordash', previous)), 'jsonify': lambda x: x}
                result = load_function('api_check_merge_source', scope)()
                self.assertEqual(result['available'], previous == selected)
                if previous != selected:
                    self.assertIn('same output format', result['message'])

    def test_submit_blocks_mismatch_before_upload_and_job(self):
        for previous, selected in [(0, 1), (1, 0)]:
            with self.subTest(previous=previous, selected=selected), tempfile.TemporaryDirectory() as tmp:
                upload = types.SimpleNamespace(filename='zip.csv', save=Mock())
                form = Form(request_name='new', request_type='Doordash', client_name='client',
                            merge_enabled='1', merge_source_request_name='previous')
                if selected: form['doordash_orange_email_only'] = '1'
                insert, launch = Mock(), Mock()
                scope = {'request': types.SimpleNamespace(form=form, files={'zip_file': upload}),
                         'get_db': lambda: Connection((10, 'Doordash', previous)),
                         'is_request_name_taken': lambda x: False,
                         'is_client_name_taken_today': lambda x: False,
                         'jsonify': lambda x: x, 'Path': Path, 'UPLOAD_DIR': Path(tmp),
                         'BASE_DIR': Path(tmp), 'uuid': uuid, 're': re, 'json': json,
                         'insert_request': insert, 'launch_job': launch}
                response, status = load_function('submit_request', scope)()
                self.assertEqual(status, 400)
                self.assertIn('same output format', response['error'])
                insert.assert_not_called()
                launch.assert_not_called()
                upload.save.assert_not_called()

    def test_other_request_type_not_compared(self):
        scope = {'request': types.SimpleNamespace(args={'name': 'previous',
                 'request_type': 'Mailing', 'doordash_orange_email_only': '1'}),
                 'get_db': lambda: Connection(('Mailing', 0)), 'jsonify': lambda x: x}
        self.assertTrue(load_function('api_check_merge_source', scope)()['available'])


if __name__ == '__main__': unittest.main()
