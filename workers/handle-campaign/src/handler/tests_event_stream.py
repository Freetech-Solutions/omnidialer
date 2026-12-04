"""Smoke tests for dialer event_stream helper."""
from __future__ import annotations

import json
import sys
import types
import unittest
from unittest.mock import MagicMock, patch


class EventStreamHelperTests(unittest.TestCase):

    def test_xadd_event_writes_value_field(self):
        from handler.event_stream import STREAM_DIALER, xadd_event

        conn = MagicMock()
        ok = xadd_event(conn, STREAM_DIALER, {'type': 'CALLS', 'camp_id': 1, 'calls': 2}, maxlen=100)
        self.assertTrue(ok)
        args = conn.execute_command.call_args[0]
        self.assertEqual(args[0], 'XADD')
        self.assertEqual(args[1], STREAM_DIALER)
        self.assertEqual(args[-2], 'value')
        self.assertEqual(json.loads(args[-1])['type'], 'CALLS')

    def test_xadd_event_none_conn(self):
        from handler.event_stream import STREAM_DIALER, xadd_event
        self.assertFalse(xadd_event(None, STREAM_DIALER, {'type': 'CREATE'}))

    def test_notify_dialer_event_xadd_only(self):
        from handler import event_stream as es

        stream_conn = MagicMock()
        pub_conn = MagicMock()
        with patch.object(es, 'get_stream_redis', return_value=stream_conn):
            es.notify_dialer_event({'type': 'DELETE', 'camp_id': 9}, publish_conn=pub_conn)
        stream_conn.execute_command.assert_called_once()
        pub_conn.publish.assert_not_called()

    def test_get_stream_redis_passes_acl_when_password_set(self):
        from handler import event_stream as es

        es._stream_client = None
        client = MagicMock()
        redis_mod = types.ModuleType('redis')
        redis_mod.Redis = MagicMock(return_value=client)
        env = {
            'REDIS_OML_SERVER': 'redis',
            'REDIS_OML_PORT': '6379',
            'REDIS_USERNAME': 'omnileads',
            'REDIS_PASSWORD': 'secret',
        }
        with patch.dict('os.environ', env, clear=False), \
                patch.dict(sys.modules, {'redis': redis_mod}):
            got = es.get_stream_redis()
        self.assertIs(got, client)
        kwargs = redis_mod.Redis.call_args.kwargs
        self.assertEqual(kwargs.get('username'), 'omnileads')
        self.assertEqual(kwargs.get('password'), 'secret')
        self.assertEqual(kwargs.get('db'), 2)
        es._stream_client = None

    def test_redis_auth_kwargs_empty_without_password(self):
        from handler import event_stream as es

        with patch.dict('os.environ', {'REDIS_PASSWORD': ''}, clear=False):
            self.assertEqual(es._redis_auth_kwargs(), {})


if __name__ == '__main__':
    unittest.main()
