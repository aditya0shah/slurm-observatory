import unittest
from unittest.mock import Mock, patch
import server


class PollingTests(unittest.TestCase):
    def test_cache_failure_does_not_disconnect_cluster_or_stop_polling(self):
        event = Mock()
        event.wait.side_effect = [False, StopIteration]
        snapshot = dict(collected_at='fresh', allocations=[], allocation_error=None,
                        group_gpu_activity={'jobs': [], 'error': None})
        with patch.dict(server.DATA, {'klone': {}}, clear=True), \
             patch.dict(server.EVENTS, {'klone': event}), \
             patch.object(server, 'CACHE_ERROR', None), \
             patch.object(server, 'collect', return_value=snapshot) as collect, \
             patch.object(server, 'save_snapshot', return_value='No space left on device'), \
             patch('builtins.print'):
            with self.assertRaises(StopIteration):
                server.poll('klone')
            self.assertEqual(collect.call_count, 2)
            self.assertTrue(server.DATA['klone']['connected'])
            self.assertIsNone(server.DATA['klone']['error'])
            self.assertEqual(server.CACHE_ERROR, 'No space left on device')


class CombinedRefreshTests(unittest.TestCase):
    def test_one_request_refreshes_storage_and_budget_without_duplicates(self):
        handler = object.__new__(server.Handler)
        handler.path = '/api/tillicum/usage'
        handler.headers = {'X-Dashboard': '1'}
        handler.reply = Mock()
        storage_event, budget_event = Mock(), Mock()
        with patch.dict(server.DATA, {'tillicum': {'snapshot': {'budget_supported': True}}}, clear=True), \
             patch.dict(server.STORAGE_EVENTS, {'tillicum': storage_event}, clear=True), \
             patch.dict(server.BUDGET_EVENTS, {'tillicum': budget_event}, clear=True):
            handler.do_POST()
            handler.do_POST()
            storage_event.set.assert_called_once()
            budget_event.set.assert_called_once()
            self.assertTrue(server.DATA['tillicum']['storage_loading'])
            self.assertTrue(server.DATA['tillicum']['budget_loading'])
            handler.reply.assert_called_with(202, {'ok': True})

    def test_clusters_without_billing_reports_skip_budget(self):
        handler = object.__new__(server.Handler)
        handler.path = '/api/klone/usage'
        handler.headers = {'X-Dashboard': '1'}
        handler.reply = Mock()
        storage_event, budget_event = Mock(), Mock()
        with patch.dict(server.DATA, {'klone': {'snapshot': {'budget_supported': False}}}, clear=True), \
             patch.dict(server.STORAGE_EVENTS, {'klone': storage_event}, clear=True), \
             patch.dict(server.BUDGET_EVENTS, {'klone': budget_event}, clear=True):
            handler.do_POST()
            storage_event.set.assert_called_once()
            budget_event.set.assert_not_called()


class ClusterConfigTests(unittest.TestCase):
    def test_cluster_list_parsing(self):
        self.assertEqual(server.parse_clusters('klone=hyak, tillicum'), {'klone': 'hyak', 'tillicum': 'tillicum'})
        self.assertEqual(server.parse_clusters(''), {})
        with self.assertRaises(ValueError):
            server.parse_clusters('bad name')
