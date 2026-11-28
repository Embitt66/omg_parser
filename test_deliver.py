import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from deliver import ApiError, Delivery, read_config, telegram_text


class DeliveryTests(unittest.TestCase):
    def test_env_file_keeps_quoted_token_and_environment_overrides_chat(self):
        with tempfile.TemporaryDirectory() as directory:
            config_path = Path(directory) / '.env'
            config_path.write_text(
                '# comment\nTELEGRAM_CHAT_ID=-123\nexport TELEGRAM_BOT_TOKEN="123:' + 'a' * 30 + '"\n',
                encoding='utf-8')
            with patch.dict('os.environ', {'TELEGRAM_CHAT_ID': '-456'}, clear=True):
                config = read_config(config_path)
            self.assertEqual(config['TELEGRAM_CHAT_ID'], '-456')
            self.assertEqual(config['TELEGRAM_BOT_TOKEN'], '123:' + 'a' * 30)

    def test_command_is_rejected_as_token_before_network_request(self):
        with self.assertRaisesRegex(ValueError, 'Invalid Telegram token'):
            Delivery({'TELEGRAM_BOT_TOKEN': '.\\run-delivery.ps1 Status'}, ':memory:')

    def test_independent_retry_and_restart_deduplication(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'matches.jsonl'
            record = {'link': 'https://example.org/job/1', 'title': 'Developer', 'text': 'Qt'}
            source.write_text(json.dumps(record) + '\n' + json.dumps(record) + '\n', encoding='utf-8')
            config = {'ANYTYPE_API_KEY': 'test', 'ANYTYPE_SPACE_ID': 'space',
                      'ANYTYPE_TYPE': 'page', 'TELEGRAM_BOT_TOKEN': '123456:' + 'a' * 30, 'TELEGRAM_CHAT_ID': '1'}
            worker = Delivery(config, root / 'state.sqlite')
            with patch.object(worker, 'send_anytype', return_value='object') as any_send, \
                 patch.object(worker, 'send_telegram', side_effect=ApiError('HTTP 429')), \
                 patch('deliver.time.sleep'):
                worker.run_once(source)
                self.assertEqual(any_send.call_count, 1)
                self.assertEqual(worker.db.execute("SELECT status FROM deliveries WHERE destination='telegram:1'").fetchone()[0], 'pending')
            worker.db.execute('UPDATE deliveries SET retry_at=0')
            worker.db.commit()
            worker.db.close()
            restarted = Delivery(config, root / 'state.sqlite')
            with patch.object(restarted, 'send_anytype') as any_send, \
                 patch.object(restarted, 'send_telegram', return_value='message') as tg_send, \
                 patch('deliver.time.sleep'):
                restarted.run_once(source)
                restarted.run_once(source)
                any_send.assert_not_called()
                self.assertEqual(tg_send.call_count, 1)
            restarted.db.close()

    def test_partial_line_is_ingested_only_when_complete(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'matches.jsonl'
            source.write_text('{"link":"https://example.org/1"}', encoding='utf-8')
            worker = Delivery({}, ':memory:')
            self.assertEqual(worker.ingest(source), 0)
            with source.open('a', encoding='utf-8') as stream:
                stream.write('\n')
            self.assertEqual(worker.ingest(source), 1)
            worker.db.close()

    def test_emoji_message_respects_telegram_limit_and_keeps_link(self):
        record = {'title': 'Qt', 'link': 'https://example.org/job/1', 'text': '😀' * 5000}
        text = telegram_text(record)
        self.assertLessEqual(len(text.encode('utf-16-le')) // 2, 4096)
        self.assertTrue(text.endswith(record['link']))

    def test_anytype_uses_stable_idempotency_key_and_reads_back(self):
        worker = Delivery({'ANYTYPE_API_KEY': 'test', 'ANYTYPE_SPACE_ID': 'space',
                           'ANYTYPE_TYPE': 'page'}, ':memory:')
        record = {'link': 'https://example.org/1'}
        with patch.object(worker, 'any', side_effect=[{'object': {'id': 'obj'}}, {},
                                                     {'object': {'id': 'obj'}}, {}]) as api:
            worker.send_anytype(record)
            worker.send_anytype(record)
            self.assertEqual(api.call_args_list[0].args[2], api.call_args_list[2].args[2])
            self.assertEqual(api.call_args_list[1].args[0], '/v2/spaces/space/objects/obj')
        worker.db.close()


if __name__ == '__main__':
    unittest.main()
