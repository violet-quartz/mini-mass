import unittest

from gateway.gateway import SSEParser


class SSEParserTests(unittest.TestCase):
    def test_valid_json_non_object_counts_as_parse_error(self):
        for data in (b'[]', b'"hello"', b'42', b'true', b'null'):
            with self.subTest(data=data):
                parser = SSEParser()
                chunk = b'data: ' + data + b'\n\ndata: {"choices":[]}\n\n'

                self.assertEqual(list(parser.feed(chunk)), [{"choices": []}])
                self.assertEqual(parser.parse_error, 1)

    def test_bad_event_before_final_usage_in_same_chunk(self):
        parser = SSEParser()
        chunk = (
            b'data: {"choices":}\n\n'
            b'data: {"choices":[],"usage":{"prompt_tokens":3,'
            b'"completion_tokens":2,"total_tokens":5}}\n\n'
            b'data: [DONE]\n\n'
        )

        events = list(parser.feed(chunk))

        self.assertEqual(parser.parse_error, 1)
        self.assertEqual(events, [{
            "choices": [],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
        }])

    def test_event_split_across_two_chunks(self):
        parser = SSEParser()
        event = (
            'data: {"choices":[{"delta":{"content":"你好"}}],'
            '"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}\n\n'
        ).encode()
        # Split inside a multibyte UTF-8 character.
        split = event.index("你".encode()) + 1

        self.assertEqual(list(parser.feed(event[:split])), [])
        self.assertEqual(parser.parse_error, 0)
        self.assertEqual(list(parser.feed(event[split:])), [
            {
                "choices": [{"delta": {"content": "你好"}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
            },
        ])
        self.assertEqual(parser.parse_error, 0)
