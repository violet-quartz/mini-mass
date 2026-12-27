import unittest

from gateway.gateway import SSEEventTooLarge, SSEParser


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

    def test_limit_applies_to_each_frame_in_a_large_chunk(self):
        frame = b'data: {"x":1}\n\n'
        parser = SSEParser(max_event_bytes=len(frame))
        self.assertEqual(list(parser.feed(frame * 100)), [{"x": 1}] * 100)
        self.assertEqual(len(parser.buffer), 0)

    def test_oversized_frame_is_discarded(self):
        for chunks in ([b"x" * 10000], [b"x"] * 32, [b"x" * 31 + b"\n\n"]):
            parser = SSEParser(max_event_bytes=32)
            with self.assertRaises(SSEEventTooLarge):
                for chunk in chunks:
                    list(parser.feed(chunk))
            self.assertEqual(parser.parse_error, 1)
            self.assertEqual(len(parser.buffer), 0)

    def test_incremental_search_catches_every_boundary_split(self):
        for delimiter in (b"\n\n", b"\r\n\r\n", b"\r\n\n", b"\n\r\n"):
            frame = b'data: {"ok":true}' + delimiter
            for split in range(1, len(frame)):
                parser = SSEParser(max_event_bytes=len(frame))
                self.assertEqual(list(parser.frames(frame[:split])), [])
                self.assertEqual(list(parser.frames(frame[split:])), [(frame, {"ok": True})])

    def test_done_discards_remainder_even_beyond_buffer_limit(self):
        done = b"data: [DONE]\n\n"
        tail = b"data: {}\n\n" * 20
        parser = SSEParser(max_event_bytes=32)
        self.assertEqual(list(parser.frames(done + tail)), [(done, None)])
        self.assertEqual(parser.trailing_bytes, len(tail))
        self.assertEqual(list(parser.frames(tail)), [])
        self.assertFalse(parser.buffer)
