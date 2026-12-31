"""WI01–03, WI07–10: lossless JSON preflight and root origin checks."""
import unittest


class StrictJSONTests(unittest.TestCase):
    def test_valid(self):
        from src.common.wire_validation import strict_json_object
        raw = r'{"\u0061":[{"é":"BOOK"},true,null,-2,1.5,1e2],"b":"\u2603"}'
        expected = {"a": [{"é": "BOOK"}, True, None, -2, 1.5, 100.0], "b": "☃"}
        self.assertEqual(strict_json_object(raw), expected)
        self.assertEqual(strict_json_object(raw.encode()), expected)

    def test_duplicate_keys(self):
        from src.common.wire_validation import strict_json_object
        for raw in (
            '{"x":1,"x":1}', '{"x":1,"x":2}',
            r'{"x":1,"\u0078":2}', '{"object":{"x":1,"x":2}}',
            '{"array":[{"x":1,"x":2}]}',
        ):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                strict_json_object(raw)

    def test_invalid_input(self):
        from src.common.wire_validation import strict_json_object
        for raw in (
            b'\xff', b'\xef\xbb\xbf{}', '\ufeff{}', b'{', b'{} {}',
            b'[]', b'null', b'7', b'"x"', b'{"x":NaN}',
            b'{"x":Infinity}', b'{"x":-Infinity}', b'{"x":1e999}',
            b'{"x":-1e999}', b'{"x":' + b'9' * 5000 + b'}',
            b'{"x":' + b'[' * 10000 + b'0' + b']' * 10000 + b'}',
            '{"x":"\ud800"}', b'{"x":"\x00"}',
        ):
            with self.subTest(raw=repr(raw)[:80]), self.assertRaises(ValueError):
                strict_json_object(raw)


class OriginTests(unittest.TestCase):
    def test_canonical_origins(self):
        from src.common.wire_validation import canonical_root_origin
        pairs = (
            ("HTTP://EXAMPLE.com:80/", "http://example.com"),
            ("https://EXAMPLE.com.:443/", "https://example.com"),
            ("http://bücher.example", "http://xn--bcher-kva.example"),
            ("http://faß.example", "http://xn--fa-hia.example"),
            ("http://[2001:0db8:0:0:0:0:0:1]:80/", "http://[2001:db8::1]"),
            ("http://127.0.0.1:080", "http://127.0.0.1"),
            ("http://[::ffff:192.0.2.1]", "http://[::ffff:c000:201]"),
        )
        for left, right in pairs:
            with self.subTest(left=left):
                self.assertEqual(canonical_root_origin(left), canonical_root_origin(right))
        self.assertNotEqual(canonical_root_origin("http://node1"), canonical_root_origin("https://node1"))
        self.assertNotEqual(canonical_root_origin("http://node1:8000"), canonical_root_origin("http://node1:8001"))

    def test_invalid_raw_origins(self):
        from src.common.wire_validation import canonical_root_origin
        for raw in (
            "http://node1/path", "http://node1//", "http://node1/.",
            "http://node1/..", "http://node1/%2e", "http://node1?",
            "http://node1/#", "http://node1/?x", "http://node1/#x",
            "http://@node1", "http://:pass@node1", "http://user@node1",
            "http://%6eode1", "http://node1\\path", " http://node1",
            "http://node1\n", "http://node\t1", "http://node1\x7f",
            "http://node1:0", "http://node1:65536", "http://node1:",
            "http://node1:+80", "http://node1:８０", "http://[::1]junk",
            "http://::1", "http://[fe80::1%25eth0]", "http://127.1",
            "http://0177.0.0.1", "http://0x7f000001", "http://2130706433",
            "http://127.0.0.1.", "http://256.0.0.1", "http://a..b",
            "http://-node", "http://node-", "http://node_1", "http://",
            "ftp://node1", "http:///node1", "http://\ud800", "http://node1\u200b", "http://☃.example", "http://ⓐ.example",
        ):
            with self.subTest(raw=repr(raw)), self.assertRaises(ValueError):
                canonical_root_origin(raw)
