"""Safe HTTPS URL grammar checked in memory and against Node's WHATWG URL parser. Temp files only."""
from dataclasses import FrozenInstanceError
import json
from pathlib import Path
import random
import re
import shutil
import subprocess
import tempfile
import unittest

from data_platform.publishing.errors import ContractViolation
from data_platform.publishing.urls import (
    PRIVATE_PARAMETER, SafeUrl, is_bare_origin, parse_https_url, private_parameter_keys)

ROOT = Path(__file__).resolve().parents[2]
READER = (ROOT / "web" / "src" / "lib" / "snapshot.ts").read_text(encoding="utf-8")
READER_PRIVATE = re.search(r"const privateParameter = /(.+)/i;", READER)
NODE = shutil.which("node")
HOST_253 = ".".join(["a" * 63] * 3 + ["b" * 61])
KEYWORDS = ("api_key", "api-key", "apikey", "token", "secret", "password", "signature", "credential",
            "authorization", "app_id", "app-id", "appid")
EXACT = ("app_id", "app-id", "appid")  # matched only as the whole parameter name

# text -> (origin, query, fragment)
ACCEPTED = {
    "https://a.example": ("https://a.example", None, None),
    "https://a.example/": ("https://a.example", None, None),
    "https://a.example/listing/42": ("https://a.example", None, None),
    "https://a.example/listing/42?tracking=approved": ("https://a.example", "tracking=approved", None),
    "https://a.example/x?a=1&b=2#frag": ("https://a.example", "a=1&b=2", "frag"),
    "https://a.example?x": ("https://a.example", "x", None),
    "https://a.example#f": ("https://a.example", None, "f"),
    "https://a.example/?": ("https://a.example", "", None),
    "https://a.example/#": ("https://a.example", None, ""),
    "https://a.example/?#": ("https://a.example", "", ""),
    "https://a.example??x": ("https://a.example", "?x", None),
    "https://a.example?x#y#z": ("https://a.example", "x", "y#z"),
    "https://a.example#y?z": ("https://a.example", None, "y?z"),
    "https://a.example:443": ("https://a.example", None, None),
    "https://a.example:443/x": ("https://a.example", None, None),
    "https://a.example:8443": ("https://a.example:8443", None, None),
    "https://a.example:8443/x?y=1#z": ("https://a.example:8443", "y=1", "z"),
    "https://a.example:1": ("https://a.example:1", None, None),
    "https://a.example:80": ("https://a.example:80", None, None),
    "https://a.example:4430": ("https://a.example:4430", None, None),
    "https://a.example:65535": ("https://a.example:65535", None, None),
    "https://localhost": ("https://localhost", None, None),
    "https://a": ("https://a", None, None),
    "https://a.b.c.d.example/p/../q": ("https://a.b.c.d.example", None, None),
    "https://1.2.3.4.example": ("https://1.2.3.4.example", None, None),
    "https://1a.b": ("https://1a.b", None, None),
    "https://a.b1": ("https://a.b1", None, None),
    "https://a-b.c-d.example": ("https://a-b.c-d.example", None, None),
    "https://axn--b.example": ("https://axn--b.example", None, None),
    "https://" + "a" * 63 + ".example": ("https://" + "a" * 63 + ".example", None, None),
    "https://" + HOST_253: ("https://" + HOST_253, None, None),
    "https://a.example/%41%2f%C3%A9": ("https://a.example", None, None),
    "https://a.example/@x": ("https://a.example", None, None),
    "https://a.example?u@b.example": ("https://a.example", "u@b.example", None),
    "https://a.example/[x]": ("https://a.example", None, None),
    "https://a.example/~._-!$&'()*+,;=:@": ("https://a.example", None, None),
    "https://publisher.example/listing/7?tracking=approved&utm_source=joblens#apply":
        ("https://publisher.example", "tracking=approved&utm_source=joblens", "apply"),
}
# class -> (rejected texts, the closest accepted text)
REJECTED = {
    "http scheme": (["http://a.example", "http://a.example:443/x"], "https://a.example"),
    "other scheme": (["ftp://a.example", "//a.example", "a.example", "/listing/1", "javascript:alert(1)",
                      "data:text/html,x", "https:/a.example", "https:a.example", "https//a.example",
                      "https:///a.example", "https://", "https:///", ""], "https://a.example"),
    "uppercase scheme": (["HTTPS://a.example", "Https://a.example", "httpS://a.example"], "https://a.example"),
    "uppercase host": (["https://A.example", "https://a.Example", "https://a.EXAMPLE/x"], "https://a.example/X"),
    "userinfo": (["https://u@a.example", "https://u:p@a.example", "https://a.example@b.example",
                  "https://@a.example", "https://:@a.example", "https://a.example:443@b.example"],
                 "https://a.example/@b.example"),
    "ipv4": (["https://127.0.0.1", "https://10.0.0.1:8443/x", "https://1.2.3.4", "https://127.1"],
             "https://1.2.3.4.example"),
    "numeric last label": (["https://a.123", "https://a.example.0", "https://123", "https://a.1b",
                            "https://4294967295"], "https://a.b1"),
    "0x host": (["https://0x7f000001", "https://a.0x1f", "https://0x7f.1", "https://0x7f.0.0.0x1"],
                "https://x7f.example"),
    "ipv6 literal": (["https://[::1]", "https://[::1]:8443/", "https://[2001:db8::1]/x", "https://[a.example]"],
                     "https://a.example/[::1]"),
    "trailing dot": (["https://a.example.", "https://a.example./x", "https://a.example.:8443"],
                     "https://a.example"),
    "empty label": (["https://a..example", "https://.a.example", "https://.", "https://../x"],
                    "https://a.b.example"),
    "hyphen at label edge": (["https://-a.example", "https://a-.example", "https://a.-b.example",
                              "https://a.b-.example", "https://a.example-", "https://-"],
                             "https://a-b.example"),
    "label over 63": (["https://" + "a" * 64 + ".example", "https://a." + "b" * 64],
                      "https://" + "a" * 63 + ".example"),
    "host over 253": (["https://" + HOST_253 + "b", "https://" + ".".join(["a" * 63] * 4)],
                      "https://" + HOST_253),
    "punycode label": (["https://xn--bcher-kva.example", "https://a.xn--p1ai", "https://xn--a.b.example",
                        "https://xn--"], "https://axn--b.example"),
    "underscore or other host character": (["https://a_b.example", "https://a%2eexample",
                                            "https://a.example%2e", "https://a!b.example",
                                            "https://a.exam;ple", "https://a,b"], "https://a-b.example"),
    "backslash": (["https://a.example\\path", "https://a\\b.example", "https:\\\\a.example",
                   "https://a.example/\\x", "https://a.example?\\"], "https://a.example/path"),
    "whitespace": (["https://a.example/a b", "https://a .example", "https://a.example/\tb",
                    "https://a.example/\nb", "https://a.example/a\rb", "https://a.example/\u00a0",
                    "https://a.example/\u2028x", "ht tps://a.example"], "https://a.example/a%20b"),
    "untrimmed": ([" https://a.example", "https://a.example ", "\thttps://a.example", "https://a.example\n",
                   "https://a.example\r\n", "\ufeffhttps://a.example", "https://a.example/\ufeff",
                   "\u00a0https://a.example", "https://a.example\u3000"], "https://a.example"),
    "control character": (["https://a.example/\x00", "https://a.example/\x01", "https://a.example/\x1f",
                           "https://a.example/\x7f", "https://a.example/\x85", "\x1fhttps://a.example",
                           "https://a.example\x85"], "https://a.example/%00"),
    "non-ascii": (["https://b\u00fccher.example", "https://a.example/\u00e9", "https://a.example/?q=\u65e5",
                   "https://a.example/#\U0001f600", "https://\uff41.example", "https://a\u3002example",
                   "https://a.example/\ud800", "https://\u0430.example"], "https://a.example/%C3%A9"),
    "quote or angle character": (['https://a.example/"x"', "https://a.example/<x>", "https://a.example/>",
                                  "https://a.example/{x}", "https://a.example/|", "https://a.example/^",
                                  "https://a.example/`", 'https://a.example?"', "https://a.example#<"],
                                 "https://a.example/'x'"),
    "bad percent escape": (["https://a.example/%", "https://a.example/%4", "https://a.example/%zz",
                            "https://a.example/%4g", "https://a.example/?a=%", "https://a.example/#%A",
                            "https://a.example/%%41", "https://a.example/%u0041"], "https://a.example/%4A%4a"),
    "port 0": (["https://a.example:0", "https://a.example:0/x", "https://a.example:00"],
               "https://a.example:1"),
    "port over 65535": (["https://a.example:65536", "https://a.example:99999", "https://a.example:100000",
                         "https://a.example:4294967739"], "https://a.example:65535"),
    "leading zero port": (["https://a.example:0443", "https://a.example:00443", "https://a.example:08443",
                           "https://a.example:080"], "https://a.example:443"),
    "malformed port": (["https://a.example:", "https://a.example:/x", "https://a.example:+443",
                        "https://a.example:-1", "https://a.example:44a", "https://a.example:443:443",
                        "https://a.example::443", "https://a.example:4 43"], "https://a.example:443"),
    "over 2048 utf-16 units": (["https://a.example/" + "a" * 2031, "https://a.example/?" + "a=1&" * 600,
                                "https://a.example/" + "a" * 5000], "https://a.example/" + "a" * 2030),
}
NODE_ORACLE = r"""
const input = JSON.parse(require("fs").readFileSync(process.argv[2], "utf8"));
const privateParameter = new RegExp(input.privateParameter, "i");
const result = input.urls.map((text) => {
  let url;
  try { url = new URL(text); } catch { return null; }
  const keys = [...url.searchParams.keys(), ...new URLSearchParams(url.hash.slice(1)).keys()];
  return { origin: url.origin, protocol: url.protocol, username: url.username, password: url.password,
           href: url.href, flagged: keys.filter((key) => privateParameter.test(key)) };
});
process.stdout.write(JSON.stringify(result));
"""


def keys_of(text):
    return private_parameter_keys(parse_https_url(text))


def percent(text):
    return "".join(f"%{ord(char):02X}" for char in text)


def generated():
    """A fixed grid plus a seeded random mix of URL fragments: valid, invalid and borderline."""
    hosts = ["a.example", "localhost", "a", "1a.b", "a.b1", "a.b-c", "1.2.3.4.example", "a--b.example",
             "axn--b.example", "0.a", "0x1f.com", "127.0.0.1.nip", "a.1", "A.example", "a.example.", HOST_253]
    ports = ["", ":443", ":8443", ":1", ":65535", ":80", ":0", ":65536", ":0443", ":"]
    tails = ["", "/", "/p", "/p/../q", "/%41%2f", "?x=1", "#f", "/?a=1&b=2#c=3", "/a;b,c", "/@x",
             "?u@b.example", "/[x]", "//double", "/.", "/..", "?", "#", "/?#", "??x", "#?x", "/a:b",
             "?a=b#c?d#e", "?token=1", "#?app_id=1", "??app_id=1", "#??app_id=1", "?a=1;secret=2",
             "?%61pi%5Fkey=1", "?app_id+=1", "?to+ken", "?'app_id=1", "?%EF%BB%BFapp_id=1",
             "?%C5%BFecret=1", "?to%E2%84%AAen=1", "?%FFtoken", "?a%26token=1", "?a%3Dtoken=1&b",
             "#a=1&PASSWORD=2", "?x=1#y=2&Api-Key=3"]
    grid = [f"https://{host}{port}{tail}" for host in hosts for port in ports for tail in tails]
    rng = random.Random(7)
    labels = ["a", "b1", "example", "1a", "x-y", "a--b", "com", "0", "1", "0x1f", "xn--a", "-a", "A", "a_b", ""]
    pieces = ["/", "/", "?", "?", "#", "&", "&", "=", "=", "+", ";", ":", ".", "@", "'", "[", "]", "~", "%",
              "%41", "%2F", "%5F", "%2D", "%20", "%26", "%3D", "x", "1", "api", "API", "key", "_key", "-key",
              "app", "App", "id", "_id", "token", "Secret", "password", "signature", "credential",
              "authorization", "tracking=approved"]
    mix = []
    for _ in range(6000):
        host = ".".join(rng.choice(labels[:7] if rng.random() < 0.8 else labels)
                        for _ in range(rng.randint(1, 3)))
        port = rng.choice(["", "", "", ":443", ":8443", ":0", ":65536", ":08"])
        lead = rng.choice(["/", "?", "#", "/?", "/#", "?", "#?", ""])
        mix.append(f"https://{host}{port}{lead}" + "".join(rng.choice(pieces) for _ in range(rng.randint(0, 8))))
    return grid + mix


def parsed_or_none(text):
    try:
        return parse_https_url(text)
    except ContractViolation:
        return None


class AcceptedUrls(unittest.TestCase):
    def test_SNAP_05_accepted_forms_keep_text_and_report_origin_query_fragment(self):
        for text, (origin, query, fragment) in ACCEPTED.items():
            with self.subTest(text=text[:60]):
                url = parse_https_url(text)
                self.assertIs(SafeUrl, type(url))
                self.assertEqual((text, origin, query, fragment),
                                 (url.original, url.origin, url.query, url.fragment))
                self.assertEqual(text.encode("ascii"), url.original.encode("utf-8"))

    def test_SNAP_05_approved_tracking_parameters_are_preserved_byte_for_byte(self):
        for text in ("https://publisher.example/listing/1?tracking=approved",
                     "https://publisher.example/listing/1?TRACKING=Approved&utm_source=a+b&ref=%7Ex#top",
                     "https://example.invalid/job/1?tracking=approved&tracking=approved&&x=",
                     "https://publisher.example/a/../b/./c//d?tracking=approved"):
            url = parse_https_url(text)
            self.assertEqual(text, url.original)
            self.assertEqual((), private_parameter_keys(url))
            self.assertIn("tracking=approved", url.query.lower())

    def test_default_port_is_elided_from_the_origin_only(self):
        self.assertEqual("https://a.example", parse_https_url("https://a.example:443/x?y").origin)
        self.assertEqual("https://a.example:443/x?y", parse_https_url("https://a.example:443/x?y").original)
        self.assertEqual("https://a.example:4430", parse_https_url("https://a.example:4430").origin)
        self.assertEqual("https://a.example:44", parse_https_url("https://a.example:44").origin)
        self.assertEqual(parse_https_url("https://a.example").origin,
                         parse_https_url("https://a.example:443").origin)
        self.assertNotEqual(parse_https_url("https://a.example").origin,
                            parse_https_url("https://a.example:8443").origin)

    def test_length_limit_is_2048_utf16_units_inclusive(self):
        for length, accepted in ((2047, True), (2048, True), (2049, False), (4096, False)):
            text = "https://a.example/" + "a" * (length - 18)
            self.assertEqual(length, len(text))
            self.assertEqual(accepted, parsed_or_none(text) is not None, length)

    def test_safe_url_is_an_immutable_value(self):
        url = parse_https_url("https://a.example/x?y=1#z")
        self.assertEqual(SafeUrl("https://a.example/x?y=1#z", "https://a.example", "y=1", "z"), url)
        with self.assertRaises(FrozenInstanceError):
            url.origin = "https://evil.example"


class RejectedUrls(unittest.TestCase):
    def test_SNAP_05_every_unsafe_class_is_refused(self):
        self.assertGreaterEqual(len(REJECTED), 28)
        for name, (texts, control) in REJECTED.items():
            self.assertIsNotNone(parsed_or_none(control), name)
            for text in texts:
                with self.subTest(case=name, text=ascii(text)[:60]):
                    with self.assertRaises(ContractViolation):
                        parse_https_url(text)
                    self.assertFalse(is_bare_origin(text))

    def test_only_text_is_accepted(self):
        self.assertIsNotNone(parsed_or_none("https://a.example"))
        for value in (None, b"https://a.example", bytearray(b"https://a.example"), 5, 1.5, True,
                      ["https://a.example"], ("https://a.example",), {"url": "https://a.example"},
                      parse_https_url("https://a.example")):
            with self.subTest(kind=type(value).__name__):
                with self.assertRaises(ContractViolation):
                    parse_https_url(value)
                self.assertFalse(is_bare_origin(value))

    def test_refusal_never_echoes_the_link(self):
        for text in ("https://user:hunter2-marker@a.example/x", "http://a.example/?token=hunter2-marker",
                     "https://a.example/hunter2-marker\\x", "https://a.example:99999/hunter2-marker"):
            with self.assertRaises(ContractViolation) as caught:
                parse_https_url(text)
            self.assertNotIn("hunter2", str(caught.exception) + repr(caught.exception.reasons))


class BareOrigin(unittest.TestCase):
    def test_SNAP_05_only_the_canonical_origin_is_bare(self):
        for text in ("https://a.example", "https://a.example:8443", "https://localhost", "https://a.b1:1",
                     "https://publisher.example", "https://example.invalid", "https://" + HOST_253):
            with self.subTest(text=text[:40]):
                self.assertTrue(is_bare_origin(text))
                self.assertEqual(text, parse_https_url(text).origin)
        for text in ("https://a.example/", "https://a.example:443", "https://a.example:443/",
                     "https://a.example?", "https://a.example?x", "https://a.example#", "https://a.example#f",
                     "https://a.example/p", "https://a.example:8443/", "https://a.example:08443",
                     "http://a.example", "https://A.example", "https://a.example.", "a.example", "",
                     "https://u@a.example", " https://a.example", "https://a.example\n"):
            with self.subTest(text=ascii(text)):
                self.assertFalse(is_bare_origin(text))


class PrivateParameters(unittest.TestCase):
    def test_SNAP_05_pattern_is_the_one_the_reader_applies(self):
        self.assertIsNotNone(READER_PRIVATE)
        self.assertEqual(READER_PRIVATE.group(1), PRIVATE_PARAMETER.pattern)
        self.assertTrue(PRIVATE_PARAMETER.flags & re.IGNORECASE)
        self.assertEqual(2, READER.count("privateParameter.test(key)"))

    def test_SNAP_05_every_keyword_is_found_in_query_and_fragment(self):
        forms = {"plain": lambda key: key, "upper": str.upper, "title": str.title,
                 "percent-encoded": percent, "first letter encoded": lambda key: percent(key[0]) + key[1:],
                 "lower hex": lambda key: percent(key).lower()}
        places = ("https://a.example/?{}=1", "https://a.example?{}", "https://a.example/x?a=1&{}=2&b=3",
                  "https://a.example/#{}=1", "https://a.example/#?{}=1", "https://a.example/?a=1#b=2&{}",
                  "https://a.example/?{}=", "https://a.example/#{}=")
        for keyword in KEYWORDS:
            for form, encode in forms.items():
                name = encode(keyword)
                decoded = keyword if "%" in name else name
                for place in places:
                    with self.subTest(keyword=keyword, form=form, place=place):
                        self.assertEqual((decoded,), keys_of(place.format(name)))

    def test_SNAP_05_credential_words_match_inside_longer_names_but_app_id_is_exact(self):
        for keyword in KEYWORDS:
            for name in (f"x_{keyword}", f"{keyword}2", f"my{keyword}s", f"h{keyword}"):
                with self.subTest(name=name):
                    expected = () if keyword in EXACT else (name,)
                    self.assertEqual(expected, keys_of(f"https://a.example/?{name}=1"))
                    self.assertEqual(expected, keys_of(f"https://a.example/#{name}=1"))
        self.assertEqual(("app_id",), keys_of("https://a.example/?app_id=1"))
        self.assertEqual((), keys_of("https://a.example/?happ_id=1"))
        self.assertEqual((), keys_of("https://a.example/?app_id2=1"))
        self.assertEqual((), keys_of("https://a.example/?app__id=1"))

    def test_SNAP_05_blank_values_and_repeats_are_still_reported_in_order(self):
        self.assertEqual(("api_key",), keys_of("https://a.example/?api_key="))
        self.assertEqual(("api_key",), keys_of("https://a.example/?api_key"))
        self.assertEqual(("token", "secret", "password"),
                         keys_of("https://a.example/?token=1&x=2&&secret=3#y&password=4"))
        self.assertEqual(("token", "token"), keys_of("https://a.example/?token=1&token=2"))
        self.assertEqual(("api_key", "api_key"), keys_of("https://a.example/?api_key=1#api_key=2"))
        self.assertEqual((), keys_of("https://a.example/?a=b=token"))
        self.assertEqual(("token",), keys_of("https://a.example/?token=a=b"))

    def test_SNAP_05_plus_is_a_space_and_escapes_are_decoded_before_matching(self):
        cases = {"?api+key=1": (), "?to+ken=1": (), "?app+id=1": (), "?token+=1": ("token ",),
                 "?+secret=1": (" secret",), "?app_id+=1": (), "?+app_id=1": (), "?app%20id=1": (),
                 "?app%2Did=1": ("app-id",), "?app%5fid=1": ("app_id",), "?api%2Bkey=1": (),
                 "?a%26token=1": ("a&token",), "?a%3Dtoken=1": ("a=token",), "?%FFtoken=1": ("\ufffdtoken",),
                 "?%EF%BB%BFapp_id=1": (), "?%C5%BFecret=1": (), "?to%E2%84%AAen=1": ()}
        for tail, expected in cases.items():
            with self.subTest(tail=tail):
                self.assertEqual(expected, keys_of("https://a.example/" + tail))
                self.assertEqual(expected, keys_of("https://a.example/#" + tail[1:]))

    def test_SNAP_05_one_leading_question_mark_is_dropped_from_the_fragment_only(self):
        self.assertEqual(("app_id",), keys_of("https://a.example/#?app_id=1"))
        self.assertEqual((), keys_of("https://a.example/#??app_id=1"))
        self.assertEqual(("?api_key",), keys_of("https://a.example/#??api_key=1"))
        self.assertEqual((), keys_of("https://a.example/??app_id=1"))
        self.assertEqual(("?token",), keys_of("https://a.example/??token=1"))
        self.assertEqual((), keys_of("https://a.example/#x?app_id=1"))

    def test_SNAP_05_approved_parameters_values_and_paths_are_not_flagged(self):
        for text in ("https://a.example", "https://a.example/", "https://a.example/?", "https://a.example/#",
                     "https://a.example/?tracking=approved", "https://a.example/?utm_source=x&ref=y&id=7",
                     "https://a.example/?key=1&page=2&app=3&id=4&apps_id=5&tok=6&sign=7&auth=8&pass=9",
                     "https://a.example/?next=token&q=api_key&redirect=secret#section-2",
                     "https://a.example/token/secret/app_id?tracking=approved",
                     "https://a.example/password#top", "https://a.example/?a=1;token=2",
                     "https://a.example/?&&=token&=#&&=secret"):
            with self.subTest(text=text):
                self.assertEqual((), keys_of(text))
        self.assertIs(tuple, type(keys_of("https://a.example/?tracking=approved")))


@unittest.skipUnless(NODE, "Node.js is not on PATH")
class WhatwgUrlOracle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        program, data = Path(scratch.name) / "oracle.js", Path(scratch.name) / "input.json"
        rejected = [text for texts, control in REJECTED.values() for text in [*texts, control]]
        cls.urls = [*ACCEPTED, *(text for text in rejected if "\ud800" not in text), *generated()]
        program.write_text(NODE_ORACLE, encoding="utf-8")
        data.write_text(json.dumps({"urls": cls.urls, "privateParameter": READER_PRIVATE.group(1)}),
                        encoding="utf-8")
        done = subprocess.run([NODE, str(program), str(data)], capture_output=True, timeout=120)
        if done.returncode:
            raise RuntimeError(done.stderr.decode("utf-8", "replace")[-400:])
        cls.theirs = json.loads(done.stdout.decode("utf-8"))
        cls.pairs = [(text, parsed_or_none(text), node) for text, node in zip(cls.urls, cls.theirs)]

    def test_SNAP_05_everything_accepted_has_the_same_origin_in_the_browser_parser(self):
        accepted, problems = 0, []
        for text, ours, node in self.pairs:
            if ours is None:
                continue
            accepted += 1
            if node is None or (node["origin"], node["protocol"], node["username"], node["password"]) != (
                    ours.origin, "https:", "", ""):
                problems.append((text, ours.origin, node))
        self.assertEqual([], problems[:10])
        self.assertGreater(accepted, 3000)
        self.assertGreater(sum(ours is None for _, ours, _ in self.pairs), 3000)

    def test_SNAP_05_private_parameter_keys_equal_the_reader_verdict(self):
        problems, flagged = [], 0
        for text, ours, node in self.pairs:
            if ours is not None and node is not None:
                flagged += bool(node["flagged"])
                if list(private_parameter_keys(ours)) != node["flagged"]:
                    problems.append((text, private_parameter_keys(ours), node["flagged"]))
        self.assertEqual([], problems[:10])
        self.assertGreater(flagged, 500)

    def test_SNAP_05_bare_origin_equals_the_browser_origin_text(self):
        bare, problems = 0, []
        for text, ours, node in self.pairs:
            if ours is None or node is None:
                continue
            canonical = node["origin"] == text
            bare += canonical
            if is_bare_origin(text) != canonical or (canonical and node["href"] != text + "/"):
                problems.append((text, is_bare_origin(text), node))
        self.assertEqual([], problems[:10])
        self.assertGreater(bare, 50)

    def test_refused_links_include_those_the_browser_would_silently_rewrite(self):
        rewritten = {"https://A.example": "https://a.example", "https://127.1": "https://127.0.0.1",
                     "https://0x7f.1": "https://127.0.0.1",
                     "https://u:p@a.example": "https://a.example", "https://a.example\\path": "https://a.example",
                     "https://\uff41.example": "https://a.example", "HTTPS://a.example": "https://a.example"}
        origins = {text: node and node["origin"] for text, _, node in self.pairs}
        for text, origin in rewritten.items():
            with self.subTest(text=ascii(text)):
                self.assertEqual(origin, origins[text])
                self.assertIsNone(parsed_or_none(text))


if __name__ == "__main__":
    unittest.main()
