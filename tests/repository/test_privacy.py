"""The repository is public. No tracked file may hold a mail address of a real person.

A finding names the file and the line, never the address: test output is public too.
"""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
# Also the two usual ways to write the sign in URLs and HTML.
ADDRESS = re.compile(rb"[a-z0-9._%+\-]+(?:@|%40|&#64;)([a-z0-9](?:[a-z0-9.\-]*[a-z0-9])?\.[a-z]{2,})", re.IGNORECASE)
# Reserved for examples (RFC 2606 and 6761): they cannot belong to anybody. And the address that
# GitHub gives an account so that the real one stays private.
RESERVED = re.compile(rb"(?:.+\.)?(?:example|invalid|test|localhost|example\.(?:com|net|org))|users\.noreply\.github\.com",
                      re.IGNORECASE)


def lines_with_addresses(data):
    data = data.replace(b"\0", b"")  # UTF-16 text reads like ASCII without its zero bytes
    return [number for number, line in enumerate(data.splitlines(), 1)
            if any(not RESERVED.fullmatch(found[1]) for found in ADDRESS.finditer(line))]


def files():
    """Tracked files, and new ones that are not ignored: a finding should come before the commit."""
    try:
        listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                                capture_output=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as failure:
        raise unittest.SkipTest("not a Git checkout") from failure
    return sorted(name.decode("utf-8") for name in listed.split(b"\0") if name)


class Privacy(unittest.TestCase):
    def test_no_file_holds_a_personal_address(self):
        names = files()
        self.assertGreater(len(names), 200)  # the list itself works
        found = [f"{name}:{number}" for name in names if (ROOT / name).is_file()
                 for number in lines_with_addresses((ROOT / name).read_bytes())]
        found += [f"file name {index} of the list" for index, name in enumerate(names)
                  if lines_with_addresses(name.encode("utf-8"))]
        self.assertEqual(found, [], "a personal mail address is in a public file")

    def test_addresses_are_found_in_every_form(self):
        name, host = "some.one", "mail-host.net"  # never as one text: this file is checked too
        for text in (f"{name}@{host}", f"{name}@{host}".upper(), f"-- by {name}@{host}.", f"`{name}@{host}`",
                     f"<a href='mailto:{name}@{host}'>", f"?user={name}%40{host}", f"{name}&#64;{host}",
                     f"a@b.example, {name}@{host}", f"{name}@sub.{host}", f"{name}@example.{host}", f"{name}+tag@{host}"):
            for data in (text.encode(), b"first\r\n" + text.encode(), text.encode("utf-16")):
                with self.subTest(text=text.replace(host, "..."), size=len(data)):
                    self.assertTrue(lines_with_addresses(data))

    def test_reserved_addresses_and_other_signs_are_allowed(self):
        for text in ("x@publisher.example", "X@EXAMPLE.COM", "a@b.invalid", "user:pw@host.test", "1+me@users.noreply.github.com",
                     "@dataclass", "@types/node", "actions/checkout@v4", "a @ b.net", "joblens@{upstream}", "50%40"):
            with self.subTest(text=text):
                self.assertEqual(lines_with_addresses(text.encode()), [])


if __name__ == "__main__":
    unittest.main()
