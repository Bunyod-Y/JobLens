"""The repository is public. No tracked file may hold a mail address of a real person.

A finding gives a zero-based file index and a line, never the path or address.
"""
import io
from pathlib import Path
import re
import subprocess
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
# ASCII atom characters plus dots, or a quoted string with escaped characters.
# Start at the atom boundary to avoid rescanning long runs of ordinary text.
ATOM = rb"[a-z0-9.!#$%&'*+/=?^_`{|}~-]"
QUOTED = rb'"(?:[^"\\\r\n]|\\[^\r\n])*"'
ADDRESS = re.compile(rb"(?:" + QUOTED + rb"|(?<!" + ATOM + rb")" + ATOM + rb"+)"
                     rb"(?:@|%40|&#64;)([a-z0-9](?:[a-z0-9.\-]*[a-z0-9])?\.[a-z]{2,})", re.IGNORECASE)
# Reserved for examples (RFC 2606 and 6761): they cannot belong to anybody. And the address that
# GitHub gives an account so that the real one stays private.
RESERVED = re.compile(rb"(?:.+\.)?(?:example|invalid|test|localhost|example\.(?:com|net|org))|users\.noreply\.github\.com",
                      re.IGNORECASE)


def lines_with_addresses(data):
    data = data.replace(b"\0", b"")  # UTF-16 text reads like ASCII without its zero bytes
    return [number for number, line in enumerate(data.splitlines(), 1)
            if any(not RESERVED.fullmatch(found[1]) for found in ADDRESS.finditer(line))]


def filename_has_address(name):
    # A suffix can also be a domain label. Strip known file extensions only
    # while a dotted domain remains. Unknown suffixes get no exemption.
    extensions = {b"md", b"sql", b"txt", b"json", b"yaml", b"yml", b"py", b"csv",
                  b"test", b"example", b"invalid", b"localhost"}
    for component in name.encode("utf-8").split(b"/"):
        for match in ADDRESS.finditer(component):
            domain = match[1].lower()
            while True:
                stem, _, suffix = domain.rpartition(b".")
                if suffix not in extensions or b"." not in stem:
                    break
                domain = stem
            if not RESERVED.fullmatch(domain):
                return True
    return False


def files():
    """Tracked files, and new ones that are not ignored: a finding should come before the commit."""
    try:
        listed = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
                                capture_output=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as failure:
        raise unittest.SkipTest("not a Git checkout") from failure
    return sorted(name.decode("utf-8") for name in listed.split(b"\0") if name)


def repository_findings():
    # Keep paths out of the assertion frame even with unittest --locals.
    names = files()
    found = []
    for index, name in enumerate(names):
        if filename_has_address(name):
            found.append(f"file name {index}")
        path = ROOT / name
        try:
            if path.is_file():
                found.extend(f"file {index}:{number}" for number in lines_with_addresses(path.read_bytes()))
        except OSError:
            found.append(f"file {index} unreadable")
    return len(names), found


class PrivacyRegressions(unittest.TestCase):
    def scan(self, name, content=b""):
        # Exercise the actual repository assertion and capture its public traceback.
        root = MagicMock()
        path, missing = MagicMock(), MagicMock()
        missing.is_file.return_value = False
        path.is_file.return_value = True
        path.read_bytes.return_value = content
        names = ["safe"] * 200 + [name]
        output = io.StringIO()
        with patch(__name__ + ".files", return_value=names), patch(__name__ + ".ROOT", root):
            root.__truediv__.side_effect = lambda item: path if item == name else missing
            runner = unittest.TextTestRunner(stream=output, tb_locals=True)
            result = runner.run(Privacy("test_no_file_holds_a_personal_address"))
        self.assertFalse(result.errors)
        return bool(result.failures), output.getvalue()

    def test_failure_output_uses_only_indices_and_lines(self):
        address = "synthetic@" + "mail-host.net"
        failed, output = self.scan(address + ".md", b"first\n" + address.encode())
        self.assertTrue(failed)
        self.assertFalse(address in output)
        self.assertTrue("file 200:2" in output and "file name 200" in output)

    def test_filename_extensions_cannot_hide_addresses(self):
        address = "synthetic@" + "mail-host.net"
        for index, name in enumerate((address + ".test", address + ".EXAMPLE", address + ".md",
                                      address + ".test/notes.md", address, address + ".unknown",
                                      address + ".test.md", address + ".invalid", address + ".localhost")):
            with self.subTest(case=index):
                self.assertTrue(self.scan(name)[0])

    def test_reserved_example_filenames(self):
        for index, domain in enumerate(("example.com.md", "publisher.example", "host.test",
                                        "sub.example.org.sql", "example.net", "host.test.txt")):
            with self.subTest(case=index):
                self.assertFalse(self.scan("synthetic@" + domain)[0])

    def test_quoted_and_apostrophe_local_parts(self):
        for index, local in enumerate(('"synthetic user"', "synthetic'", r'"escaped\" quote"')):
            with self.subTest(case=index):
                self.assertEqual(lines_with_addresses((local + "@" + "mail-host.net").encode()), [1])


class Privacy(unittest.TestCase):
    def test_no_file_holds_a_personal_address(self):
        count, found = repository_findings()
        self.assertGreater(count, 200)  # the list itself works
        self.assertEqual(found, [], "privacy scan failed")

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
