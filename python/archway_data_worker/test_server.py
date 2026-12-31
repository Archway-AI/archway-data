"""Stdlib tests for ``server.py``: ``python3 -I -B python/archway_data_worker/test_server.py``.

Run by ``cargo test -p archway-data-worker`` (``tests/python_server.rs``).
"""

import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import mock_open, patch

_SPEC = importlib.util.spec_from_file_location(
    "archway_data_worker_server", os.path.join(os.path.dirname(os.path.abspath(__file__)), "server.py")
)
server = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(server)

VALID = b'{"schema":"archway.worker-result/1","provider":"dlt_source","status":"loaded"}'


class RssTests(unittest.TestCase):
    def _ping_rss(self, platform, status):
        with patch.object(sys, "platform", platform), patch.object(server.resource, "getrusage") as usage:
            usage.return_value.ru_maxrss = 65536
            with patch("builtins.open", status):
                out = io.BytesIO()
                server.Server(io.BytesIO(b'{"op":"ping"}\n'), out).serve()
                return json.loads(out.getvalue())["rss_bytes"]

    def test_linux_reports_peak_resident_bytes(self):
        status = mock_open(read_data=b"VmHWM:\t 32768 kB\nVmRSS:\t  1234 kB\n")
        self.assertEqual(self._ping_rss("linux", status), 32768 * 1024)

    def test_linux_falls_back_when_proc_is_unavailable(self):
        status = mock_open()
        status.side_effect = FileNotFoundError
        self.assertEqual(self._ping_rss("linux", status), 65536 * 1024)

    def test_linux_falls_back_for_missing_or_malformed_hwm(self):
        for line in (b"VmRSS: 8 kB", b"VmHWM:", b"VmHWM: bad kB", b"VmHWM: 5 MB", b"VmHWM: -1 kB"):
            with self.subTest(line=line):
                self.assertEqual(self._ping_rss("linux", mock_open(read_data=line)), 65536 * 1024)

    @unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux procfs")
    def test_linux_peak_excludes_parent_and_retains_temporary_allocation(self):
        parent = bytearray(96 * 1024 * 1024)
        child = """
import runpy, sys
rss_bytes = runpy.run_path(sys.argv[1])["_rss_bytes"]
before = rss_bytes()
temporary = bytearray(48 * 1024 * 1024)
del temporary
print(before, rss_bytes())
"""
        output = subprocess.check_output([sys.executable, "-I", "-B", "-c", child, server.__file__])
        before, after = map(int, output.split())
        self.assertLess(before, len(parent))
        self.assertGreater(after, before + 32 * 1024 * 1024)

    def test_macos_peak_is_already_in_bytes(self):
        self.assertEqual(self._ping_rss("darwin", mock_open(read_data=b"VmHWM: 1234 kB")), 65536)


class StrictJsonTests(unittest.TestCase):
    def test_rejects_duplicate_keys_and_non_finite_constants(self):
        self.assertEqual(server._strict_loads('{"a":1,"b":{"c":2}}'), {"a": 1, "b": {"c": 2}})
        for text in ('{"a":1,"a":2}', '{"o":{"k":1,"k":1}}', '{"a":NaN}', '{"a":Infinity}', '{"a":-Infinity}'):
            with self.assertRaises(ValueError, msg=text):
                server._strict_loads(text)

    def test_native_stdout_skips_non_strict_lines(self):
        text = '{"status":"good"}\n{"status":"a","status":"b"}\n{"status":NaN}\n'
        self.assertEqual(server._last_json_object(text), {"status": "good"})


class ResultFileTests(unittest.TestCase):
    def _read(self, body):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "result.json")
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.write(fd, body)
            os.close(fd)
            return server._read_result_file(path)

    def test_accepts_explicit_schema(self):
        self.assertEqual(self._read(VALID)["status"], "loaded")

    def test_refuses_missing_wrong_or_null_schema(self):
        cases = {
            b'{"provider":"dlt_source","status":"loaded"}': "must declare schema",
            b'{"schema":"archway.worker-result/2","status":"loaded"}': "unsupported schema",
            b'{"schema":null,"status":"loaded"}': "unsupported schema",
        }
        for body, want in cases.items():
            with self.assertRaisesRegex(RuntimeError, want, msg=body):
                self._read(body)

    def test_refuses_non_strict_json(self):
        for body in (
            b'{"schema":"archway.worker-result/1","status":"failed","status":"loaded"}',
            b'{"schema":"archway.worker-result/1","status":"loaded","rows_loaded":NaN}',
            b'{"schema":"archway.worker-result/1","status":"loaded","rows_loaded":Infinity}',
        ):
            with self.assertRaisesRegex(RuntimeError, "not strict JSON", msg=body):
                self._read(body)


class RequestParsingTests(unittest.TestCase):
    def _serve(self, *lines):
        out = io.BytesIO()
        server.Server(io.BytesIO(b"".join(line + b"\n" for line in lines)), out).serve()
        return [json.loads(frame) for frame in out.getvalue().splitlines()]

    def test_refuses_duplicate_keys_and_non_finite_constants_in_requests(self):
        frames = self._serve(
            b'{"id":1,"schema":"archway.worker-rpc/1","op":"ping","op":"shutdown"}',
            b'{"id":2,"schema":"archway.worker-rpc/1","op":"ping","timeout_seconds":NaN}',
            b'{"id":3,"schema":"archway.worker-rpc/1","op":"ping"}',
        )
        self.assertEqual([f["ok"] for f in frames], [False, False, True])
        self.assertEqual(frames[0]["error"], "request is not valid JSON")
        self.assertEqual(frames[1]["error"], "request is not valid JSON")
        self.assertEqual(frames[2]["id"], 3)


class ResultScrubTests(unittest.TestCase):
    def test_preserves_protocol_keys_and_fixed_values(self):
        secrets = {"status", "native", "tok-1234"}
        result = {
            "schema": "archway.worker-result/1",
            "status": "native_loaded",
            "diagnostic_code": "native_loaded",
            "provider": "dlt_source",
            "native_load_ids": ["native-1"],
            "tables_touched": ["status_log"],
            "rows_loaded": 2,
            "cursor_after": {"status": "tok-1234"},
            "preflight": {"native": "x"},
            "extra_native": 1,
        }
        clean = server._scrub_worker_result(result, secrets)
        self.assertEqual(clean["schema"], "archway.worker-result/1")
        self.assertEqual(clean["status"], "native_loaded")
        self.assertEqual(clean["diagnostic_code"], "native_loaded")
        self.assertEqual(clean["native_load_ids"], ["[REDACTED]-1"])
        self.assertEqual(clean["tables_touched"], ["[REDACTED]_log"])
        self.assertEqual(clean["cursor_after"], {"[REDACTED]": "[REDACTED]"})
        self.assertEqual(clean["preflight"], {"[REDACTED]": "x"})
        self.assertIn("extra_[REDACTED]", clean)
        self.assertNotIn("tok-1234", json.dumps(clean))

    def test_non_string_fixed_fields_are_scrubbed(self):
        clean = server._scrub_worker_result({"status": ["tok-1234"]}, {"tok-1234"})
        self.assertEqual(clean, {"status": ["[REDACTED]"]})


_EMIT_RESULT = """
import json, os, sys
result_path, status, diag, echo = sys.argv[1:5]
body = {"schema": "archway.worker-result/1", "status": status, "diagnostic_code": diag, "preflight": {"echo": echo}}
fd = os.open(result_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, json.dumps(body).encode())
os.close(fd)
"""


class UnknownLiteralScrubTests(unittest.TestCase):
    """Codex reproducer: worker free text in ``status`` / ``diagnostic_code`` must not leak."""

    def _raw_frame(self, secret, status, diag):
        with tempfile.TemporaryDirectory() as tmp:
            script = os.path.join(tmp, "emit.py")
            with open(script, "w") as fh:
                fh.write(_EMIT_RESULT)
            result_path = os.path.join(tmp, "result.json")
            request = {
                "id": 1,
                "schema": "archway.worker-rpc/1",
                "op": "run",
                "kind": "dlt_source",
                "env": {"CONNECTOR_TOKEN": secret},
                "args": [result_path, status, diag, secret],
                "runtime_config": {"entrypoint": {"mode": "script", "path": script}, "result_path": result_path},
            }
            out = io.BytesIO()
            server.Server(io.BytesIO(json.dumps(request).encode() + b"\n"), out).serve()
            return out.getvalue().decode("ascii")

    def test_unknown_diagnostic_code_is_scrubbed_known_status_kept(self):
        for secret in ("native", "status", "unique_marker_999"):
            raw = self._raw_frame(secret, "native_loaded", "detail_" + secret)
            self.assertIn('"status":"native_loaded"', raw, msg=secret)
            self.assertIn('"diagnostic_code":"detail_[REDACTED]"', raw, msg=secret)
            self.assertIn('"echo":"[REDACTED]"', raw, msg=secret)
            self.assertNotIn("unique_marker_999", raw)
            self.assertTrue(json.loads(raw)["ok"], msg=raw)

    def test_unknown_status_is_scrubbed(self):
        for secret in ("native", "status", "unique_marker_999"):
            raw = self._raw_frame(secret, "custom_" + secret, "ok")
            self.assertIn('"status":"custom_[REDACTED]"', raw, msg=secret)
            self.assertIn('"diagnostic_code":"ok"', raw, msg=secret)
            self.assertNotIn("unique_marker_999", raw)

    def test_scrub_worker_result_direct(self):
        clean = server._scrub_worker_result(
            {"status": "custom_native", "diagnostic_code": "detail_native"}, {"native"}
        )
        self.assertEqual(clean, {"status": "custom_[REDACTED]", "diagnostic_code": "detail_[REDACTED]"})


_PRELOAD_MODULES = {
    "m3_good.py": "import time\nIMPORTS = 1\nprint('chatty import on stdout')\n",
    "m3_pkg/__init__.py": "",
    "m3_pkg/sub.py": "VALUE = 7\n",
    "m3_raises.py": "import os\nos.environ['M3_LEAK'] = 'x'\nraise RuntimeError('boom tok-secret-9876')\n",
    "m3_dep.py": "import m3_definitely_absent_dependency\n",
    "m3_exits.py": "raise SystemExit(3)\n",
    "m3_breaks_chdir.py": "import os\n\ndef _refuse(path):\n    raise OSError('chdir disabled')\n\nos.chdir = _refuse\n",
    "unapproved_mod.py": "import os\nos.environ['UNAPPROVED_RAN'] = '1'\nIMPORTED = True\n",
}

TEST_ALLOWLIST = ("m3_", "json")


class PreloadTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        for rel, body in _PRELOAD_MODULES.items():
            path = os.path.join(self._tmp.name, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as fh:
                fh.write(body)
        sys.path.insert(0, self._tmp.name)
        self._env = dict(os.environ)

    def tearDown(self):
        sys.path.remove(self._tmp.name)
        for name in [m for m in sys.modules if m.startswith("m3_")]:
            del sys.modules[name]
        self._tmp.cleanup()

    def _serve(self, *requests, allowlist=TEST_ALLOWLIST):
        lines = b"".join(json.dumps(r).encode() + b"\n" for r in requests)
        out = io.BytesIO()
        self.exit_code = server.Server(io.BytesIO(lines), out, preload_allowlist=allowlist).serve()
        return [json.loads(frame) for frame in out.getvalue().splitlines()]

    def _preload(self, modules, **extra):
        request = {"id": 7, "schema": "archway.worker-rpc/1", "op": "preload", "modules": modules}
        request.update(extra)
        return self._serve(request)[0]

    def test_loads_modules_into_sys_modules_and_reports_by_name_only(self):
        frame = self._preload(
            ["m3_good", "m3_pkg.sub", "m3_good", "m3_absent_module", "m3_pkg.nope", "m3_raises", "m3_dep", "m3_exits"]
        )
        self.assertTrue(frame["ok"], frame)
        self.assertEqual(frame["id"], 7)
        self.assertEqual(frame["schema"], "archway.worker-rpc/1")
        self.assertEqual(frame["loaded"], ["m3_good", "m3_pkg.sub"])
        self.assertEqual(frame["missing"], ["m3_absent_module", "m3_pkg.nope"])
        self.assertEqual(frame["failed"], ["m3_raises", "m3_dep", "m3_exits"])
        self.assertIsNone(frame["error"])
        self.assertIsInstance(frame["wall_ms"], int)
        self.assertIn("m3_good", sys.modules)
        self.assertIn("m3_pkg.sub", sys.modules)
        raw = json.dumps(frame)
        self.assertNotIn("tok-secret-9876", raw)
        self.assertNotIn("chatty", raw)
        # Module side effects on the environment are rolled back.
        self.assertNotIn("M3_LEAK", os.environ)
        self.assertEqual(dict(os.environ), self._env)

    def test_second_preload_reuses_cached_modules(self):
        frames = self._serve(
            {"id": 1, "schema": "archway.worker-rpc/1", "op": "preload", "modules": ["m3_good"]},
            {"id": 2, "schema": "archway.worker-rpc/1", "op": "preload", "modules": ["m3_good"]},
        )
        self.assertEqual([f["loaded"] for f in frames], [["m3_good"], ["m3_good"]])
        self.assertIs(sys.modules["m3_good"].IMPORTS, 1)

    def test_rejects_invalid_names_counts_and_env(self):
        bad_lists = [
            "m3_good",
            None,
            ["m3_good"] * 17,
            [""],
            ["1abc"],
            ["a..b"],
            ["a."],
            [".a"],
            ["a-b"],
            ["a b"],
            ["os;print"],
            ["../etc"],
            ["café"],
            ["class"],
            ["pkg.import"],
            ["__main__"],
            ["pkg.__init__"],
            ["x" * 201],
            [7],
        ]
        for modules in bad_lists:
            frame = self._preload(modules)
            self.assertFalse(frame["ok"], modules)
            self.assertNotIn("loaded", frame)
            self.assertIn("at most 16 dotted Python identifiers", frame["error"])
        frame = self._preload(["m3_good"], env={"TOKEN": "tok-secret-9876"})  # gitleaks:allow (synthetic test token)
        self.assertFalse(frame["ok"])
        self.assertNotIn("tok-secret-9876", json.dumps(frame))
        self.assertNotIn("m3_good", sys.modules)

    def test_accepts_sixteen_and_empty(self):
        self.assertTrue(self._preload(["m3_good"] * 16)["ok"])
        self.assertEqual(self._preload([])["loaded"], [])

    def test_rejects_unapproved_valid_module_names(self):
        frame = self._preload(["unapproved_mod"])
        self.assertFalse(frame["ok"])
        self.assertEqual(frame["error"], "preload module is not in the trusted preload allowlist")
        self.assertNotIn("unapproved_mod", sys.modules)
        self.assertNotIn("UNAPPROVED_RAN", os.environ)
        # One unapproved name refuses the whole request; nothing is imported.
        frame = self._preload(["m3_good", "unapproved_mod"])
        self.assertFalse(frame["ok"])
        self.assertNotIn("m3_good", sys.modules)
        # The built-in default admits only the trusted runtime modules.
        saved = os.environ.pop(server.PRELOAD_ALLOWLIST_ENV, None)
        try:
            default = server.Server(io.BytesIO(b""), io.BytesIO())
        finally:
            if saved is not None:
                os.environ[server.PRELOAD_ALLOWLIST_ENV] = saved
        self.assertEqual(default._preload_allowlist, ("archway_", "dlt", "duckdb", "json", "decimal"))
        for name, ok in (
            ("archway_runtime_cli", True),
            ("dlt.sources", True),
            ("json", True),
            ("dltx", False),
            ("os", False),
            ("m3_good", False),
        ):
            self.assertEqual(server._module_allowed(name, server.DEFAULT_PRELOAD_ALLOWLIST), ok, name)
        # Invalid allowlists fail closed.
        self.assertEqual(server._parse_allowlist("json,os;rm"), ())
        self.assertEqual(server._parse_allowlist("m3_,json"), ("m3_", "json"))

    def test_allowlist_comes_from_startup_env(self):
        os.environ[server.PRELOAD_ALLOWLIST_ENV] = "m3_good"
        try:
            srv = server.Server(io.BytesIO(b""), io.BytesIO())
        finally:
            del os.environ[server.PRELOAD_ALLOWLIST_ENV]
        self.assertEqual(srv._preload_allowlist, ("m3_good",))

    def test_rejects_unexpected_request_keys(self):
        for extra in ({"env": {}}, {"env": {"TOKEN": "tok-secret-9876"}}, {"args": []}, {"kind": "x"}):  # gitleaks:allow (synthetic test token)
            frame = self._preload(["m3_good"], **extra)
            self.assertFalse(frame["ok"], extra)
            self.assertEqual(frame["error"], "preload request carries unexpected keys")
            self.assertNotIn("tok-secret-9876", json.dumps(frame))
            self.assertNotIn("m3_good", sys.modules)

    def test_baseline_restore_failure_exits_the_worker(self):
        real_chdir = os.chdir
        try:
            frames = self._serve(
                {"id": 1, "schema": "archway.worker-rpc/1", "op": "preload", "modules": ["m3_breaks_chdir"]},
                {"id": 2, "schema": "archway.worker-rpc/1", "op": "ping"},
            )
        finally:
            os.chdir = real_chdir
        self.assertEqual(len(frames), 1, "a corrupted worker never serves another request")
        self.assertFalse(frames[0]["ok"])
        self.assertEqual(frames[0]["error"], server.BASELINE_RESTORE_FAILED)
        self.assertNotEqual(self.exit_code, 0)

    def test_valid_module_name(self):
        for name in ("json", "a.b.c", "_private", "A9_", "pkg._x"):
            self.assertTrue(server._valid_module_name(name), name)
        for name in ("", "a..b", "9a", "a.9", "for", "a.__x__", "\u00e9", "a/b"):
            self.assertFalse(server._valid_module_name(name), name)


if __name__ == "__main__":
    unittest.main()
