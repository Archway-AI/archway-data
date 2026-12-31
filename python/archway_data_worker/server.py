"""Warm persistent Python worker for ``archway-data`` (``archway.worker-rpc/1``).

Launched by the Rust supervisor as ``<venv_python> -I -B server.py`` with a cleared
environment.  The protocol is newline-delimited JSON on stdin/stdout: one request
line in, exactly one response line out.  Zero third-party dependencies.

Invariants:

* fd 1 carries only RPC frames.  At startup the real stdout is duplicated to a
  private descriptor and fd 1 is pointed at stderr, so C-level writes from noisy
  libraries can never corrupt the frame stream.  During a job ``sys.stdout`` and
  ``sys.stderr`` are swapped for bounded in-memory tails.
* Per-request ``env`` is applied only for the duration of the job.  The baseline
  ``os.environ`` captured at startup is restored in a ``finally`` block, so values
  from job A never reach job B on the same warm process.
* Every request ``env`` value (except telemetry switches and non-secret baseline
  paths) is scrubbed from any returned ``error`` text and from the result's variable
  fields; result protocol keys and fixed ``schema`` / ``status`` /
  ``diagnostic_code`` / ``provider`` values are never rewritten (``status`` /
  ``diagnostic_code`` only when they are recognised literals; other text is scrubbed).
* Imported connector modules stay in ``sys.modules`` across jobs, so the second and
  later jobs skip interpreter and library cold start.
* ``preload`` imports at most 16 strictly validated dotted module names into
  ``sys.modules`` before the first job, under the baseline environment.  A preload
  request carries exactly ``id``/``schema``/``op``/``modules`` (never ``env`` or any
  other key), and every module must be admitted by the trusted allowlist received at
  startup in ``ARCHWAY_WORKER_PRELOAD_ALLOWLIST`` (built-in default otherwise); a
  syntactically valid but unapproved module is refused.  Absent or failing modules
  are reported by name only; exception text is never returned.
* If the baseline ``os.environ`` / ``sys.argv`` / working directory cannot be restored
  after a job or preload, the worker answers with a fatal error and exits, so a
  corrupted process is never reused.
"""

import importlib
import io
import json
import keyword
import os
import resource
import runpy
import stat
import sys
import time
import urllib.parse

RPC_SCHEMA = "archway.worker-rpc/1"
RESULT_SCHEMA = "archway.worker-result/1"
MAX_REQUEST_BYTES = 4 * 1024 * 1024
MAX_CAPTURE_CHARS = 4 * 1024 * 1024
MAX_RESULT_FILE_BYTES = 1024 * 1024
MAX_ERROR_CHARS = 8192
MAX_PRELOAD_MODULES = 16
MAX_MODULE_NAME_CHARS = 200
MAX_ALLOWLIST_ENTRIES = 64
PRELOAD_ALLOWLIST_ENV = "ARCHWAY_WORKER_PRELOAD_ALLOWLIST"
# Mirrors ``DEFAULT_PRELOAD_ALLOWLIST`` in ``crates/archway-data-worker/src/pool.rs``.
DEFAULT_PRELOAD_ALLOWLIST = ("archway_", "dlt", "duckdb", "json", "decimal")
PRELOAD_REQUEST_KEYS = frozenset(("id", "schema", "op", "modules"))
BASELINE_RESTORE_FAILED = "worker baseline restore failed; worker exiting"
REDACTED = "[REDACTED]"
NON_SECRET_ENV = frozenset(
    {
        "DO_NOT_TRACK",
        "PYTHONDONTWRITEBYTECODE",
        "ENABLE_RUNTIME_TRACE",
        "RUNTIME__DLTHUB_TELEMETRY",
        "DLT_PIPELINE__RUNTIME__DLTHUB_TELEMETRY",
        "TMPDIR",
        "TZ",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
    }
)


class BoundedTail(io.TextIOBase):
    """Text sink that keeps only the last ``limit`` characters written to it."""

    def __init__(self, limit=MAX_CAPTURE_CHARS):
        super().__init__()
        self._limit = limit
        self._chunks = []
        self._size = 0
        self.truncated = False

    def writable(self):
        return True

    def write(self, s):
        if not isinstance(s, str):
            s = str(s)
        self._chunks.append(s)
        self._size += len(s)
        if self._size > self._limit * 2:
            self._compact()
        return len(s)

    def _compact(self):
        text = "".join(self._chunks)
        if len(text) > self._limit:
            text = text[-self._limit :]
            self.truncated = True
        self._chunks = [text]
        self._size = len(text)

    def getvalue(self):
        self._compact()
        return self._chunks[0] if self._chunks else ""

    @property
    def encoding(self):
        return "utf-8"

    def isatty(self):
        return False


def _rss_bytes():
    if sys.platform.startswith("linux"):
        # VmHWM keeps temporary peaks since exec. ru_maxrss can include the supervisor.
        try:
            with open("/proc/self/status", "rb") as status:
                for line in status:
                    if line.startswith(b"VmHWM:"):
                        kb, unit = line[len(b"VmHWM:") :].split()
                        if unit == b"kB" and kb.isdigit():
                            return int(kb) * 1024
                        break
        except (OSError, ValueError):
            pass
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak) if sys.platform == "darwin" else int(peak) * 1024


def _secret_variants(value):
    found = set()
    stripped = value.strip()
    for v in (value, stripped, stripped.rstrip("/")):
        if len(v) < 4:
            continue
        found.add(v)
        for d in (
            json.dumps(v)[1:-1],
            urllib.parse.quote(v, safe=""),
            urllib.parse.quote_plus(v),
        ):
            if len(d) >= 4:
                found.add(d)
    return found


def _scrub(text, secrets):
    if not text:
        return text
    for secret in sorted(secrets, key=len, reverse=True):
        if secret and secret in text:
            text = text.replace(secret, REDACTED)
    return text


# ``archway.worker-result/1`` keys never rewritten by redaction, and the subset whose
# string values are fixed protocol literals (schema id, status / diagnostic codes,
# provider) that the Rust supervisor classifies on.  Mirrors ``scrub_worker_result_json``.
RESULT_PROTOCOL_KEYS = frozenset(
    (
        "schema",
        "status",
        "diagnostic_code",
        "provider",
        "native_load_ids",
        "rows_loaded",
        "tables_touched",
        "cursor_after",
        "preflight",
        "wall_ms",
    )
)
RESULT_FIXED_FIELDS = frozenset(("schema", "status", "diagnostic_code", "provider"))

# Closed sets of recognised ``status`` / ``diagnostic_code`` literals.  Only exact members
# are preserved verbatim; any other value is worker free text and is scrubbed.  Mirrors
# ``KNOWN_STATUS_LITERALS`` / ``KNOWN_DIAGNOSTIC_CODES`` in archway-data-core.
KNOWN_STATUSES = frozenset(
    (
        "ok", "native_loaded", "native_no_new_load", "phase_returned", "loaded", "noop", "partial",
        "partial_deferred", "skipped", "failed", "error", "refused", "unavailable", "timeout", "mismatch",
        "match", "healthy", "degraded", "unhealthy", "misconfigured", "missing_credentials", "shape_valid",
        "open", "resolved", "ready", "starting", "stopped", "pending", "running", "completed",
    )
)
KNOWN_DIAGNOSTIC_CODES = frozenset(
    (
        "ok", "noop", "native_loaded", "native_no_new_load", "native_phase_returned", "failed", "error",
        "refused", "timeout", "probe_timeout", "probe_failed", "readonly_scope_violation",
        "credentials_unavailable", "missing_credentials", "destination_not_yet_enabled", "manifest_invalid",
        "argument_invalid", "invalid_worker_result", "repull_deferred", "partial_deferred", "worker_crashed",
        "alert_dispatch_failed", "postgres_guard_unavailable", "store_views_refresh_failed",
        "reference_unreachable",
    )
)
KNOWN_LITERALS = {"status": KNOWN_STATUSES, "diagnostic_code": KNOWN_DIAGNOSTIC_CODES}


def _scrub_obj(value, secrets):
    """Scrub an opaque JSON value: every string, including object keys."""
    if isinstance(value, str):
        return _scrub(value, secrets)
    if isinstance(value, list):
        return [_scrub_obj(v, secrets) for v in value]
    if isinstance(value, dict):
        return {_scrub(k, secrets): _scrub_obj(v, secrets) for k, v in value.items()}
    return value


def _scrub_worker_result(result, secrets):
    """Scrub a worker result without corrupting its protocol fields.

    ``schema`` and ``provider`` are kept verbatim when they are strings, ``status`` and
    ``diagnostic_code`` only when they are recognised literals, and protocol keys are never
    rewritten, so a secret such as ``"status"`` or ``"native"`` cannot change how the
    supervisor classifies the load.  Everything else (unknown status / diagnostic text,
    load ids, tables, cursor, preflight, unknown keys) is scrubbed.
    """
    if not isinstance(result, dict):
        return _scrub_obj(result, secrets)
    clean = {}
    for key, value in result.items():
        if key in KNOWN_LITERALS and isinstance(value, str):
            scrubbed = value if value in KNOWN_LITERALS[key] else _scrub(value, secrets)
        elif key in RESULT_FIXED_FIELDS and isinstance(value, str):
            scrubbed = value
        else:
            scrubbed = _scrub_obj(value, secrets)
        clean[key if key in RESULT_PROTOCOL_KEYS else _scrub(key, secrets)] = scrubbed
    return clean


def _valid_module_name(name):
    """A dotted Python identifier: ASCII ``[A-Za-z_][A-Za-z0-9_]*`` segments, no keyword
    or dunder segments, no empty segments."""
    if not isinstance(name, str) or not name or len(name) > MAX_MODULE_NAME_CHARS or not name.isascii():
        return False
    for part in name.split("."):
        if not part or not (part[0].isalpha() or part[0] == "_"):
            return False
        if not all(c.isalnum() or c == "_" for c in part):
            return False
        if keyword.iskeyword(part) or (part.startswith("__") and part.endswith("__")):
            return False
    return True


def _parse_allowlist(text):
    """Parse a comma-separated allowlist.  Any invalid entry fails closed (empty list)."""
    if text is None:
        return tuple(DEFAULT_PRELOAD_ALLOWLIST)
    entries = [e for e in text.split(",") if e]
    if len(entries) > MAX_ALLOWLIST_ENTRIES or not all(_valid_module_name(e) for e in entries):
        return ()
    return tuple(entries)


def _module_allowed(name, allowlist):
    """An entry ending in ``_`` is a name prefix; any other entry admits that exact module
    and its submodules.  Mirrors ``is_preload_module_allowed`` in ``pool.rs``."""
    for entry in allowlist:
        if entry.endswith("_"):
            if name.startswith(entry):
                return True
        elif name == entry or name.startswith(entry + "."):
            return True
    return False


class BaselineRestoreError(Exception):
    """The worker could not return to its startup state and must not be reused."""


def _reject_duplicate_keys(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate JSON key")
        out[key] = value
    return out


def _reject_constant(name):
    raise ValueError("non-finite JSON constant %s" % name)


def _strict_loads(text):
    """``json.loads`` that refuses duplicate keys and ``NaN``/``Infinity``/``-Infinity``."""
    return json.loads(text, object_pairs_hook=_reject_duplicate_keys, parse_constant=_reject_constant)


def _last_json_object(text):
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = _strict_loads(line)
        except ValueError:
            continue
        if isinstance(payload, dict):
            return payload
    return None


def _read_result_file(path):
    """Read a ``dlt_source`` result file: owner-only, regular, never via a symlink."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        raise RuntimeError("dlt_source did not write its result file") from None
    except OSError as exc:
        raise RuntimeError("dlt_source result file must not be a symlink (%s)" % exc.strerror) from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise RuntimeError("dlt_source result file must be a regular file")
        if st.st_uid != os.getuid():
            raise RuntimeError("dlt_source result file must be owned by the worker user")
        if stat.S_IMODE(st.st_mode) & 0o077:
            raise RuntimeError("dlt_source result file must be 0600")
        if st.st_size > MAX_RESULT_FILE_BYTES:
            raise RuntimeError("dlt_source result file exceeds the size limit")
        chunks = []
        remaining = MAX_RESULT_FILE_BYTES + 1
        while remaining > 0:
            chunk = os.read(fd, min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        data = b"".join(chunks)
    finally:
        os.close(fd)
    if len(data) > MAX_RESULT_FILE_BYTES:
        raise RuntimeError("dlt_source result file exceeds the size limit")
    try:
        payload = _strict_loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise RuntimeError("dlt_source result file is not strict JSON") from None
    if not isinstance(payload, dict):
        raise RuntimeError("dlt_source result file must contain a JSON object")
    # SP1 dlt_source._validated_result: the schema is mandatory for dlt_source results.
    if "schema" not in payload:
        raise RuntimeError("dlt_source result file must declare schema %s" % RESULT_SCHEMA)
    if payload["schema"] != RESULT_SCHEMA:
        raise RuntimeError("dlt_source result file has an unsupported schema")
    return payload


def _exit_code(exc):
    code = exc.code
    if code is None:
        return 0
    if isinstance(code, int):
        return code
    sys.stderr.write("%s\n" % (code,))
    return 1


def _invoke_main(func, args):
    try:
        rc = func(list(args))
    except SystemExit as exc:
        return _exit_code(exc)
    return rc if isinstance(rc, int) else 0


def _run_archway_package(args):
    module = importlib.import_module("archway_runtime_cli")
    main = getattr(module, "main", None)
    if not callable(main):
        raise RuntimeError("archway_runtime_cli has no callable main()")
    sys.argv = ["archway_runtime_cli"] + list(args)
    return _invoke_main(main, args)


def _run_dlt_source(args, entrypoint):
    if not isinstance(entrypoint, dict):
        raise RuntimeError("dlt_source request requires runtime_config.entrypoint")
    mode = entrypoint.get("mode")
    if mode == "module":
        name = entrypoint.get("module")
        if not isinstance(name, str) or not name:
            raise RuntimeError("dlt_source module entrypoint requires a module name")
        module = importlib.import_module(name)
        main = getattr(module, "main", None)
        sys.argv = [name] + list(args)
        if callable(main):
            return _invoke_main(main, args)
        try:
            runpy.run_module(name, run_name="__main__", alter_sys=True)
        except SystemExit as exc:
            return _exit_code(exc)
        return 0
    if mode == "script":
        path = entrypoint.get("path")
        if not isinstance(path, str) or not os.path.isabs(path):
            raise RuntimeError("dlt_source script entrypoint requires an absolute path")
        if os.path.islink(path) or not os.path.isfile(path):
            raise RuntimeError("dlt_source script must be a regular file, not a symlink")
        sys.argv = [path] + list(args)
        try:
            runpy.run_path(path, run_name="__main__")
        except SystemExit as exc:
            return _exit_code(exc)
        return 0
    raise RuntimeError("dlt_source entrypoint mode must be module or script")


class Server:
    def __init__(self, rpc_in, rpc_out, preload_allowlist=None):
        self._in = rpc_in
        self._out = rpc_out
        self._baseline_env = dict(os.environ)
        self._baseline_argv = list(sys.argv)
        self._baseline_cwd = os.getcwd()
        if preload_allowlist is None:
            self._preload_allowlist = _parse_allowlist(os.environ.get(PRELOAD_ALLOWLIST_ENV))
        else:
            self._preload_allowlist = _parse_allowlist(",".join(preload_allowlist))
        self._corrupted = False

    def send(self, frame):
        line = json.dumps(frame, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
        self._out.write(line.encode("ascii") + b"\n")
        self._out.flush()

    def serve(self):
        while True:
            raw = self._in.readline(MAX_REQUEST_BYTES + 1)
            if not raw:
                return 0
            if len(raw) > MAX_REQUEST_BYTES or not raw.endswith(b"\n"):
                self.send(self._error_frame(0, "request line exceeds the size limit", 0.0))
                return 2
            started = time.monotonic()
            try:
                request = _strict_loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                self.send(self._error_frame(0, "request is not valid JSON", started))
                continue
            if not isinstance(request, dict):
                self.send(self._error_frame(0, "request must be a JSON object", started))
                continue
            request_id = request.get("id")
            if not isinstance(request_id, int) or isinstance(request_id, bool) or request_id < 0:
                request_id = 0
            if request.get("schema", RPC_SCHEMA) != RPC_SCHEMA:
                self.send(self._error_frame(request_id, "unsupported worker rpc schema", started))
                continue
            op = request.get("op")
            if op == "ping":
                self.send(self._frame(request_id, True, started))
            elif op == "shutdown":
                self.send(self._frame(request_id, True, started))
                return 0
            elif op in ("run", "probe"):
                frame = self._run_job(request_id, request, started)
                if self._corrupted:
                    self.send(self._error_frame(request_id, BASELINE_RESTORE_FAILED, started))
                    return 3
                self.send(frame)
            elif op == "preload":
                frame = self._preload(request_id, request, started)
                if self._corrupted:
                    self.send(self._error_frame(request_id, BASELINE_RESTORE_FAILED, started))
                    return 3
                self.send(frame)
            else:
                self.send(self._error_frame(request_id, "unsupported op", started))

    def _frame(self, request_id, ok, started, **extra):
        frame = {
            "id": request_id,
            "schema": RPC_SCHEMA,
            "ok": ok,
            "returncode": extra.pop("returncode", None),
            "result": extra.pop("result", None),
            "error": extra.pop("error", None),
            "wall_ms": int(max(0.0, time.monotonic() - started) * 1000) if started else 0,
            "rss_bytes": _rss_bytes(),
        }
        return frame

    def _error_frame(self, request_id, message, started):
        return self._frame(request_id, False, started, error=message)

    def _restore_baseline(self):
        """Return to the startup environment, argv and working directory.  Any failure
        marks the worker corrupted: it answers with a fatal error and exits."""
        try:
            os.environ.clear()
            os.environ.update(self._baseline_env)
            sys.argv = list(self._baseline_argv)
            os.chdir(self._baseline_cwd)
            if dict(os.environ) != self._baseline_env or os.getcwd() != self._baseline_cwd:
                raise BaselineRestoreError("baseline mismatch after restore")
        except BaseException:  # noqa: BLE001 - any failure means the process is unsafe
            self._corrupted = True

    def _preload(self, request_id, request, started):
        """Import validated modules into ``sys.modules`` ahead of the first job."""
        modules = request.get("modules")
        if not set(request) <= PRELOAD_REQUEST_KEYS:
            return self._error_frame(request_id, "preload request carries unexpected keys", started)
        if (
            not isinstance(modules, list)
            or len(modules) > MAX_PRELOAD_MODULES
            or not all(_valid_module_name(m) for m in modules)
        ):
            return self._error_frame(
                request_id,
                "preload modules must be at most %d dotted Python identifiers" % MAX_PRELOAD_MODULES,
                started,
            )
        if not all(_module_allowed(m, self._preload_allowlist) for m in modules):
            return self._error_frame(
                request_id, "preload module is not in the trusted preload allowlist", started
            )
        loaded, missing, failed = [], [], []
        saved_stdout, saved_stderr = sys.stdout, sys.stderr
        try:
            # Import-time chatter never reaches the frame stream or the caller.
            sys.stdout, sys.stderr = BoundedTail(), BoundedTail()
            for name in dict.fromkeys(modules):
                try:
                    importlib.import_module(name)
                    loaded.append(name)
                except ModuleNotFoundError as exc:
                    absent = exc.name and (name == exc.name or name.startswith(exc.name + "."))
                    (missing if absent else failed).append(name)
                except BaseException as exc:  # noqa: BLE001 - module code may raise anything
                    if isinstance(exc, KeyboardInterrupt):
                        raise
                    failed.append(name)
        finally:
            sys.stdout, sys.stderr = saved_stdout, saved_stderr
            self._restore_baseline()
        frame = self._frame(request_id, True, started)
        frame.update({"loaded": loaded, "missing": missing, "failed": failed})
        return frame

    def _run_job(self, request_id, request, started):
        env = request.get("env") or {}
        args = request.get("args") or []
        if not isinstance(env, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in env.items()
        ):
            return self._error_frame(request_id, "request env must map strings to strings", started)
        if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
            return self._error_frame(request_id, "request args must be a list of strings", started)
        secrets = set()
        for key, value in env.items():
            if key not in NON_SECRET_ENV:
                secrets |= _secret_variants(value)
        kind = request.get("kind") or "archway_package"
        runtime_config = request.get("runtime_config") or {}
        if not isinstance(runtime_config, dict):
            return self._error_frame(request_id, "runtime_config must be an object", started)

        captured_out = BoundedTail()
        captured_err = BoundedTail()
        saved_stdout, saved_stderr = sys.stdout, sys.stderr
        returncode = None
        error = None
        result = None
        try:
            os.environ.update(env)
            sys.stdout, sys.stderr = captured_out, captured_err
            try:
                if kind == "archway_package":
                    returncode = _run_archway_package(args)
                elif kind == "dlt_source":
                    returncode = _run_dlt_source(args, runtime_config.get("entrypoint"))
                else:
                    raise RuntimeError("unsupported connector kind")
            except BaseException as exc:  # noqa: BLE001 - connector code may raise anything
                if isinstance(exc, KeyboardInterrupt):
                    raise
                returncode = 1 if returncode is None else returncode
                error = "%s: %s" % (type(exc).__name__, exc)
        finally:
            sys.stdout, sys.stderr = saved_stdout, saved_stderr
            self._restore_baseline()

        if error is None:
            try:
                if kind == "dlt_source":
                    result_path = runtime_config.get("result_path")
                    if result_path and returncode == 0:
                        result = _read_result_file(result_path)
                else:
                    result = _last_json_object(captured_out.getvalue())
            except RuntimeError as exc:
                error = str(exc)
                if returncode == 0:
                    returncode = 1
        if error is None and returncode != 0:
            tail = captured_err.getvalue()[-MAX_ERROR_CHARS:].strip()
            error = "worker exited with code %s%s" % (returncode, (": " + tail) if tail else "")
        if error is not None:
            error = _scrub(error, secrets)[-MAX_ERROR_CHARS:]
        if result is not None:
            try:
                # Round-trip strictly first (finite numbers only), then redact the parsed
                # object field by field so protocol keys and fixed values survive.
                result = _scrub_worker_result(_strict_loads(json.dumps(result, allow_nan=False)), secrets)
            except ValueError:
                result = None
        return self._frame(
            request_id,
            error is None and returncode == 0,
            started,
            returncode=returncode,
            result=result,
            error=error,
        )


def main():
    rpc_out = os.fdopen(os.dup(1), "wb", buffering=0)
    os.dup2(2, 1)
    sys.stdout = sys.stderr
    rpc_in = sys.stdin.buffer
    return Server(rpc_in, rpc_out).serve()


if __name__ == "__main__":
    sys.exit(main())
