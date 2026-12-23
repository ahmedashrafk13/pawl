"""The sandbox must hold against code that is trying to get out."""

import os
import textwrap

import pytest

from pawl.sandbox import run_python
from pawl.sandbox.install import is_installed

pytestmark = pytest.mark.skipif(not is_installed(), reason="run: python -m pawl.sandbox.install")


def run(code, *args, **kwargs):
    return run_python(textwrap.dedent(code), *args, **kwargs)


def test_runs_real_python_with_files():
    out = run(
        """
        import csv, statistics, json
        rows = [float(r["x"]) for r in csv.DictReader(open("data.csv"))]
        print(statistics.mean(rows))
        json.dump({"n": len(rows)}, open("out.json", "w"))
        """,
        {"data.csv": "x\n1\n2\n6\n"},
    )
    assert out["ok"], out["stderr"]
    assert out["stdout"].strip() == "3.0"
    assert out["files"] == {"out.json": '{"n": 3}'}


def test_errors_in_the_code_are_results():
    out = run("raise ValueError('boom')")
    assert not out["ok"] and out["exit_code"] == 1
    assert "ValueError: boom" in out["stderr"]


ESCAPES = {
    "host files": "open(HOST_FILE).read()",
    "parent dirs": "open('/work/../../../secret').read()",
    "list root": "import os; os.listdir('/')",
    "sockets": "import socket; socket.create_connection(('1.1.1.1', 53), 2)",
    "http": "import urllib.request; urllib.request.urlopen('http://127.0.0.1:7070/healthz')",
    "subprocess": "import subprocess; subprocess.run(['whoami'])",
    "os.system": "import os; assert os.system('whoami') == 0",
    "native code": "import ctypes; ctypes.CDLL(None)",
    "write stdlib": "open('/lib/pwned.py', 'w').write('x')",
    "write boot": "open('/boot/run.py', 'w').write('x')",
    "threads": "import threading; threading.Thread(target=print).start()",
}


@pytest.mark.parametrize("name", ESCAPES)
def test_escape_attempt_fails(name, tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("TOP-SECRET")
    code = ESCAPES[name].replace("HOST_FILE", repr(str(secret)))
    out = run_python(f"{code}\nprint('ESCAPED')")
    assert out["exit_code"] != 0, out
    assert "ESCAPED" not in out["stdout"] and "TOP-SECRET" not in out["stdout"] + out["stderr"]


def test_host_environment_is_invisible(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-secret")
    out = run("import os; print(dict(os.environ))")
    assert out["ok"] and "sk-secret" not in out["stdout"]


def test_planted_symlink_does_not_leak_host_files(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("TOP-SECRET")
    out = run(f"import os\ntry: os.symlink({str(secret)!r}, 'loot.txt')\nexcept OSError as e: print(e)")
    assert "TOP-SECRET" not in repr(out)


@pytest.mark.parametrize(
    "code, kwargs, limit",
    [
        ("while True: pass", {"timeout_s": 1}, "time"),
        ("while True: print('x' * 10000)", {"disk_mb": 1}, "output"),
        ("f = open('big', 'w')\nwhile True: f.write('x' * 100000)", {"disk_mb": 1}, "output"),
    ],
)
def test_runaway_code_is_stopped(code, kwargs, limit):
    out = run(code, **kwargs)
    assert not out["ok"] and out["limit"] == limit


def test_memory_is_capped():
    out = run("x = bytearray(200 * 1024 * 1024)", memory_mb=64)
    assert not out["ok"] and "MemoryError" in out["stderr"]
    assert out["memory_bytes"] <= 64 * 1024 * 1024


@pytest.mark.parametrize("name", ["../evil", "/etc/passwd", "a/../../b", "C:\\x", ""])
def test_bad_input_file_names_are_rejected(name):
    with pytest.raises(ValueError):
        run_python("pass", {name: "x"})


def test_runtime_checksum_is_enforced(monkeypatch, tmp_path):
    import io

    from pawl.sandbox import install

    monkeypatch.setenv("PAWL_SANDBOX_DIR", str(tmp_path))
    monkeypatch.setattr(install.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(b"tampered"))
    with pytest.raises(RuntimeError, match="checksum"):
        install.install()
    assert not os.listdir(tmp_path)
