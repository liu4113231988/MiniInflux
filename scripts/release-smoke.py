#!/usr/bin/env python3
"""Run the packaged native executables, not the framework-dependent test build."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

p = argparse.ArgumentParser()
p.add_argument("server", type=Path)
p.add_argument("cli", type=Path)
p.add_argument("version")
args = p.parse_args()
server = args.server.resolve()
cli = args.cli.resolve()
with tempfile.TemporaryDirectory() as temp:
    # Windows TEMP can use an 8.3 alias; assert against the resolved directory.
    root = Path(temp).resolve(strict=True)
    for directory in ("data", "web-admin", "wwwroot"):
        assert not (server.parent / directory).exists(), f"unexpected published directory: {directory}"
    standalone = root / "standalone"
    standalone.mkdir()
    server = Path(shutil.copy2(server, standalone / server.name))
    with socket.socket() as bind:
        bind.bind(("127.0.0.1", 0))
        port = bind.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    env = {
        **os.environ,
        "DOTNET_ENVIRONMENT": "Development",
        "MINI_INFLUX_DATA": str(root / "data"),
        "Http__BindAddress": f"127.0.0.1:{port}",
        "Storage__MinFreeDiskBytes": "0",
        "Wal__SyncOnWrite": "true",
    }
    @contextmanager
    def start_server(data_path, log_path):
        settings = {**env, "MINI_INFLUX_DATA": str(data_path)}
        with log_path.open("wb") as out, subprocess.Popen(
            [str(server)], cwd=root, env=settings, stdout=out, stderr=subprocess.STDOUT
        ) as process:
            try:
                for _ in range(60):
                    if process.poll() is not None:
                        raise RuntimeError(f"server exited with {process.returncode}")
                    try:
                        with urlopen(url + "/health", timeout=2) as response:
                            assert json.load(response)["Status"] == "pass"
                        break
                    except (URLError, TimeoutError):
                        time.sleep(.25)
                else:
                    raise RuntimeError("server did not become healthy")
                yield
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()

    params = urlencode(dict(db="smoke", epoch="ns", q="SELECT value FROM pump GROUP BY *"))
    log = root / "server.log"
    restart_log = root / "restart.log"
    try:
        with start_server(root / "data", log):
            with urlopen(url + "/ping", timeout=10) as response:
                assert response.status == 204
                assert response.headers["X-Influxdb-Version"] == args.version + ".0", response.headers
            with urlopen(url + "/admin", timeout=10) as response:
                assert response.headers.get_content_type() == "text/html"
                assets = re.findall(r'(?:src|href)="(/admin/assets/[^"]+)"', response.read().decode("utf-8"))
            for extension, content_type in ((".js", "text/javascript"), (".css", "text/css")):
                asset = next(path for path in assets if path.endswith(extension))
                with urlopen(url + asset, timeout=10) as response:
                    assert response.headers.get_content_type() == content_type
                    assert response.read(), asset
            subprocess.run([str(server), "--healthcheck"], cwd=root, env=env, check=True, timeout=15)
            request = Request(url + "/write?db=smoke&precision=ns",
                              data=b"pump,host=a value=9007199254740993i 1764762000000000123")
            with urlopen(request, timeout=10) as response:
                assert response.status == 204
            with urlopen(url + "/query?" + params, timeout=10) as response:
                result = json.load(response)["results"][0]
                assert result["series"][0]["values"] == [[1764762000000000123, 9007199254740993]], result
        help_result = subprocess.run([str(cli), "--help"], capture_output=True, text=True, check=True, timeout=15)
        assert "influxdb-portable" in help_result.stdout, help_result
        subprocess.run([str(cli), "validate", "data-dir", "--data", str(root / "data")],
                       cwd=root, check=True, timeout=15)
        repack_help = subprocess.run([str(cli), "repack", "--help"], cwd=root,
                                     capture_output=True, text=True, check=True, timeout=15)
        assert all(flag in repack_help.stdout for flag in ("--output", "--reencode", "--high-compression")), repack_help
        missing = root / "missing-parent" / "data"
        wrong_path = subprocess.run([str(cli), "repack", "--data", str(missing),
                                     "--output", str(root / "repacked")],
                                    cwd=root, capture_output=True, text=True, timeout=15)
        assert wrong_path.returncode == 2, wrong_path
        assert os.path.normcase(f"--data directory not found: '{missing}'") in os.path.normcase(wrong_path.stderr), wrong_path
        assert not missing.parent.exists()

        manifest = root / "data" / "meta" / "manifest.json"
        backup_bytes = manifest.with_suffix(".json.bak").read_bytes()
        manifest.unlink()
        repack = subprocess.run([str(cli), "repack", "--data", str(root / "data"),
                                 "--output", str(root / "repacked"), "--db", "smoke",
                                 "--target-mib", "256", "--reencode", "--high-compression", "--format", "json"],
                                cwd=root, capture_output=True, text=True, check=True, timeout=30)
        repack_report = json.loads(repack.stdout)
        assert repack_report["Reencode"] is True and repack_report["HighCompression"] is True, repack
        assert not manifest.exists()
        assert manifest.with_suffix(".json.bak").read_bytes() == backup_bytes
        assert (root / "repacked" / "meta" / "manifest.json").is_file()
        subprocess.run([str(cli), "validate", "data-dir", "--data", str(root / "repacked")],
                       cwd=root, check=True, timeout=15)

        with start_server(root / "repacked", restart_log):
            with urlopen(url + "/query?" + params, timeout=10) as response:
                result = json.load(response)["results"][0]
                assert result["series"][0]["values"] == [[1764762000000000123, 9007199254740993]], result
        recovered = restart_log.read_text(encoding="utf-8", errors="replace")
        assert re.search(r"Storage recovered: WAL 0 records .* segments 1 \(1 footer, 0 corrupt\)", recovered), recovered

    except Exception:
        for log_file in (log, restart_log):
            if log_file.exists():
                print(log_file.read_text(encoding="utf-8", errors="replace"))
        raise
print(f"Packaged server and CLI {args.version} passed smoke tests")
