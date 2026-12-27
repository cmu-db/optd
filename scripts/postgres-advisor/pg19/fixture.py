"""Build the pinned PostgreSQL and run a fresh, socket-only fixture."""

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import stat
import subprocess
import tempfile
import time
from typing import Optional

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
SOURCE = Path.home() / ".cache/optd/postgres-19.0"
SOURCE_RECORD = "optd-fixture-source.json"
REVISION = "5c839a2a08b9b87a349be97371fac6c5a2873b10"
PORT = 5432  # This is only the filename suffix in the private socket directory.
ROLE = "optd_fixture"
DEFAULT_SCRATCH = Path('/tmp')


@dataclass
class Lifecycle:
    """Monotonic durations in seconds. None means the phase did not complete."""

    startup_seconds: Optional[float] = None
    shutdown_seconds: Optional[float] = None


def local_only():
    if {"CI", "CONTINUOUS_INTEGRATION", "GITHUB_ACTIONS", "GITLAB_CI",
        "BUILD_BUILDID", "JENKINS_URL", "BUILDKITE", "CIRCLECI", "TF_BUILD"} & os.environ.keys():
        raise ValueError("the PG19 fixture must not run in CI")
    inherited = sorted(name for name in os.environ if name.startswith("PG"))
    if inherited:
        raise ValueError(f"unset inherited PostgreSQL settings: {', '.join(inherited)}")
    if os.geteuid() == 0:
        raise ValueError("run the PG19 fixture as an unprivileged user")


def run(*args, cwd=None, sql=None, capture=False, stderr=None, timeout=None):
    return subprocess.run(
        args, cwd=cwd, input=sql, check=True, text=True,
        stdout=subprocess.PIPE if capture else None, stderr=stderr, timeout=timeout,
    ).stdout


def external_path(path):
    if path.is_symlink():
        raise ValueError(f"fixture destination must not be a symlink: {path}")
    path = path.resolve()
    if path.is_relative_to(REPO) or path.is_relative_to(SOURCE.resolve()):
        raise ValueError("fixture paths must be outside the repository and reference clone")
    return path


def build_source(prefix):
    """Read the canonical source checkout recorded by this fixture's build."""
    record = prefix / SOURCE_RECORD
    if record.is_symlink() or not record.is_file():
        raise ValueError(f"expected a fixture build source record at {record}; rebuild the fixture")
    value = json.loads(record.read_text())
    if not isinstance(value, str):
        raise ValueError(f"expected a source checkout path in {record}")
    source = Path(value)
    if not source.is_absolute() or source != source.resolve(strict=True) or not source.is_dir():
        raise ValueError(f"expected an existing canonical source checkout in {record}")
    return source


def require_version(bindir):
    for name in ("postgres", "initdb", "pg_isready", "psql"):
        expected = f"{name} (PostgreSQL) 19.0"
        if run(bindir / name, "--version", capture=True, timeout=10).strip() != expected:
            raise ValueError(f"expected {expected} in {bindir}")


def build(source, work):
    local_only()
    source = source.resolve(strict=True)
    work = external_path(work)
    if work.is_relative_to(source):
        raise ValueError("use a build directory outside the reference clone")

    def git(*args):
        return run("git", "--no-optional-locks", "-C", source, *args, capture=True).strip()

    if git("rev-parse", "HEAD") != REVISION or git("rev-parse", "REL_19_0^{commit}") != REVISION:
        raise ValueError(f"expected PostgreSQL REL_19_0 at {REVISION}")
    if git("status", "--porcelain"):
        raise ValueError("the pinned PostgreSQL checkout must be clean")

    work.mkdir(mode=0o700)
    builddir = work / "build"
    builddir.mkdir()
    prefix = work / "install"
    commands = [(source / "configure", f"--prefix={prefix}", "--without-icu",
                 "--without-readline", "--without-zlib"),
                ("make", "-j8"), ("make", "-j8", "install")]
    for module in ("pg_plan_advice", "pg_stash_advice"):
        commands.extend([("make", "-j8", "-C", f"contrib/{module}"),
                         ("make", "-j8", "-C", f"contrib/{module}", "install")])
    for command in commands:
        print(f"[{builddir}] {shlex.join(map(str, command))}", flush=True)
        run(*command, cwd=builddir)
    require_version(prefix / "bin")
    with (prefix / SOURCE_RECORD).open("x") as record:
        json.dump(str(source), record)
    print(f"PostgreSQL {REVISION} installed at {prefix}")


def wait_until_ready(server, bindir, connection, log):
    deadline = time.monotonic() + 30
    while server.poll() is None and time.monotonic() < deadline:
        probe = subprocess.run(
            [bindir / "pg_isready", *connection, "--timeout=1", "--quiet"],
            check=False, timeout=2,
        )
        if probe.returncode == 0:
            return
        time.sleep(0.1)
    raise RuntimeError(f"PostgreSQL did not start:\n{log.read_text()}")


def stop(server):
    status = server.poll()
    if status is not None:
        raise RuntimeError(f"postmaster exited before shutdown with status {status}")
    server.send_signal(signal.SIGINT)  # PostgreSQL fast shutdown.
    try:
        status = server.wait(timeout=30)
    except subprocess.TimeoutExpired:
        server.send_signal(signal.SIGQUIT)  # PostgreSQL immediate shutdown.
        server.wait(timeout=10)
        raise RuntimeError("postmaster did not complete fast shutdown") from None
    # PG19 reaps its children across sessions before successful shutdown,
    # except for the logging collector, which this fixture disables.
    if status != 0:
        raise RuntimeError(f"postmaster exited during shutdown with status {status}")


@contextmanager
def cluster(prefix, *, lifecycle=None, client_timeout=None, scratch_dir=None, data_parent=None):
    """Yield a function that runs trusted local SQL in a new fixture session.

    The function takes SQL text and returns unaligned psql records. Do not pass
    advisor-submitted SQL or retain the function after the cluster closes.
    Pass stderr=stream to the function to retain psql notices and errors.
    client_timeout bounds each psql call in seconds, including the identity check.
    Override it per call with timeout=. Use raw=True to preserve exact bytes.
    Set scratch_dir to a local directory with a short path for the private Unix
    socket. Set data_parent to place PGDATA on a separate volume.
    On expiry subprocess.run kills and reaps
    only the spawned client. Leave the cluster context to stop its server.
    Pass a Lifecycle to record startup through readiness and shutdown through
    process and scratch-directory cleanup, excluding initdb and workload time.
    """
    local_only()
    scratch = DEFAULT_SCRATCH.resolve(strict=True) if scratch_dir is None else scratch_dir
    scratch = external_path(scratch)
    if ',' in str(scratch):
        raise ValueError('scratch path must not contain a comma (PostgreSQL socket list separator)')
    bindir = prefix.resolve(strict=True) / "bin"
    require_version(bindir)
    data_parent = external_path(data_parent) if data_parent is not None else None
    root = Path(tempfile.mkdtemp(prefix="optd-pg19-", dir=scratch)).resolve()
    paths = [root]
    server = None
    try:
        if data_parent is not None:
            paths.append(Path(tempfile.mkdtemp(prefix="optd-pg19-data-", dir=data_parent)))
        data = paths[-1] / "data"
        sock = root / "socket"
        sock.mkdir(mode=0o700)
        run(bindir / "initdb", "-D", data, "--username", ROLE, "--no-locale",
            "--encoding=UTF8", "--auth-local=trust", "--auth-host=reject",
            "--no-sync", capture=True, timeout=60)
        connection = ("--host", str(sock), "--port", str(PORT), "--username", ROLE,
                      "--dbname", "postgres")

        def psql(sql, *, stderr=None, timeout=client_timeout, raw=False):
            local_only()
            if server.poll() is not None:
                raise ValueError("the PostgreSQL fixture has closed")
            command = (bindir / "psql", *connection, "--no-psqlrc", "--no-password",
                       "--quiet", "--no-align", "--tuples-only", "--set=ON_ERROR_STOP=1",
                       "--record-separator-zero", "--file=-")
            if raw:
                output = subprocess.run(command, input=sql.encode(), stdout=subprocess.PIPE,
                                        stderr=stderr, check=True, timeout=timeout).stdout
                return output.removesuffix(b"\0").split(b"\0") if output else []
            output = run(*command, sql=sql, capture=True, stderr=stderr, timeout=timeout)
            return output.removesuffix("\0").split("\0") if output else []

        log = root / "postgres.log"
        startup = time.monotonic()
        with log.open("w") as stream:
            server = subprocess.Popen(
                [bindir / "postgres", "-D", data, "-p", str(PORT), "-k", sock,
                 "-c", "listen_addresses=", "-c", "unix_socket_permissions=0700",
                 "-c", "logging_collector=off",
                 "-c", "shared_preload_libraries=", "-c", "session_preload_libraries=",
                 "-c", "local_preload_libraries="],
                stdout=stream, stderr=subprocess.STDOUT, start_new_session=True,
            )
        wait_until_ready(server, bindir, connection, log)
        identity = psql("""
            SHOW server_version_num;
            SHOW data_directory;
            SHOW listen_addresses;
            SELECT inet_server_addr() IS NULL;
        """)
        if identity != ["190000", str(data), "", "t"]:
            raise ValueError("expected PostgreSQL 19.0 over the fixture's Unix socket")
        socket_mode = (sock / f".s.PGSQL.{PORT}").stat().st_mode
        if not stat.S_ISSOCK(socket_mode) or stat.S_IMODE(socket_mode) != 0o700:
            raise ValueError("expected a private PostgreSQL Unix socket with mode 0700")
        if lifecycle is not None:
            lifecycle.startup_seconds = time.monotonic() - startup
        yield psql
    finally:
        shutdown = time.monotonic()
        if server is not None:
            try:
                stop(server)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                retained = ', '.join(map(str, paths))
                raise RuntimeError(f"could not verify PostgreSQL shutdown; kept {retained}: {error}") from error
        with ExitStack() as cleanup:
            for path in paths:
                cleanup.callback(shutil.rmtree, path)
        for path in paths:
            if path.exists():
                raise RuntimeError(f"PostgreSQL scratch directory survived cleanup: {path}")
        if lifecycle is not None and server is not None:
            lifecycle.shutdown_seconds = time.monotonic() - shutdown


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["build"])
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    try:
        build(args.source, args.work)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
