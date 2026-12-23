from contextlib import nullcontext
import os
from pathlib import Path
import shlex
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from checks import check
from fixture import HERE, PORT, REPO, REVISION, SOURCE, Lifecycle, build, cluster, external_path, local_only, require_version


class FixtureTest(unittest.TestCase):
    def test_refuse_inherited_settings_and_ci(self):
        for key in ("PGHOST", "PGHOSTADDR", "PGSERVICE", "PGPASSFILE", "PGOPTIONS",
                    "PGDATA", "CI", "GITHUB_ACTIONS"):
            with self.subTest(key=key), patch.dict(os.environ, {key: ""}, clear=True):
                with self.assertRaisesRegex(ValueError, "inherited PostgreSQL settings|not run in CI"):
                    local_only()

    def test_refuse_root(self):
        with patch.dict(os.environ, clear=True), patch("fixture.os.geteuid", return_value=0):
            with self.assertRaisesRegex(ValueError, "unprivileged user"):
                local_only()

    def test_refuse_repo_and_source_paths_even_through_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            link = Path(tmp) / "link"
            for target in (REPO, SOURCE):
                with self.subTest(target=target):
                    link.symlink_to(target)
                    with self.assertRaisesRegex(ValueError, "outside the repository"):
                        external_path(link / "work")
                    link.unlink()

    def test_default_tmp_alias_resolves_but_explicit_alias_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            alias = root / 'tmp-alias'
            alias.symlink_to(root, target_is_directory=True)
            with patch.dict(os.environ, clear=True), patch('fixture.require_version'), \
                 patch('fixture.DEFAULT_SCRATCH', alias), patch('fixture.tempfile.mkdtemp') as mkdtemp:
                mkdtemp.side_effect = RuntimeError('reached scratch creation')
                with self.assertRaisesRegex(RuntimeError, 'reached scratch creation'):
                    with cluster(root):
                        self.fail('fixture started')
                self.assertEqual(mkdtemp.call_args.kwargs['dir'], root.resolve())
                mkdtemp.reset_mock()
                with self.assertRaisesRegex(ValueError, 'must not be a symlink'):
                    with cluster(root, scratch_dir=alias):
                        self.fail('fixture started')
                mkdtemp.assert_not_called()

    def test_refuse_comma_in_socket_path_before_creating_scratch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scratch = root / 'not,one,socket'
            scratch.mkdir()
            with patch.dict(os.environ, clear=True), patch('fixture.require_version') as version, \
                 patch('fixture.tempfile.mkdtemp') as mkdtemp:
                with self.assertRaisesRegex(ValueError, 'must not contain a comma'):
                    with cluster(root, scratch_dir=scratch):
                        self.fail('fixture started')
                version.assert_not_called()
                mkdtemp.assert_not_called()

    def test_cli_rejects_external_host_and_data_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            for flag, value in (("--host", "192.0.2.1"), ("--data", tmp)):
                with self.subTest(flag=flag):
                    result = subprocess.run(
                        [sys.executable, "-B", HERE / "checks.py", "--prefix", tmp,
                         "--output", output, flag, value],
                        capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("unrecognized arguments", result.stderr)
                    self.assertFalse(output.exists())

    def test_refuse_existing_output_and_preserve_contents(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            root = Path(tmp)
            marker = root / "PG_VERSION"
            marker.write_text("17\n")
            with patch("checks.build_source", return_value=SOURCE), self.assertRaises(FileExistsError):
                check(root / "unused-prefix", root, samples=0)
            self.assertEqual(marker.read_text(), "17\n")

    def test_refuse_dangling_output_symlink(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            root = Path(tmp)
            link, target = root / "output", root / "missing"
            link.symlink_to(target)
            with self.assertRaisesRegex(ValueError, "must not be a symlink"):
                check(root / "unused-prefix", link, samples=0)
            self.assertTrue(link.is_symlink())
            self.assertFalse(target.exists())

    def test_check_protects_build_source_before_writing_output(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            root = Path(tmp)
            source, alias = root / "alternate-checkout", root / "alias"
            source.mkdir()
            alias.symlink_to(source)
            work = root / "toolchain"

            def build_command(*args, **kwargs):
                if args[0] == "git":
                    return REVISION if args[4] == "rev-parse" else ""
                (work / "install").mkdir(exist_ok=True)

            with patch("fixture.run", side_effect=build_command), patch("fixture.require_version"):
                build(alias, work)
            for destination in (source / "capture", alias / "capture-alias"):
                with self.subTest(destination=destination), patch(
                    "checks.cluster", side_effect=AssertionError("reached cluster instead of rejecting output")
                ) as start:
                    with self.assertRaisesRegex(ValueError, "outside the.*reference clone"):
                        check(work / "install", destination, samples=0)
                    start.assert_not_called()
                    self.assertFalse(destination.exists())

    def test_missing_source_record_refuses_output(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            root = Path(tmp)
            output = root / "capture"
            with self.assertRaisesRegex(ValueError, "expected a fixture build source record"):
                check(root, output, samples=0)
            self.assertFalse(output.exists())

    def test_reject_pg17_in_each_binary(self):
        binaries = ("postgres", "initdb", "pg_isready", "psql")
        with tempfile.TemporaryDirectory() as tmp:
            bindir = Path(tmp)
            for old in binaries:
                with self.subTest(old=old):
                    for name in binaries:
                        version = "17.9" if name == old else "19.0"
                        self.executable(bindir / name, f"echo '{name} (PostgreSQL) {version}'")
                    with self.assertRaisesRegex(ValueError, f"expected {old} .* 19.0"):
                        require_version(bindir)

    def test_failed_readiness_stops_only_owned_process_and_cleans_owned_directory(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            prefix = Path(tmp)
            self.fake_install(prefix)
            marker = prefix / "keep"
            marker.write_text("unrelated")
            started = []
            lifecycle = Lifecycle()

            def fail_after_spawn(process, _bindir, _connection, log):
                self.wait_for_signal_handler(process, log.parent)
                self.assertEqual(log.parent.stat().st_mode & 0o777, 0o700)
                self.assertEqual((log.parent / "socket").stat().st_mode & 0o777, 0o700)
                self.assertTrue((log.parent / "data").is_dir())
                started.append((process, log.parent))
                raise RuntimeError("injected readiness failure")

            with patch("fixture.wait_until_ready", side_effect=fail_after_spawn):
                with self.assertRaisesRegex(RuntimeError, "injected readiness failure"):
                    with cluster(prefix, lifecycle=lifecycle):
                        self.fail("failed start yielded a SQL runner")
            self.assert_cleanup(started)
            self.assertIsNone(lifecycle.startup_seconds)
            self.assertGreater(lifecycle.shutdown_seconds, 0)
            self.assertEqual(marker.read_text(), "unrelated")

    def test_killed_postmaster_keeps_scratch_when_separate_session_can_survive(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            prefix = Path(tmp)
            self.fake_install(prefix)
            lifecycle = Lifecycle()
            scratch = prefix / "scratch"
            scratch.mkdir()
            sibling = subprocess.Popen(["/bin/sleep", "30"], start_new_session=True)

            def kill_postmaster(server, _bindir, _connection, _log):
                self.assertEqual(os.getsid(sibling.pid), sibling.pid)
                self.assertNotEqual(os.getsid(server.pid), os.getsid(sibling.pid))
                server.kill()
                server.wait(timeout=5)
                raise RuntimeError("injected postmaster death")

            try:
                with patch("fixture.tempfile.mkdtemp", return_value=str(scratch)), \
                        patch("fixture.wait_until_ready", side_effect=kill_postmaster):
                    with self.assertRaisesRegex(RuntimeError, "could not verify.*kept"):
                        with cluster(prefix, lifecycle=lifecycle):
                            self.fail("killed postmaster yielded a SQL runner")
                self.assertTrue((scratch / "data").is_dir())
                self.assertIsNone(lifecycle.shutdown_seconds)
                self.assertIsNone(sibling.poll())
            finally:
                sibling.terminate()
                sibling.wait(timeout=5)

    def test_cleanup_on_return_and_on_error_after_readiness(self):
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as tmp:
                prefix = Path(tmp)
                self.fake_install(prefix)
                started = []
                lifecycle = Lifecycle()

                def ready(process, bindir, _connection, log):
                    root = log.parent
                    self.wait_for_signal_handler(process, root)
                    started.append((process, root))
                    sock = root / "socket" / f".s.PGSQL.{PORT}"
                    with socket.socket(socket.AF_UNIX) as stream:
                        stream.bind(str(sock))
                    sock.chmod(0o700)
                    self.executable(bindir / "psql", f"printf '190000\\000%s\\000\\000t\\000' '{root / 'data'}'")

                outcome = self.assertRaisesRegex(RuntimeError, "workload failure") if fail else nullcontext()
                with patch.dict(os.environ, clear=True), patch("fixture.wait_until_ready", side_effect=ready):
                    with outcome, cluster(prefix, lifecycle=lifecycle) as psql:
                        self.assertGreater(lifecycle.startup_seconds, 0)
                        if fail:
                            raise RuntimeError("workload failure")
                        pid = prefix / 'client.pid'
                        self.executable(prefix / 'bin/psql', f'echo $$ > "{pid}"; exec sleep 30')
                        with self.assertRaises(subprocess.TimeoutExpired):
                            psql('SELECT 1;', timeout=0.5)
                        with self.assertRaises(ProcessLookupError):
                            os.kill(int(pid.read_text()), 0)
                        self.assertIsNone(started[0][0].poll())
                    with self.assertRaisesRegex(ValueError, "fixture has closed"):
                        psql("SELECT 1;")
                self.assert_cleanup(started)
                self.assertGreater(lifecycle.shutdown_seconds, 0)

    def test_split_data_root_keeps_raw_records_and_cleans_both_roots(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, clear=True):
            prefix = Path(tmp)
            self.fake_install(prefix)
            sockets, volume = prefix / 'short', prefix / 'data'
            sockets.mkdir()
            volume.mkdir()
            roots = []

            def ready(process, bindir, _connection, log):
                data = Path(process.args[2])
                self.wait_for_signal_handler(process, data.parent)
                self.assertEqual(data.parent.parent, volume)
                self.assertEqual(log.parent.parent, sockets)
                roots.extend([log.parent, data.parent])
                sock = log.parent / 'socket' / f'.s.PGSQL.{PORT}'
                with socket.socket(socket.AF_UNIX) as stream:
                    stream.bind(str(sock))
                sock.chmod(0o700)
                self.executable(bindir / 'psql', f"printf '190000\\000%s\\000\\000t\\000' '{data}'")

            with patch('fixture.wait_until_ready', side_effect=ready):
                with cluster(prefix, client_timeout=5, scratch_dir=sockets, data_parent=volume) as psql:
                    self.executable(prefix / 'bin/psql', "printf 'one\\r\\ntwo\\000\\000'")
                    self.assertEqual(psql('SELECT 1;', raw=True), [b'one\r\ntwo', b''])
                    self.assertEqual(psql('SELECT 1;'), ['one\ntwo', ''])
            self.assertEqual([path.exists() for path in roots], [False, False])

    def assert_cleanup(self, started):
        [(process, scratch)] = started
        self.assertIsNotNone(process.poll())
        with self.assertRaises(ProcessLookupError):
            os.killpg(process.pid, 0)
        self.assertFalse(scratch.exists())

    def fake_install(self, prefix):
        bindir = prefix / "bin"
        bindir.mkdir()
        for name in ("psql", "pg_isready"):
            self.executable(bindir / name, f"echo '{name} (PostgreSQL) 19.0'")
        self.executable(bindir / "initdb", """
            if [ "$1" = --version ]; then echo 'initdb (PostgreSQL) 19.0'; exit; fi
            mkdir "$2"
        """)
        self.executable(bindir / "postgres", f"""
            if [ "$1" = --version ]; then echo 'postgres (PostgreSQL) 19.0'; exit; fi
            exec {shlex.quote(sys.executable)} -B -c '
import pathlib, signal, sys
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
pathlib.Path(sys.argv[1], "fake-ready").touch()
signal.pause()
' "$2"
        """)

    def wait_for_signal_handler(self, process, root):
        deadline = time.monotonic() + 5
        while not (root / "data" / "fake-ready").exists():
            self.assertIsNone(process.poll())
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)

    @staticmethod
    def executable(path, body):
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o700)


if __name__ == "__main__":
    unittest.main()
