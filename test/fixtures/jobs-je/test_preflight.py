from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from identity_guard import EXPECTATION_PATH, IdentityRefused, dispatch_after_admission, read_expectation

import preflight


_AUDIT_HARNESS = r'''import contextlib, dataclasses, hashlib, importlib.machinery, importlib.util, io, json, os, pathlib, re, runpy, stat, sys, sysconfig, typing, uuid
import __future__, encodings.ascii
root, mode = sys.argv[1:3]
root = os.path.realpath(root)
sensitive = {
    os.path.realpath('/etc/trowel-fixture/expectation.json'): 'expectation',
    os.path.realpath('/run/trowel-fixture/identity.json'): 'marker',
    os.path.realpath('/etc/machine-id'): 'machine_id',
    os.path.realpath('/proc/sys/kernel/random/boot_id'): 'boot_id',
}
stdlib_names = {'__future__', 'dataclasses', 'hashlib', 'importlib', 'io', 'json', 'os', 'pathlib', 're', 'runpy', 'stat', 'sys', 'sysconfig', 'typing', 'uuid', 'encodings', 'abc', 'ast', 'collections', 'copy', 'enum', 'fnmatch', 'functools', 'genericpath', 'keyword', 'linecache', 'operator', 'posixpath', 'reprlib', 'sre_compile', 'sre_constants', 'sre_parse', 'token', 'tokenize', 'types', 'warnings', 'weakref', 'contextlib', 'inspect', 'annotationlib', 'pkgutil', 'traceback', 'textwrap', 'codecs'}
stdlib_names.update({'encodings.ascii', '_collections_abc', '_functools', '_operator', '_sre', '_stat', '_weakrefset', 'atexit', 'builtins', 'errno', 'gc', 'itertools', 'marshal', 'ntpath', 'posix', 'time', 'warnings'})
stdlib_root = os.path.realpath(sysconfig.get_paths()['stdlib'])
allowed_stdlib = {}
for name in sorted(stdlib_names):
    try:
        spec = importlib.util.find_spec(name)
        source = spec.origin if spec is not None else None
        if isinstance(source, str) and os.path.realpath(source).startswith(stdlib_root + os.sep):
            allowed_stdlib[os.path.realpath(source)] = 'stdlib:' + name
            if source.endswith('.py'):
                try:
                    allowed_stdlib[os.path.realpath(importlib.util.cache_from_source(source))] = 'stdlib:' + name
                except (NotImplementedError, ValueError):
                    pass
    except (ImportError, ModuleNotFoundError, ValueError):
        pass
module_sources = {name: os.path.join(root, name + '.py') for name in ('identity_guard', 'preflight')}
allowed_modules = dict(allowed_stdlib)
for name, source in module_sources.items():
    allowed_modules[os.path.realpath(source)] = name
    try:
        allowed_modules[os.path.realpath(importlib.util.cache_from_source(source))] = name
    except (NotImplementedError, ValueError):
        pass
for name, module in sorted(sys.modules.items()):
    source = getattr(module, '__file__', None)
    resolved_source = os.path.realpath(source) if isinstance(source, str) else None
    if resolved_source is not None and os.path.isfile(resolved_source) and resolved_source.startswith(stdlib_root + os.sep):
        allowed_modules[resolved_source] = 'stdlib:' + name
        try:
            allowed_modules[os.path.realpath(importlib.util.cache_from_source(resolved_source))] = 'stdlib:' + name
        except (NotImplementedError, ValueError):
            pass
def module_record(path):
    module_name = allowed_modules.get(path)
    if module_name is not None:
        return module_name
    prefix = os.path.realpath(os.environ.get('PYTHONPYCACHEPREFIX', ''))
    if prefix and path.startswith(prefix + os.sep):
        source = path[len(prefix) + 1:]
        if source.endswith(('.pyc', '.pyo')):
            source = source[:-1]
        source = os.path.realpath(os.sep + source.lstrip(os.sep))
        if source in allowed_modules:
            return allowed_modules[source]
    return None

events = []
allowed_reads = []
allowed_module_reads = []

class AuditBlocked(RuntimeError):
    pass

def blocked(kind, event):
    events.append({'kind': kind, 'event': event})
    raise AuditBlocked(event)

def audit(event, args):
    if event == 'open':
        mode_arg = args[1] if len(args) > 1 and type(args[1]) is str else None
        flags = [value for value in args[1:] if type(value) is int]
        write_flags = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
        writing = (mode_arg is not None and any(char in mode_arg for char in 'wax+')) or any(flag & write_flags for flag in flags)
        if writing:
            blocked('filesystem-write', event)
        try:
            valid_shape = (len(args) == 2 and type(args[1]) is int) or (len(args) == 3 and type(args[1]) in (str, type(None)) and type(args[2]) is int)
            if not valid_shape:
                raise TypeError('unknown open argument form')
            raw_path = os.fspath(args[0])
            if type(raw_path) not in (str, bytes) or not raw_path:
                raise TypeError('open path must be non-empty text or bytes')
            path = os.path.realpath(os.fsdecode(raw_path))
        except Exception:
            blocked('audit-open-failure', event)
        label = sensitive.get(path)
        if label is not None:
            if mode == 'preflight':
                allowed_reads.append(label)
                return
            blocked('identity-read', event)
        module_name = module_record(path)
        cache_prefix = os.path.realpath(os.environ.get('PYTHONPYCACHEPREFIX', ''))
        if module_name is not None and (path.startswith(root + os.sep) or path.startswith(stdlib_root + os.sep) or (cache_prefix and path.startswith(cache_prefix + os.sep))):
            allowed_module_reads.append({'module': module_name, 'path': path})
            if module_name in {'identity_guard', 'preflight'}:
                state['module_reads'] += 1
            return
        blocked('unexpected-read', event)
    if event in {
        'os.remove', 'os.unlink', 'os.rename', 'os.replace', 'os.mkdir', 'os.rmdir',
        'os.chmod', 'os.chown', 'os.lchown', 'os.truncate', 'os.utime', 'os.link',
        'os.symlink', 'os.mkfifo', 'os.mknod', 'os.setxattr', 'os.removexattr',
        'os.chflags', 'os.fchmod', 'os.fchown', 'os.ftruncate',
    }:
        blocked('filesystem-write', event)
    if event == 'subprocess.Popen' or event == 'os.system' or event.startswith(('os.exec', 'os.spawn')) or event in {'os.fork', 'os.forkpty', 'os.posix_spawn', 'pty.spawn'}:
        blocked('process', event)
    if event in {'socket.connect', 'socket.connect_ex', 'socket.bind', 'socket.listen', 'socket.getaddrinfo', 'socket.gethostbyname', 'socket.getnameinfo'}:
        blocked('socket', event)

sys.addaudithook(audit)
state = {
    'mode': mode,
    'events': events,
    'allowed_identity_reads': allowed_reads,
    'allowed_module_reads': allowed_module_reads,
    'stdlib_root': stdlib_root,
    'module_reads': 0,
    'audit_trapped': False,
    'module_paths_valid': False,
    'entry_scope': 'runpy.run_path with run_name=__main__; entry-code execution, not direct interpreter launcher' if mode == 'preflight' else None,
    'action_exit': None,
    'exception_type': None,
}
stdout_buffer = io.StringIO()
stderr_buffer = io.StringIO()
with contextlib.redirect_stdout(stdout_buffer), contextlib.redirect_stderr(stderr_buffer):
    try:
        if mode.startswith('probe-'):
            try:
                if mode == 'probe-open-unknown':
                    sys.audit('open')
                elif mode == 'probe-open-fd':
                    sys.audit('open', 17, None, os.O_RDONLY)
                elif mode == 'probe-relative-read':
                    sys.audit('open', 'unexpected.py', 'r', os.O_RDONLY)
                elif mode == 'probe-root-unexpected-read':
                    sys.audit('open', os.path.join(root, 'unapproved.py'), 'r', os.O_RDONLY)
                elif mode == 'probe-libpython-unlisted':
                    sys.audit('open', os.path.join(stdlib_root, 'libpython-unlisted' + importlib.machinery.EXTENSION_SUFFIXES[0]), 'r', os.O_RDONLY)
                elif mode == 'probe-filesystem-write':
                    sys.audit('open', os.path.join(root, 'identity_guard.py'), 'w', os.O_WRONLY | os.O_TRUNC)
                elif mode == 'probe-process':
                    sys.audit('os.system', 'intentionally-not-executed')
            except AuditBlocked:
                state['audit_trapped'] = True
        else:
            sys.path.insert(0, root)
            import identity_guard
            import preflight
            state['module_paths_valid'] = (
                os.path.realpath(identity_guard.__file__) == os.path.join(root, 'identity_guard.py')
                and os.path.realpath(preflight.__file__) == os.path.join(root, 'preflight.py')
            )
            if mode == 'preflight':
                script = os.path.join(root, 'preflight.py')
                sys.argv = [script, 'preflight']
                try:
                    runpy.run_path(script, run_name='__main__')
                except SystemExit as result:
                    state['action_exit'] = result.code if type(result.code) is int else -1
    except AuditBlocked:
        state['audit_trapped'] = True
    except BaseException as error:
        state['exception_type'] = type(error).__name__
state['module_reads'] = sum(item['module'] in {'identity_guard', 'preflight'} for item in allowed_module_reads)
state['stdout_nonempty'] = bool(stdout_buffer.getvalue())
captured_stderr = stderr_buffer.getvalue()
state['stderr_nonempty'] = bool(captured_stderr)
state['stderr_expected_refusal'] = captured_stderr.startswith('refused: ') and len(captured_stderr.splitlines()) == 1
sys.__stdout__.write(json.dumps(state, sort_keys=True) + '\n')
if mode == 'preflight':
    raise SystemExit(state['action_exit'])
'''


class PreflightEntryTests(unittest.TestCase):
    def _run_audited(self, cwd: str, mode: str) -> tuple[subprocess.CompletedProcess[str], dict[str, object]]:
        module_dir = str(Path(__file__).resolve().parent)
        env = {
            'PATH': '/usr/bin:/bin',
            'HOME': cwd,
            'TMPDIR': cwd,
            'PYTHONDONTWRITEBYTECODE': '1',
            'PYTHONPYCACHEPREFIX': str(Path(cwd) / 'pycache'),
            'PYTHONPATH': module_dir,
        }
        result = subprocess.run(
            [sys.executable, '-c', _AUDIT_HARNESS, module_dir, mode],
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=10,
            check=False,
        )
        try:
            evidence = json.loads(result.stdout)
        except json.JSONDecodeError:
            self.fail('audited subprocess did not return structured evidence')
        self.assertEqual(result.stderr, '')
        return result, evidence

    def test_audit_hook_traps_unknown_fd_and_relative_open_forms(self) -> None:
        probes = (
            ('probe-open-unknown', 'audit-open-failure'),
            ('probe-open-fd', 'audit-open-failure'),
            ('probe-relative-read', 'unexpected-read'),
            ('probe-root-unexpected-read', 'unexpected-read'),
            ('probe-libpython-unlisted', 'unexpected-read'),
            ('probe-filesystem-write', 'filesystem-write'),
            ('probe-process', 'process'),
        )
        for mode, kind in probes:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory(prefix='je-audit-probe-') as cwd:
                result, evidence = self._run_audited(cwd, mode)
                self.assertEqual(result.returncode, 0)
                self.assertTrue(evidence['audit_trapped'])
                self.assertEqual(evidence['events'], [{'kind': kind, 'event': 'os.system' if kind == 'process' else 'open'}])
                self.assertEqual(list(Path(cwd).iterdir()), [])

    def test_real_imports_are_inert_in_a_fresh_audited_interpreter(self) -> None:
        with tempfile.TemporaryDirectory(prefix='je-audit-import-') as cwd:
            result, evidence = self._run_audited(cwd, 'import')
            self.assertEqual(result.returncode, 0)
            self.assertFalse(evidence['audit_trapped'])
            self.assertEqual(evidence['events'], [])
            self.assertEqual(evidence['allowed_identity_reads'], [])
            self.assertTrue(evidence['module_paths_valid'])
            self.assertGreater(evidence['module_reads'], 0)
            module_records = evidence['allowed_module_reads']
            self.assertEqual(evidence['module_reads'], sum(item['module'] in {'identity_guard', 'preflight'} for item in module_records))
            self.assertTrue(module_records)
            self.assertTrue(all(Path(item['path']).is_absolute() for item in module_records))
            self.assertTrue(all(item['module'] in {'identity_guard', 'preflight'} or item['module'].startswith('stdlib:') for item in module_records))
            self.assertTrue(all(item['module'] in {'identity_guard', 'preflight'} or Path(item['path']).is_relative_to(Path(evidence['stdlib_root'])) or Path(item['path']).is_relative_to(Path(cwd) / 'pycache') for item in module_records))
            self.assertTrue(any(item['module'] == 'identity_guard' and item['path'] == str((Path(__file__).resolve().parent / 'identity_guard.py').resolve()) for item in module_records))
            self.assertTrue(any(item['module'] == 'preflight' and item['path'] == str((Path(__file__).resolve().parent / 'preflight.py').resolve()) for item in module_records))
            self.assertFalse(evidence['stdout_nonempty'])
            self.assertFalse(evidence['stderr_nonempty'])
            self.assertIsNone(evidence['exception_type'])
            self.assertEqual(list(Path(cwd).iterdir()), [])

    def test_real_preflight_entry_refuses_outside_fixture_without_effects(self) -> None:
        with tempfile.TemporaryDirectory(prefix='je-audit-preflight-') as cwd:
            result, evidence = self._run_audited(cwd, 'preflight')
            self.assertEqual(result.returncode, 1)
            self.assertFalse(evidence['audit_trapped'])
            self.assertEqual(evidence['events'], [])
            self.assertIsNone(evidence['exception_type'])
            self.assertIn('runpy.run_path', evidence['entry_scope'])
            self.assertIn('not direct interpreter launch', evidence['entry_scope'])
            self.assertTrue(evidence['module_paths_valid'])
            module_records = evidence['allowed_module_reads']
            self.assertEqual(evidence['module_reads'], sum(item['module'] in {'identity_guard', 'preflight'} for item in module_records))
            self.assertTrue(module_records)
            self.assertTrue(all(Path(item['path']).is_absolute() for item in module_records))
            self.assertTrue(all(item['module'] in {'identity_guard', 'preflight'} or item['module'].startswith('stdlib:') for item in module_records))
            self.assertTrue(all(item['module'] in {'identity_guard', 'preflight'} or Path(item['path']).is_relative_to(Path(evidence['stdlib_root'])) or Path(item['path']).is_relative_to(Path(cwd) / 'pycache') for item in module_records))
            self.assertTrue(any(item['module'] == 'identity_guard' and item['path'] == str((Path(__file__).resolve().parent / 'identity_guard.py').resolve()) for item in module_records))
            self.assertTrue(any(item['module'] == 'preflight' and item['path'] == str((Path(__file__).resolve().parent / 'preflight.py').resolve()) for item in module_records))
            self.assertIn('machine_id', evidence['allowed_identity_reads'])
            self.assertIn('boot_id', evidence['allowed_identity_reads'])
            self.assertNotIn('expectation', evidence['allowed_identity_reads'])
            self.assertNotIn('marker', evidence['allowed_identity_reads'])
            self.assertEqual(evidence['action_exit'], 1)
            self.assertFalse(evidence['stdout_nonempty'])
            self.assertTrue(evidence['stderr_expected_refusal'])
            self.assertIsNone(evidence['exception_type'])
            self.assertEqual(list(Path(cwd).iterdir()), [])

    def test_import_is_inert_and_invalid_actions_never_start_fixture_checks(self) -> None:
        self.assertTrue(callable(preflight.main))
        for arguments in ([], ['boot'], ['systemd', 'start'], ['preflight', '--unit', 'anything']):
            with self.subTest(arguments=arguments):
                result = preflight.main(arguments)
                self.assertEqual(result, 2)

    def test_parent_bound_expectation_tampering_refuses_from_real_layout(self) -> None:
        from test_identity_guard import RealFilesystemAdmissionTests

        fixture = RealFilesystemAdmissionTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        changed_value = {**fixture.expected_value, 'nonce': 'b' * 64}
        fixture._write_trusted_json(EXPECTATION_PATH, changed_value, 0o644)
        altered = read_expectation(layout_root=fixture.layout, observations=fixture.observations)
        self.assertEqual(altered.nonce, changed_value['nonce'])
        marker_before = fixture.marker_path.read_bytes()
        expectation_before = fixture.expectation_path.read_bytes()
        calls: list[tuple[object, str]] = []
        with self.assertRaisesRegex(IdentityRefused, 'identity marker run or nonce differs from the parent-bound expectation'):
            dispatch_after_admission(
                'systemd', altered,
                lambda admitted, action: calls.append((admitted, action)),
                layout_root=fixture.layout, observations=fixture.observations,
            )
        self.assertEqual(calls, [])
        self.assertEqual(fixture.marker_path.read_bytes(), marker_before)
        self.assertEqual(fixture.expectation_path.read_bytes(), expectation_before)

    def test_unaudited_direct_python_preflight_subprocess_refuses_outside_fixture_without_service_tools(self) -> None:
        with tempfile.TemporaryDirectory(prefix='je-preflight-cwd-') as cwd:
            env = {
                'PATH': '/usr/bin:/bin',
                'HOME': cwd,
                'TMPDIR': cwd,
                'PYTHONDONTWRITEBYTECODE': '1',
                'PYTHONPYCACHEPREFIX': str(Path(cwd) / 'pycache'),
                'PYTHONPATH': str(Path(__file__).resolve().parent),
            }
            result = subprocess.run(
                [sys.executable, str(Path(__file__).resolve().parent / 'preflight.py'), 'preflight'],
                cwd=cwd,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, '')
            self.assertIn('refused:', result.stderr)
            self.assertNotIn('systemctl', result.stderr)
            self.assertNotIn('journalctl', result.stderr)


if __name__ == '__main__':
    unittest.main()
