from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

IDENTITY_FORMAT = 'trowel-je-fixture-identity-v1'
EXPECTATION_PATH = Path('/etc/trowel-fixture/expectation.json')
MARKER_PATH = Path('/run/trowel-fixture/identity.json')
SOURCE_MANIFEST_NAME = 'je-source-manifest.json'
SYSTEM_BUS_PATH = '/run/dbus/system_bus_socket'
ALLOWED_ACTIONS = frozenset({'systemd', 'journal', 'reboot'})
IDENTITY_FIELDS = frozenset({
    'format', 'run', 'nonce', 'machineId', 'bootId', 'fixtureUid',
    'sourcePath', 'sourceDigest', 'storePath', 'outputPath', 'userBusPath', 'systemBusPath',
})
EXPECTED_FIELDS = frozenset({
    'run', 'nonce', 'hostMachineId', 'guestMachineId', 'allowedBootIds', 'fixtureUid',
    'sourcePath', 'sourceDigest', 'storePath', 'outputPath', 'userBusPath', 'systemBusPath',
})


class IdentityRefused(RuntimeError):
    pass


@dataclass(frozen=True)
class FixtureExpectation:
    run: str
    nonce: str
    host_machine_id: str
    guest_machine_id: str
    allowed_boot_ids: tuple[str, ...]
    fixture_uid: int
    source_path: str
    source_digest: str
    store_path: str
    output_path: str
    user_bus_path: str
    system_bus_path: str


@dataclass(frozen=True)
class AdmittedFixture:
    run: str
    machine_id: str
    boot_id: str
    fixture_uid: int
    source_path: Path
    store_path: Path
    output_path: Path
    user_bus_path: Path
    system_bus_path: Path


@dataclass(frozen=True)
class GuestObservations:
    machine_id: str
    boot_id: str
    uid: int
    readonly_mount: Callable[[Path], bool]
    permission_uid: Callable[[Path, os.stat_result], int] = lambda _path, result: result.st_uid


def _canonical_path(raw: object, field: str) -> str:
    if type(raw) is not str or not raw.startswith('/') or raw == '/':
        raise IdentityRefused(f'{field} must be a non-root absolute path')
    if raw != Path(raw).as_posix() or any(part in {'', '.', '..'} for part in raw.split('/')[1:]):
        raise IdentityRefused(f'{field} must be a canonical literal absolute path')
    return raw


def _canonical_uuid(value: object, field: str, *, version: int | None = None) -> str:
    if type(value) is not str:
        raise IdentityRefused(f'{field} must be a canonical UUID')
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError) as error:
        raise IdentityRefused(f'{field} must be a canonical UUID') from error
    if str(parsed) != value or (version is not None and parsed.version != version):
        raise IdentityRefused(f'{field} must be a canonical UUID')
    return value


def _machine_id(value: object, field: str) -> str:
    if type(value) is not str or re.fullmatch(r'[0-9a-f]{32}', value) is None:
        raise IdentityRefused(f'{field} must be 32 lowercase hexadecimal characters')
    return value


def _sha256(value: object, field: str) -> str:
    if type(value) is not str or re.fullmatch(r'[0-9a-f]{64}', value) is None:
        raise IdentityRefused(f'{field} must be a lowercase SHA-256 digest')
    return value


def parse_expectation(value: object) -> FixtureExpectation:
    if not isinstance(value, dict) or set(value) != EXPECTED_FIELDS:
        raise IdentityRefused('expected fixture context fields do not match the fixed contract')
    run = _canonical_uuid(value['run'], 'run')
    nonce = _sha256(value['nonce'], 'nonce')
    host_machine_id = _machine_id(value['hostMachineId'], 'hostMachineId')
    guest_machine_id = _machine_id(value['guestMachineId'], 'guestMachineId')
    if host_machine_id == guest_machine_id:
        raise IdentityRefused('guest machine identity must differ from the recorded host identity')
    boot_ids = value['allowedBootIds']
    if not isinstance(boot_ids, list) or not boot_ids:
        raise IdentityRefused('expected boot ledger must be a non-empty list')
    canonical_boot_ids = tuple(_canonical_uuid(item, 'allowedBootId') for item in boot_ids)
    if len(set(canonical_boot_ids)) != len(canonical_boot_ids):
        raise IdentityRefused('expected boot ledger contains duplicate boot IDs')
    uid = value['fixtureUid']
    if type(uid) is not int or uid <= 0:
        raise IdentityRefused('expected fixture UID must be a positive integer')
    source_path = _canonical_path(value['sourcePath'], 'sourcePath')
    store_path = _canonical_path(value['storePath'], 'storePath')
    output_path = _canonical_path(value['outputPath'], 'outputPath')
    protected_paths = (source_path, store_path, output_path)
    for index, first in enumerate(protected_paths):
        for second in protected_paths[index + 1:]:
            if first == second or first.startswith(second + '/') or second.startswith(first + '/'):
                raise IdentityRefused('source, store, and output paths must be distinct and non-overlapping')
    user_bus_path = _canonical_path(value['userBusPath'], 'userBusPath')
    system_bus_path = _canonical_path(value['systemBusPath'], 'systemBusPath')
    if user_bus_path != f'/run/user/{uid}/bus':
        raise IdentityRefused('user bus path must be the fixed local fixture-user bus')
    if system_bus_path != SYSTEM_BUS_PATH:
        raise IdentityRefused('system bus path must be the fixed local system bus socket')
    return FixtureExpectation(
        run=run,
        nonce=nonce,
        host_machine_id=host_machine_id,
        guest_machine_id=guest_machine_id,
        allowed_boot_ids=canonical_boot_ids,
        fixture_uid=uid,
        source_path=source_path,
        source_digest=_sha256(value['sourceDigest'], 'sourceDigest'),
        store_path=store_path,
        output_path=output_path,
        user_bus_path=user_bus_path,
        system_bus_path=system_bus_path,
    )


def parse_marker(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or set(value) != IDENTITY_FIELDS:
        raise IdentityRefused('identity marker fields do not match the fixed contract')
    if value.get('format') != IDENTITY_FORMAT:
        raise IdentityRefused('identity marker format is unsupported')
    _canonical_uuid(value['run'], 'marker run')
    _sha256(value['nonce'], 'marker nonce')
    _machine_id(value['machineId'], 'marker machineId')
    _canonical_uuid(value['bootId'], 'marker bootId')
    _sha256(value['sourceDigest'], 'marker sourceDigest')
    if type(value['fixtureUid']) is not int or value['fixtureUid'] <= 0:
        raise IdentityRefused('identity marker fixture UID is invalid')
    for field in ('sourcePath', 'storePath', 'outputPath', 'userBusPath', 'systemBusPath'):
        _canonical_path(value[field], f'marker {field}')
    return value


def validate_identity(expected: FixtureExpectation, marker: dict[str, object], *, machine_id: str, boot_id: str, uid: int) -> None:
    admitted = parse_marker(marker)
    actual_machine = _machine_id(machine_id, 'current machine ID')
    current_boot = _canonical_uuid(boot_id, 'current boot ID')
    if actual_machine == expected.host_machine_id or actual_machine != expected.guest_machine_id:
        raise IdentityRefused('guest machine identity differs from the bound disposable machine')
    if admitted['run'] != expected.run or admitted['nonce'] != expected.nonce:
        raise IdentityRefused('identity marker run or nonce differs from the parent-bound expectation')
    if admitted['machineId'] != expected.guest_machine_id or admitted['bootId'] != current_boot:
        raise IdentityRefused('identity marker machine or boot identity differs from the current guest')
    if current_boot not in expected.allowed_boot_ids:
        raise IdentityRefused('current boot ID is not registered in the parent-bound boot ledger')
    if uid != expected.fixture_uid or admitted['fixtureUid'] != expected.fixture_uid:
        raise IdentityRefused('current OS user differs from the fixture UID')
    bindings = {
        'sourcePath': expected.source_path,
        'sourceDigest': expected.source_digest,
        'storePath': expected.store_path,
        'outputPath': expected.output_path,
        'userBusPath': expected.user_bus_path,
        'systemBusPath': expected.system_bus_path,
    }
    if any(admitted[key] != value for key, value in bindings.items()):
        raise IdentityRefused('identity marker paths or source digest differ from the parent-bound expectation')


def _physical(logical: str | Path, layout_root: Path | None) -> Path:
    logical_path = Path(logical)
    if not logical_path.is_absolute():
        raise IdentityRefused('fixture path must be absolute')
    if layout_root is None:
        return logical_path
    root = Path(layout_root)
    _check_chain(root, include_leaf=True)
    if not root.is_dir():
        raise IdentityRefused('offline fixture layout root must be a directory')
    return root / str(logical_path).lstrip('/')


def _check_chain(path: Path, *, include_leaf: bool) -> os.stat_result:
    if not path.is_absolute():
        raise IdentityRefused('physical fixture path must be absolute')
    current = Path('/')
    parts = path.parts[1:]
    check_parts = parts if include_leaf else parts[:-1]
    result = os.lstat('/')
    for part in check_parts:
        current = current / part
        try:
            result = os.lstat(current)
        except OSError as error:
            raise IdentityRefused('required fixture path is missing or unreadable') from error
        if stat.S_ISLNK(result.st_mode):
            raise IdentityRefused('symlink is not allowed in a fixture path')
        if current != path and not stat.S_ISDIR(result.st_mode):
            raise IdentityRefused('fixture path ancestor is not a directory')
    if include_leaf and path != Path('/') and not stat.S_ISDIR(result.st_mode):
        return result
    return result


def _path_stat(logical: str | Path, layout_root: Path | None) -> tuple[Path, os.stat_result]:
    physical = _physical(logical, layout_root)
    _check_chain(physical, include_leaf=False)
    try:
        result = os.lstat(physical)
    except OSError as error:
        raise IdentityRefused('required fixture path is missing or unreadable') from error
    if stat.S_ISLNK(result.st_mode):
        raise IdentityRefused('symlink is not allowed for fixture path')
    return physical, result


def _check_directory(
    logical: str | Path,
    *,
    layout_root: Path | None,
    owner: int,
    private: bool,
    observations: GuestObservations,
    exact_mode: int | None = None,
    no_group_other_write: bool = False,
) -> Path:
    physical, result = _path_stat(logical, layout_root)
    mode = stat.S_IMODE(result.st_mode)
    if not stat.S_ISDIR(result.st_mode) or observations.permission_uid(physical, result) != owner:
        raise IdentityRefused('fixture directory type or owner does not match its bound role')
    if exact_mode is not None and mode != exact_mode:
        raise IdentityRefused('fixture directory permissions do not match the fixed contract')
    if private and mode & 0o077:
        raise IdentityRefused('fixture directory is not private')
    if no_group_other_write and mode & 0o022:
        raise IdentityRefused('fixture directory is writable by group or other users')
    try:
        resolved = physical.resolve(strict=True)
    except OSError as error:
        raise IdentityRefused('fixture directory cannot be resolved') from error
    if resolved != physical:
        raise IdentityRefused('fixture directory physical path differs from its literal binding')
    return physical


def _check_path_ancestry(
    directories: tuple[str, ...],
    *,
    owners: tuple[int, ...],
    modes: tuple[int, ...],
    layout_root: Path | None,
    observations: GuestObservations,
) -> None:
    if not (len(directories) == len(owners) == len(modes)):
        raise IdentityRefused('fixture ancestry contract is internally inconsistent')
    for logical, owner, mode in zip(directories, owners, modes, strict=True):
        _check_directory(
            logical,
            layout_root=layout_root,
            owner=owner,
            private=False,
            observations=observations,
            exact_mode=mode,
            no_group_other_write=True,
        )


def _trusted_json(
    logical_path: Path,
    *,
    fixed_path: Path,
    layout_root: Path | None,
    observations: GuestObservations,
    mode: int,
    parent_mode: int,
    label: str,
) -> object:
    if logical_path != fixed_path:
        raise IdentityRefused(f'{label} path must be the fixed parent-bound path')
    parent = logical_path.parent
    if fixed_path == EXPECTATION_PATH:
        _check_path_ancestry(('/etc',), owners=(0,), modes=(0o755,), layout_root=layout_root, observations=observations)
        _check_directory(parent, layout_root=layout_root, owner=0, private=False, observations=observations, exact_mode=parent_mode, no_group_other_write=True)
    else:
        _check_path_ancestry(('/run', '/run/trowel-fixture'), owners=(0, 0), modes=(0o755, parent_mode), layout_root=layout_root, observations=observations)
    physical = _physical(logical_path, layout_root)
    _check_chain(physical, include_leaf=False)
    flags = os.O_RDONLY | getattr(os, 'O_CLOEXEC', 0) | getattr(os, 'O_NOFOLLOW', 0)
    try:
        descriptor = os.open(physical, flags)
    except OSError as error:
        raise IdentityRefused(f'{label} is unreadable or unsafe') from error
    try:
        result = os.fstat(descriptor)
        if not stat.S_ISREG(result.st_mode) or observations.permission_uid(physical, result) != 0:
            raise IdentityRefused(f'{label} must be a root-owned regular file')
        if stat.S_IMODE(result.st_mode) != mode or result.st_nlink != 1:
            raise IdentityRefused(f'{label} permissions or link count differ from the fixed contract')
        chunks: list[bytes] = []
        while True:
            chunk = os.read(descriptor, 65536)
            if not chunk:
                break
            chunks.append(chunk)
    finally:
        os.close(descriptor)
    try:
        parsed = json.loads(b''.join(chunks).decode('utf-8'))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise IdentityRefused(f'{label} is malformed') from error
    return parsed



def read_expectation(
    *,
    path: Path = EXPECTATION_PATH,
    layout_root: Path | None = None,
    observations: GuestObservations | None = None,
) -> FixtureExpectation:
    observed = observations or _live_observations()
    if path != EXPECTATION_PATH:
        raise IdentityRefused('parent-bound expectation path must be fixed')
    value = _trusted_json(
        path,
        fixed_path=EXPECTATION_PATH,
        layout_root=layout_root,
        observations=observed,
        mode=0o644,
        parent_mode=0o755,
        label='parent-bound expectation',
    )
    return parse_expectation(value)


def _live_observations() -> GuestObservations:
    try:
        machine_id = Path('/etc/machine-id').read_text(encoding='ascii').strip()
        boot_id = Path('/proc/sys/kernel/random/boot_id').read_text(encoding='ascii').strip()
    except (OSError, UnicodeError) as error:
        raise IdentityRefused('guest machine or boot identity is unavailable') from error
    return GuestObservations(
        machine_id=machine_id,
        boot_id=boot_id,
        uid=os.getuid(),
        readonly_mount=lambda path: bool(os.statvfs(path).f_flag & getattr(os, 'ST_RDONLY', 1)),
    )


def _read_marker(
    *,
    path: Path,
    layout_root: Path | None,
    observations: GuestObservations,
) -> dict[str, object]:
    parsed = _trusted_json(
        path,
        fixed_path=MARKER_PATH,
        layout_root=layout_root,
        observations=observations,
        mode=0o644,
        parent_mode=0o755,
        label='identity marker',
    )
    return parse_marker(parsed)


def _source_digest(source_path: Path, manifest_path: Path, *, permission_uid: Callable[[Path, os.stat_result], int]) -> str:
    source_root_stat = _check_chain(source_path, include_leaf=True)
    if not stat.S_ISDIR(source_root_stat.st_mode) or permission_uid(source_path, source_root_stat) != 0:
        raise IdentityRefused('accepted source snapshot directory owner is invalid')
    _check_chain(manifest_path, include_leaf=False)
    flags = os.O_RDONLY | getattr(os, 'O_CLOEXEC', 0) | getattr(os, 'O_NOFOLLOW', 0)
    try:
        descriptor = os.open(manifest_path, flags)
    except OSError as error:
        raise IdentityRefused('accepted source snapshot manifest is unavailable or malformed') from error
    try:
        manifest_stat = os.fstat(descriptor)
        if not stat.S_ISREG(manifest_stat.st_mode) or permission_uid(manifest_path, manifest_stat) != 0:
            raise IdentityRefused('source snapshot manifest must be a root-owned regular file')
        manifest_bytes: list[bytes] = []
        while True:
            chunk = os.read(descriptor, 65536)
            if not chunk:
                break
            manifest_bytes.append(chunk)
    finally:
        os.close(descriptor)
    try:
        manifest = json.loads(b''.join(manifest_bytes).decode('utf-8'))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise IdentityRefused('accepted source snapshot manifest is unavailable or malformed') from error
    if not isinstance(manifest, dict) or not manifest:
        raise IdentityRefused('accepted source snapshot manifest must be a non-empty object')
    digest = hashlib.sha256()
    listed: set[str] = set()
    for relative, expected_hash in sorted(manifest.items()):
        if type(relative) is not str or not relative or Path(relative).is_absolute() or any(part in {'', '.', '..'} for part in relative.split('/')):
            raise IdentityRefused('source manifest contains a non-canonical relative path')
        if type(expected_hash) is not str or re.fullmatch(r'[0-9a-f]{64}', expected_hash) is None:
            raise IdentityRefused('source snapshot manifest contains an invalid digest')
        path = source_path / relative
        item = _check_chain(path, include_leaf=True)
        if not stat.S_ISREG(item.st_mode) or permission_uid(path, item) != 0:
            raise IdentityRefused(f'accepted source entry is not a root-owned regular file: {relative}')
        content = path.read_bytes()
        actual = hashlib.sha256(content).hexdigest()
        if actual != expected_hash:
            raise IdentityRefused(f'accepted source file digest mismatch: {relative}')
        listed.add(relative)
        encoded_path = relative.encode('utf-8')
        digest.update(len(encoded_path).to_bytes(4, 'big'))
        digest.update(encoded_path)
        digest.update(bytes.fromhex(actual))
    actual_files: set[str] = set()
    for current, directories, files in os.walk(source_path, followlinks=False):
        current_path = Path(current)
        for name in tuple(directories):
            item = current_path / name
            item_stat = os.lstat(item)
            if not stat.S_ISDIR(item_stat.st_mode):
                raise IdentityRefused('source snapshot contains a symlink or non-directory entry')
            if name == '.git':
                directories.remove(name)
                continue
        for name in files:
            item = current_path / name
            item_stat = os.lstat(item)
            if not stat.S_ISREG(item_stat.st_mode) or permission_uid(item, item_stat) != 0:
                raise IdentityRefused('source snapshot contains a non-root-owned or non-regular entry')
            relative = item.relative_to(source_path).as_posix()
            if relative != SOURCE_MANIFEST_NAME:
                actual_files.add(relative)
    if actual_files != listed:
        raise IdentityRefused('source snapshot file set differs from the accepted manifest')
    return digest.hexdigest()


def _check_bus(
    logical_path: str,
    *,
    owner: int | None,
    parent: str,
    parent_owner: int,
    parent_mode: int,
    layout_root: Path | None,
    observations: GuestObservations,
) -> Path:
    if logical_path == f'/run/user/{observations.uid}/bus':
        _check_path_ancestry(
            ('/run', '/run/user'),
            owners=(0, 0),
            modes=(0o755, 0o755),
            layout_root=layout_root,
            observations=observations,
        )
    else:
        _check_path_ancestry(
            ('/run',),
            owners=(0,),
            modes=(0o755,),
            layout_root=layout_root,
            observations=observations,
        )
    _check_directory(parent, layout_root=layout_root, owner=parent_owner, private=False, observations=observations, exact_mode=parent_mode, no_group_other_write=True)
    physical, result = _path_stat(logical_path, layout_root)
    observed_owner = observations.permission_uid(physical, result)
    if not stat.S_ISSOCK(result.st_mode) or (owner is not None and observed_owner != owner):
        raise IdentityRefused('fixture bus must be the fixed local socket owned by its bound user')
    return physical


def admit_fixture(
    expected: FixtureExpectation,
    *,
    marker_path: Path = MARKER_PATH,
    layout_root: Path | None = None,
    observations: GuestObservations | None = None,
    manifest_path: Path | None = None,
) -> AdmittedFixture:
    if not isinstance(expected, FixtureExpectation):
        raise IdentityRefused('admission requires a parsed parent-bound expectation')
    observed = observations or _live_observations()
    marker = _read_marker(path=marker_path, layout_root=layout_root, observations=observed)
    validate_identity(expected, marker, machine_id=observed.machine_id, boot_id=observed.boot_id, uid=observed.uid)
    source_path = Path(expected.source_path)
    store_path = Path(expected.store_path)
    output_path = Path(expected.output_path)
    _check_directory(source_path, layout_root=layout_root, owner=0, private=False, observations=observed, no_group_other_write=True)
    source_physical = _physical(source_path, layout_root)
    if not observed.readonly_mount(source_physical):
        raise IdentityRefused('accepted source snapshot must be mounted read-only')
    _check_directory(store_path, layout_root=layout_root, owner=expected.fixture_uid, private=True, observations=observed)
    _check_directory(output_path, layout_root=layout_root, owner=expected.fixture_uid, private=True, observations=observed)
    logical_manifest = manifest_path or (source_path / SOURCE_MANIFEST_NAME)
    if logical_manifest != source_path / SOURCE_MANIFEST_NAME:
        raise IdentityRefused('source manifest must use the fixed file within the accepted source snapshot')
    manifest_physical = _physical(logical_manifest, layout_root)
    if _source_digest(source_physical, manifest_physical, permission_uid=observed.permission_uid) != expected.source_digest:
        raise IdentityRefused('accepted source snapshot digest differs from parent expectation')
    uid_parent = f'/run/user/{expected.fixture_uid}'
    user_bus = _check_bus(
        expected.user_bus_path,
        owner=expected.fixture_uid,
        parent=uid_parent,
        parent_owner=expected.fixture_uid,
        parent_mode=0o700,
        layout_root=layout_root,
        observations=observed,
    )
    system_bus = _check_bus(
        expected.system_bus_path,
        owner=0,
        parent='/run/dbus',
        parent_owner=0,
        parent_mode=0o755,
        layout_root=layout_root,
        observations=observed,
    )
    return AdmittedFixture(expected.run, expected.guest_machine_id, observed.boot_id, expected.fixture_uid, source_physical, _physical(store_path, layout_root), _physical(output_path, layout_root), user_bus, system_bus)


def dispatch_after_admission(
    action: str,
    expected: FixtureExpectation,
    executor: Callable[[AdmittedFixture, str], object],
    *,
    marker_path: Path = MARKER_PATH,
    layout_root: Path | None = None,
    observations: GuestObservations | None = None,
) -> object:
    if action not in ALLOWED_ACTIONS:
        raise IdentityRefused('fixture action is not in the fixed allowlist')
    admitted = admit_fixture(expected, marker_path=marker_path, layout_root=layout_root, observations=observations)
    return executor(admitted, action)
