from __future__ import annotations

import hashlib
import json
import os
import socket
import stat
import tempfile
import unittest
import uuid
from pathlib import Path

import identity_guard as guard
from identity_guard import (
    EXPECTATION_PATH,
    IDENTITY_FORMAT,
    MARKER_PATH,
    SYSTEM_BUS_PATH,
    AdmittedFixture,
    GuestObservations,
    IdentityRefused,
    admit_fixture,
    dispatch_after_admission,
    parse_expectation,
    parse_marker,
    read_expectation,
)


class RealFilesystemAdmissionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix='je-admission-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.layout = self.root / 'guest-root'
        self.layout.mkdir(mode=0o700)
        self.nonce = 'a' * 64
        self.run = str(uuid.uuid4())
        self.host_machine = '0' * 31 + '1'
        self.guest_machine = '0' * 31 + '2'
        self.boot = str(uuid.uuid4())
        self.uid = os.getuid()
        self.source = self.layout / 'mnt' / 'accepted'
        self.store = self.layout / 'var' / 'lib' / 'trowel-store'
        self.output = self.layout / 'var' / 'lib' / 'trowel-output'
        self.source.mkdir(parents=True)
        self.store.mkdir(parents=True, mode=0o700)
        self.output.mkdir(parents=True, mode=0o700)
        os.chmod(self.store, 0o700)
        os.chmod(self.output, 0o700)
        self.source_file = self.source / 'jobs.ts'
        self.source_file.write_text('export const accepted = true;\n', encoding='utf-8')
        self.source_hash = hashlib.sha256(self.source_file.read_bytes()).hexdigest()
        manifest = {self.source_file.name: self.source_hash}
        (self.source / guard.SOURCE_MANIFEST_NAME).write_text(json.dumps(manifest), encoding='utf-8')
        os.chmod(self.source, 0o555)
        os.chmod(self.source_file, 0o444)
        os.chmod(self.source / guard.SOURCE_MANIFEST_NAME, 0o444)
        self.source_digest = self._manifest_digest(manifest)
        self._accepted_source_hash = self.source_hash

        self.marker_logical = MARKER_PATH
        self.expectation_logical = EXPECTATION_PATH
        os.chmod(self.source, 0o755)
        self._mkdir_logical(Path('/etc'), 0o755)
        self._mkdir_logical(Path('/run'), 0o755)
        self._mkdir_logical(MARKER_PATH.parent, 0o755)
        self._mkdir_logical(EXPECTATION_PATH.parent, 0o755)
        self.user_parent = Path(f'/run/user/{self.uid}')
        self._mkdir_logical(Path('/run/user'), 0o755)
        self._mkdir_logical(self.user_parent, 0o700)
        self._mkdir_logical(Path('/run/dbus'), 0o755)
        self.user_socket = self._bind_socket(Path(f'/run/user/{self.uid}/bus'))
        self.system_socket = self._bind_socket(Path(SYSTEM_BUS_PATH))
        self.addCleanup(self._close_sockets)

        self.expected_value = {
            'run': self.run,
            'nonce': self.nonce,
            'hostMachineId': self.host_machine,
            'guestMachineId': self.guest_machine,
            'allowedBootIds': [self.boot],
            'fixtureUid': self.uid,
            'sourcePath': '/mnt/accepted',
            'sourceDigest': self.source_digest,
            'storePath': '/var/lib/trowel-store',
            'outputPath': '/var/lib/trowel-output',
            'userBusPath': f'/run/user/{self.uid}/bus',
            'systemBusPath': SYSTEM_BUS_PATH,
        }
        self.expectation = parse_expectation(self.expected_value)
        self.marker_value = {
            'format': IDENTITY_FORMAT,
            'run': self.run,
            'nonce': self.nonce,
            'machineId': self.guest_machine,
            'bootId': self.boot,
            'fixtureUid': self.uid,
            'sourcePath': self.expected_value['sourcePath'],
            'sourceDigest': self.source_digest,
            'storePath': self.expected_value['storePath'],
            'outputPath': self.expected_value['outputPath'],
            'userBusPath': self.expected_value['userBusPath'],
            'systemBusPath': self.expected_value['systemBusPath'],
        }
        self._write_trusted_json(MARKER_PATH, self.marker_value, 0o644)
        self._write_trusted_json(EXPECTATION_PATH, self.expected_value, 0o644)
        self.observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid,
            readonly_mount=lambda path: path == self.source,
            permission_uid=self._permission_uid,
        )

    @property
    def marker_path(self) -> Path:
        return self._physical(MARKER_PATH)

    @property
    def expectation_path(self) -> Path:
        return self._physical(EXPECTATION_PATH)

    def _physical(self, logical: Path) -> Path:
        return self.layout / str(logical).lstrip('/')

    def _mkdir_logical(self, logical: Path, mode: int) -> Path:
        path = self._physical(logical)
        path.mkdir(parents=True, mode=mode, exist_ok=True)
        os.chmod(path, mode)
        return path

    def _bind_socket(self, logical: Path) -> socket.socket:
        physical = self._physical(logical)
        physical.parent.mkdir(parents=True, exist_ok=True)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(physical))
        self.__dict__.setdefault('_sockets', []).append((sock, physical))
        return sock

    def _close_sockets(self) -> None:
        for sock, path in getattr(self, '_sockets', []):
            sock.close()
            try:
                path.unlink()
            except FileNotFoundError:
                pass

    def _write_trusted_json(self, logical: Path, value: object, mode: int) -> None:
        path = self._physical(logical)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, sort_keys=True), encoding='utf-8')
        os.chmod(path, mode)

    def _manifest_digest(self, manifest: dict[str, str]) -> str:
        digest = hashlib.sha256()
        for relative, actual in sorted(manifest.items()):
            encoded = relative.encode('utf-8')
            digest.update(len(encoded).to_bytes(4, 'big'))
            digest.update(encoded)
            digest.update(bytes.fromhex(actual))
        return digest.hexdigest()

    def _permission_uid(self, path: Path, result: os.stat_result) -> int:
        rel = path.relative_to(self.layout).as_posix()
        if rel in {f'run/user/{self.uid}', f'run/user/{self.uid}/bus'}:
            return self.uid
        if rel in {'mnt/accepted', 'run/dbus/system_bus_socket'}:
            return 0
        if rel in {'etc', 'etc/trowel-fixture', 'etc/trowel-fixture/expectation.json', 'run', 'run/user', 'run/trowel-fixture', 'run/trowel-fixture/identity.json', 'run/dbus', 'mnt/accepted/je-source-manifest.json', 'mnt/accepted/jobs.ts'}:
            return 0
        return result.st_uid

    def _admit(self) -> AdmittedFixture:
        return admit_fixture(
            self.expectation,
            layout_root=self.layout,
            observations=self.observations,
        )

    def test_complete_positive_admission_reads_real_marker_source_and_local_sockets(self) -> None:
        admitted = self._admit()
        self.assertEqual(admitted.run, self.run)
        self.assertEqual(admitted.machine_id, self.guest_machine)
        self.assertEqual(admitted.boot_id, self.boot)
        self.assertEqual(admitted.source_path, self.source)
        self.assertEqual(admitted.store_path, self.store)
        self.assertEqual(admitted.output_path, self.output)
        marker_file = self.marker_path
        marker_stat = os.lstat(marker_file)
        self.assertTrue(stat.S_ISREG(marker_stat.st_mode))
        self.assertEqual(stat.S_IMODE(marker_stat.st_mode), 0o644)
        self.assertEqual(marker_stat.st_nlink, 1)
        self.assertEqual(self.observations.permission_uid(marker_file, marker_stat), 0)
        user_bus = self._physical(Path(self.expected_value['userBusPath']))
        user_bus_stat = os.lstat(user_bus)
        self.assertTrue(stat.S_ISSOCK(user_bus_stat.st_mode))
        self.assertEqual(self.observations.permission_uid(user_bus, user_bus_stat), self.uid)
        system_bus = self._physical(Path(SYSTEM_BUS_PATH))
        system_bus_stat = os.lstat(system_bus)
        self.assertTrue(stat.S_ISSOCK(system_bus_stat.st_mode))
        self.assertEqual(self.observations.permission_uid(system_bus, system_bus_stat), 0)

    def test_trusted_expectation_checks_fixed_path_parent_mode_owner_and_link_count(self) -> None:
        self.assertEqual(read_expectation(layout_root=self.layout, observations=self.observations), self.expectation)
        with self.assertRaises(IdentityRefused):
            read_expectation(path=self.root / 'attacker.json', layout_root=self.layout, observations=self.observations)
        parent = self.expectation_path.parent
        os.chmod(parent, 0o777)
        with self.assertRaises(IdentityRefused):
            read_expectation(layout_root=self.layout, observations=self.observations)
        os.chmod(parent, 0o755)
        self.observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid,
            readonly_mount=lambda path: path == self.source,
            permission_uid=lambda path, result: self._permission_uid(path, result),
        )
        os.link(self.expectation_path, self.expectation_path.with_name('extra-link'))
        with self.assertRaises(IdentityRefused):
            read_expectation(layout_root=self.layout, observations=self.observations)

    def test_expectation_owner_is_verified_from_descriptor_metadata(self) -> None:
        bad_observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid,
            readonly_mount=lambda path: path == self.source,
            permission_uid=lambda path, result: self.uid if path == self.expectation_path else self._permission_uid(path, result),
        )
        with self.assertRaises(IdentityRefused):
            read_expectation(layout_root=self.layout, observations=bad_observations)

    def test_marker_is_readable_contract_mode_and_refuses_writable_or_linked_marker(self) -> None:
        self.assertEqual(admit_fixture(self.expectation, layout_root=self.layout, observations=self.observations).run, self.run)
        self.marker_path.chmod(0o600)
        with self.assertRaises(IdentityRefused):
            self._admit()
        self.marker_path.chmod(0o644)
        os.link(self.marker_path, self.marker_path.with_name('extra-link'))
        with self.assertRaises(IdentityRefused):
            self._admit()

    def test_refuses_symlinked_fixed_marker_and_expectation_paths(self) -> None:
        marker = self.marker_path
        marker.unlink()
        marker_target = marker.with_name('marker-target.json')
        marker_target.write_text(json.dumps(self.marker_value), encoding='utf-8')
        os.chmod(marker_target, 0o644)
        marker.symlink_to(marker_target.name)
        with self.assertRaises(IdentityRefused):
            self._admit()
        marker.unlink()
        self._write_trusted_json(MARKER_PATH, self.marker_value, 0o644)
        expectation = self.expectation_path
        expectation.unlink()
        target = expectation.with_name('expectation-target.json')
        target.write_text(json.dumps(self.expected_value), encoding='utf-8')
        os.chmod(target, 0o644)
        expectation.symlink_to(target.name)
        with self.assertRaises(IdentityRefused):
            read_expectation(layout_root=self.layout, observations=self.observations)

    def test_marker_parent_must_be_fixed_root_mode_without_unsafe_writes(self) -> None:
        parent = self.marker_path.parent
        os.chmod(parent, 0o777)
        with self.assertRaises(IdentityRefused):
            self._admit()
        os.chmod(parent, 0o755)
        symlink = self.layout / 'run' / 'trowel-fixture-link'
        symlink.symlink_to(parent, target_is_directory=True)
        alternate = Path('/run/trowel-fixture-link') / 'identity.json'
        with self.assertRaises(IdentityRefused):
            admit_fixture(self.expectation, marker_path=alternate, layout_root=self.layout, observations=self.observations)

    def test_rejects_alternate_bus_and_wrong_socket_owner(self) -> None:
        for change in (
            {'userBusPath': f'/run/user/{self.uid}/alternate'},
            {'userBusPath': '/tmp/remote-bus'},
            {'systemBusPath': '/run/user/1000/system_bus_socket'},
        ):
            with self.subTest(change=change), self.assertRaises(IdentityRefused):
                parse_expectation({**self.expected_value, **change})
        permission_uid = self.observations.permission_uid
        self.observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid,
            readonly_mount=lambda _path: True,
            permission_uid=lambda path, result: self.uid + 500 if path == self._physical(Path(SYSTEM_BUS_PATH)) else permission_uid(path, result),
        )
        with self.assertRaisesRegex(IdentityRefused, 'fixture bus must be the fixed local socket owned by its bound user'):
            self._admit()

    def test_nonroot_source_owner_refuses_before_executor(self) -> None:
        permission_uid = self.observations.permission_uid
        for wrong_owner in (self.uid, self.uid + 500):
            with self.subTest(wrong_owner=wrong_owner):
                observations = GuestObservations(
                    machine_id=self.guest_machine,
                    boot_id=self.boot,
                    uid=self.uid,
                    readonly_mount=lambda path: path == self.source,
                    permission_uid=lambda path, result: wrong_owner if path == self.source else permission_uid(path, result),
                )
                calls: list[tuple[AdmittedFixture, str]] = []
                with self.assertRaisesRegex(IdentityRefused, 'fixture directory type or owner does not match its bound role'):
                    dispatch_after_admission(
                        'systemd', self.expectation,
                        lambda admitted, action: calls.append((admitted, action)),
                        layout_root=self.layout, observations=observations,
                    )
                self.assertEqual(calls, [])

    def test_rejects_symlink_ancestor_source_drift_writable_mount_and_boot_drift(self) -> None:
        source_parent = self.source.parent
        moved = source_parent.with_name('source-real')
        source_parent.rename(moved)
        source_parent.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(IdentityRefused):
            self._admit()
        source_parent.unlink()
        moved.rename(source_parent)
        self.source_file.chmod(0o600)
        self.source_file.write_text('modified\n', encoding='utf-8')
        self.source_file.chmod(0o444)
        with self.assertRaises(IdentityRefused):
            self._admit()
        self.source_file.chmod(0o600)
        self.source_file.write_text('export const accepted = true;\n', encoding='utf-8')
        self.source_file.chmod(0o444)
        self.observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid,
            readonly_mount=lambda _path: False,
            permission_uid=self.observations.permission_uid,
        )
        with self.assertRaises(IdentityRefused):
            self._admit()
        self.observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=str(uuid.uuid4()),
            uid=self.uid,
            readonly_mount=lambda _path: True,
            permission_uid=self.observations.permission_uid,
        )
        with self.assertRaises(IdentityRefused):
            self._admit()

    def test_dispatch_calls_exact_executor_only_after_complete_admission(self) -> None:
        calls: list[tuple[AdmittedFixture, str]] = []
        result = dispatch_after_admission(
            'systemd',
            self.expectation,
            lambda admitted, action: calls.append((admitted, action)) or 'accepted',
            layout_root=self.layout,
            observations=self.observations,
        )
        self.assertEqual(result, 'accepted')
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1], 'systemd')
        source_file = self.source / 'jobs.ts'
        source_file.chmod(0o600)
        source_file.write_text('tampered\n', encoding='utf-8')
        source_file.chmod(0o444)
        with self.assertRaises(IdentityRefused):
            dispatch_after_admission(
                'systemd', self.expectation,
                lambda admitted, action: calls.append((admitted, action)),
                layout_root=self.layout, observations=self.observations,
            )
        self.assertEqual(len(calls), 1)

    def test_rejects_socket_symlink_even_at_fixed_local_path(self) -> None:
        user_bus = self._physical(Path(self.expected_value['userBusPath']))
        user_bus.unlink()
        target = user_bus.with_name('bus-target')
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(target))
        self.__dict__.setdefault('_sockets', []).append((sock, target))
        user_bus.symlink_to(target.name)
        with self.assertRaises(IdentityRefused):
            self._admit()

    def test_rejects_store_output_overlap_and_symlinked_output_ancestor(self) -> None:
        with self.assertRaises(IdentityRefused):
            parse_expectation({**self.expected_value, 'outputPath': '/var/lib/trowel-store/child'})
        output_parent = self.output.parent
        moved = output_parent.with_name('output-parent-real')
        output_parent.rename(moved)
        output_parent.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(IdentityRefused):
            self._admit()

    def test_rejects_fixture_uid_drift(self) -> None:
        observations = GuestObservations(
            machine_id=self.guest_machine,
            boot_id=self.boot,
            uid=self.uid + 1,
            readonly_mount=lambda path: path == self.source,
            permission_uid=self._permission_uid,
        )
        with self.assertRaises(IdentityRefused):
            admit_fixture(self.expectation, layout_root=self.layout, observations=observations)

    def test_schema_requires_canonical_ids_and_rejects_path_overlap(self) -> None:
        for update in (
            {'run': 'not-a-uuid'},
            {'nonce': '00000000-0000-0000-0000-000000000001'},
            {'hostMachineId': 'host-machine'},
            {'allowedBootIds': ['boot-one']},
            {'sourcePath': '/mnt/accepted/../literal'},
            {'storePath': '/mnt/accepted/nested'},
        ):
            with self.subTest(update=update), self.assertRaises(IdentityRefused):
                parse_expectation({**self.expected_value, **update})
        with self.assertRaises(IdentityRefused):
            parse_marker({**self.marker_value, 'bootId': 'boot-one'})


if __name__ == '__main__':
    unittest.main()
