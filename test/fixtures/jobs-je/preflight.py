from __future__ import annotations

import json
import sys
from pathlib import Path

from identity_guard import IdentityRefused, admit_fixture, read_expectation


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    if arguments != ['preflight']:
        print('refused: unsupported fixed JE fixture action', file=sys.stderr)
        return 2
    try:
        expectation = read_expectation()
        admitted = admit_fixture(expectation)
    except (IdentityRefused, OSError, UnicodeError, json.JSONDecodeError) as error:
        print(f'refused: {error}', file=sys.stderr)
        return 1
    print(json.dumps({
        'status': 'admitted',
        'run': admitted.run,
        'machineId': admitted.machine_id,
        'bootId': admitted.boot_id,
        'fixtureUid': admitted.fixture_uid,
        'sourcePath': str(admitted.source_path),
        'storePath': str(admitted.store_path),
        'outputPath': str(admitted.output_path),
    }, sort_keys=True))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
