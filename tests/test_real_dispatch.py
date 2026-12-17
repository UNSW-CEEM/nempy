"""Dispatch a real, full size NEM interval repeatedly.

The rest of the suite solves small synthetic markets, which do not show up a
faulty CBC build. On this interval, with mip 1.17.6 or 2.0.2 on Windows:

- cbcbox 2.931 to 2.937 kill the Python process with an access violation, on
  Python 3.10 to 3.13, somewhere within ten solves in one process.
- cbcbox 2.929 (the pinned build) and mip 1.16rc0 solve it every time.
- cbcbox 2.929 rejects CBC's 'lpMethod' parameter, and nempy then reports every
  dispatch as infeasible, so that parameter must not be set.

The inputs are the sample database in the repository root (one interval,
2024/07/10 12:05:00) and the NEMDE file for the same interval, zipped in
tests/test_files.
"""

import json
import shutil
import sqlite3
import subprocess
import sys
import zipfile
from importlib import metadata
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).resolve().parent
SAMPLE_DATABASE = TESTS_DIR.parent / 'market_management_system.db'
NEMDE_FILE_ZIP = TESTS_DIR / 'test_files' / 'NEMSPDOutputs_2024071009700.zip'
INTERVAL = '2024/07/10 12:05:00'
REPEATS = 10
RESULT_PREFIX = 'RESULT '


def installed_solver_versions():
    versions = []
    for package in ('mip', 'cbcbox', 'cffi'):
        try:
            versions.append('{} {}'.format(package, metadata.version(package)))
        except metadata.PackageNotFoundError:
            versions.append('{} not installed'.format(package))
    return ', '.join(versions)


@pytest.fixture(scope='module')
def real_dispatch_run(tmp_path_factory):
    """Solve the interval REPEATS times in one separate process."""
    work_dir = tmp_path_factory.mktemp('real_dispatch')
    database = work_dir / 'market_management_system.db'
    shutil.copy(SAMPLE_DATABASE, database)
    nemde_cache = work_dir / 'nemde_cache'
    with zipfile.ZipFile(NEMDE_FILE_ZIP) as archive:
        archive.extractall(nemde_cache)
    return subprocess.run(
        [sys.executable, str(TESTS_DIR / 'real_dispatch.py'), str(database), str(nemde_cache),
         INTERVAL, str(REPEATS)],
        capture_output=True, text=True, timeout=3600)


def solved_prices(run):
    return [json.loads(line[len(RESULT_PREFIX):]) for line in run.stdout.splitlines()
            if line.startswith(RESULT_PREFIX)]


def test_real_interval_solves_repeatedly_without_crashing(real_dispatch_run):
    solves = len(solved_prices(real_dispatch_run))
    assert real_dispatch_run.returncode == 0, (
        'Dispatch process exited with code {} after {} of {} solves ({}).\n{}'.format(
            real_dispatch_run.returncode, solves, REPEATS, installed_solver_versions(),
            real_dispatch_run.stderr[-3000:]))
    assert solves == REPEATS


def test_real_interval_energy_prices_match_nemde(real_dispatch_run):
    prices = solved_prices(real_dispatch_run)
    assert len(prices) == REPEATS, 'Only {} of {} solves finished ({}).\n{}'.format(
        len(prices), REPEATS, installed_solver_versions(), real_dispatch_run.stderr[-3000:])
    with sqlite3.connect(SAMPLE_DATABASE) as con:
        # ROP is the regional price before any price scaling by AEMO.
        historical = dict(con.execute(
            'select REGIONID, ROP from DISPATCHPRICE where SETTLEMENTDATE = ?', (INTERVAL,)))
    assert len(historical) == 5
    for solve_prices in prices:
        assert solve_prices == pytest.approx(historical, abs=0.01)
