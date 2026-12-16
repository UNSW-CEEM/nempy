"""Fast start units are committed only above NEMDE's fast start threshold.

NEMDE starts a fast start unit that is in mode zero when its dispatch in the
first, unconstrained, run is greater than the FastStartThreshold given in the
NEMDE case file (0.005 MW). Comparing against zero instead commits units on
solver noise: a first run dispatch of 1.9e-28 MW was seen to commit a unit and
move a regional price by $8.49.
"""

from pathlib import Path

import pandas as pd
import pytest

from nempy.historical_inputs import xml_cache
from nempy.historical_inputs.units import UnitData

TEST_FILES = Path(__file__).resolve().parent / 'test_files'


def test_fast_start_threshold_is_read_from_nemde_file():
    manager = xml_cache.XMLCacheManager(str(TEST_FILES))
    # tests/test_files/NEMSPDOutputs_2019010913800.loaded
    manager.load_interval('2019/01/09 15:30:00')
    assert manager.get_fast_start_threshold() == 0.005


def end_mode_after_first_run(dispatch, current_mode=0):
    profiles = pd.DataFrame({
        'unit': ['A'], 'current_mode': [current_mode], 'time_in_current_mode': [0.0],
        'mode_one_length': [10.0], 'mode_two_length': [5.0], 'mode_three_length': [5.0],
        'mode_four_length': [5.0], 'min_loading': [40.0]})
    unconstrained_dispatch = pd.DataFrame({
        'unit': ['A'], 'service': ['energy'], 'dispatch': [dispatch]})
    updated = UnitData._update_modes(profiles, unconstrained_dispatch, fast_start_threshold=0.005)
    return updated['end_mode'].iloc[0]


@pytest.mark.parametrize('dispatch', [0.0, 1.9e-28, 1e-6, 0.005])
def test_unit_in_mode_zero_is_not_committed_at_or_below_threshold(dispatch):
    assert end_mode_after_first_run(dispatch) == 0


@pytest.mark.parametrize('dispatch', [0.0051, 1.0, 40.0])
def test_unit_in_mode_zero_is_committed_above_threshold(dispatch):
    assert end_mode_after_first_run(dispatch) == 1


def test_threshold_does_not_decommit_a_unit_already_started():
    assert end_mode_after_first_run(0.0, current_mode=1) == 1
