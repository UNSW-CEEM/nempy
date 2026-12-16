"""The lower bound on fast start units in mode four.

Over mode four the minimum loading requirement falls linearly from min_loading
to zero. Many units have a mode four of zero length, for which the fraction
completed is 0/0. Their lower bound is zero, the same as for any other unit that
has completed mode four. Holding them at min_loading instead forced, for example,
LNGS2 to 160 MW at 2024/07/03 11:00:00, when NEMDE dispatched it at 39.4 MW.
"""

import pandas as pd
import pytest

from nempy.spot_market_backend.unit_constraints import fast_start_mode_four_constraints


@pytest.mark.parametrize('time_in_end_mode, mode_four_length, expected', [
    (0.0, 0.0, 0.0),  # zero length mode four
    (0.0, 10.0, 160.0),  # just entered
    (5.0, 10.0, 80.0),  # half way
    (10.0, 10.0, 0.0),  # complete
])
def test_mode_four_lower_bound(time_in_end_mode, mode_four_length, expected):
    profile = pd.DataFrame({
        'unit': ['A'], 'dispatch_type': ['generator'], 'end_mode': [4],
        'time_in_end_mode': [time_in_end_mode], 'mode_four_length': [mode_four_length],
        'min_loading': [160.0]})
    constraints = fast_start_mode_four_constraints(profile)
    assert constraints['min'].tolist() == pytest.approx([expected])
