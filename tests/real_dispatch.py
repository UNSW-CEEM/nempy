"""Dispatch a real historical interval, for tests/test_real_dispatch.py.

Not a test module. Run as a script it solves one interval several times in one
process and prints the energy prices of each solve::

    python real_dispatch.py <mms database> <nemde cache folder> <interval> <repeats>

It is run in a separate process because a faulty CBC build can kill the
interpreter, which would otherwise take the whole pytest run down with it.
"""

import faulthandler
import json
import sqlite3
import sys

from nempy import markets
from nempy.historical_inputs import loaders, mms_db, xml_cache, units, demand, \
    interconnectors, constraints

RESULT_PREFIX = 'RESULT '


def dispatch_interval(raw_inputs_loader, interval):
    """Build and dispatch the market for an interval, using every nempy feature
    that examples/all_features_example_except_basslink.py uses."""
    raw_inputs_loader.set_interval(interval)
    unit_inputs = units.UnitData(raw_inputs_loader)
    interconnector_inputs = interconnectors.InterconnectorData(raw_inputs_loader)
    constraint_inputs = constraints.ConstraintData(raw_inputs_loader)
    demand_inputs = demand.DemandData(raw_inputs_loader)

    unit_info = unit_inputs.get_unit_info()
    market = markets.SpotMarket(market_regions=['QLD1', 'NSW1', 'VIC1', 'SA1', 'TAS1'],
                                unit_info=unit_info)

    volume_bids, price_bids = unit_inputs.get_processed_bids()
    market.set_unit_volume_bids(volume_bids)
    market.set_unit_price_bids(price_bids)

    violation_prices = constraint_inputs.get_constraint_violation_prices()

    unit_bid_limit = unit_inputs.get_unit_bid_availability()
    market.set_unit_bid_capacity_constraints(
        unit_bid_limit, violation_cost=violation_prices['unit_capacity'])

    unit_uigf_limit = unit_inputs.get_unit_uigf_limits()
    market.set_unconstrained_intermittent_generation_forecast_constraint(
        unit_uigf_limit, violation_cost=violation_prices['uigf'])

    ramp_rates = unit_inputs.get_bid_ramp_rates()
    scada_ramp_rates = unit_inputs.get_scada_ramp_rates()
    fast_start_profiles = unit_inputs.get_fast_start_profiles_for_dispatch()
    market.set_unit_ramp_rate_constraints(
        ramp_rates, scada_ramp_rates, fast_start_profiles,
        run_type="fast_start_first_run", violation_cost=violation_prices['ramp_rate'])

    unit_inputs.add_fcas_trapezium_constraints()
    fcas_availability = unit_inputs.get_fcas_max_availability()
    market.set_fcas_max_availability(
        fcas_availability, violation_cost=violation_prices['fcas_max_avail'])
    fcas_profile_cost = violation_prices['fcas_profile']
    regulation_trapeziums = unit_inputs.get_fcas_regulation_trapeziums()
    market.set_energy_and_regulation_capacity_constraints(
        regulation_trapeziums, violation_cost=fcas_profile_cost)
    scada_ramp_rates = unit_inputs.get_scada_ramp_rates(inlude_initial_output=True)
    market.set_joint_ramping_constraints_reg(
        scada_ramp_rates, fast_start_profiles, run_type="fast_start_first_run",
        violation_cost=fcas_profile_cost)
    contingency_trapeziums = unit_inputs.get_contingency_services()
    market.set_joint_capacity_constraints(contingency_trapeziums, violation_cost=fcas_profile_cost)

    interconnectors_definitions = interconnector_inputs.get_interconnector_definitions()
    loss_functions, interpolation_break_points = \
        interconnector_inputs.get_interconnector_loss_model()
    market.set_interconnectors(interconnectors_definitions)
    market.set_interconnector_losses(loss_functions, interpolation_break_points)

    fcas_requirements = constraint_inputs.get_fcas_requirements()
    generic_cost = constraint_inputs.get_violation_costs()
    market.set_fcas_requirements_constraints(fcas_requirements, violation_cost=generic_cost)
    generic_rhs = constraint_inputs.get_rhs_and_type_excluding_regional_fcas_constraints()
    market.set_generic_constraints(generic_rhs, violation_cost=generic_cost)
    market.link_units_to_generic_constraints(constraint_inputs.get_unit_lhs())
    market.link_interconnectors_to_generic_constraints(constraint_inputs.get_interconnector_lhs())

    regional_demand = demand_inputs.get_operational_demand()
    market.set_demand_constraints(
        regional_demand, violation_cost=violation_prices['regional_demand'])

    market.set_tie_break_constraints(violation_prices['tiebreak'])

    # First dispatch, without fast start constraints, to make the commitment decisions.
    market.dispatch()
    dispatch = market.get_unit_dispatch()

    fast_start_profiles = unit_inputs.get_fast_start_profiles_for_dispatch(dispatch)
    cols = ['unit', 'end_mode', 'time_in_end_mode', 'mode_two_length', 'mode_four_length',
            'min_loading']
    market.set_fast_start_constraints(
        fast_start_profiles.loc[:, cols], violation_cost=violation_prices['fast_start'])

    ramp_rates = unit_inputs.get_bid_ramp_rates()
    scada_ramp_rates = unit_inputs.get_scada_ramp_rates()
    cols = ['unit', 'end_mode', 'time_since_end_of_mode_two', 'min_loading']
    fsp = fast_start_profiles.loc[:, cols]
    market.set_unit_ramp_rate_constraints(
        ramp_rates, scada_ramp_rates, fsp,
        run_type="fast_start_second_run", violation_cost=violation_prices['ramp_rate'])
    scada_ramp_rates = unit_inputs.get_scada_ramp_rates(inlude_initial_output=True)
    market.set_joint_ramping_constraints_reg(
        scada_ramp_rates, fsp, run_type="fast_start_second_run",
        violation_cost=fcas_profile_cost)

    # Final dispatch, with the over constrained dispatch re-run if AEMO used it.
    if constraint_inputs.is_over_constrained_dispatch_rerun():
        market.dispatch(allow_over_constrained_dispatch_re_run=True,
                        energy_market_floor_price=-1000.0,
                        energy_market_ceiling_price=violation_prices['voll'],
                        fcas_market_ceiling_price=1000.0)
    else:
        market.dispatch(allow_over_constrained_dispatch_re_run=False)
    return market


def main(database, nemde_cache, interval, repeats):
    # Puts a traceback on stderr if the solver kills the process.
    faulthandler.enable()
    con = sqlite3.connect(database)
    raw_inputs_loader = loaders.RawInputsLoader(
        nemde_xml_cache_manager=xml_cache.XMLCacheManager(nemde_cache),
        market_management_system_database=mms_db.DBManager(connection=con))
    for _ in range(repeats):
        market = dispatch_interval(raw_inputs_loader, interval)
        prices = market.get_energy_prices().set_index('region')['price'].to_dict()
        print(RESULT_PREFIX + json.dumps(prices), flush=True)
    con.close()


if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]))
