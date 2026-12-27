"""Offline regression for the effective interconnector type supplied by the loader."""

from unittest import TestCase
from unittest.mock import Mock

import pandas as pd

from nempy.historical_inputs.interconnectors import InterconnectorData


def interconnector_data(connector, ic_type, *, with_bids):
    # Synthetic shares and limits deliberately differ from the legacy override.
    loader = Mock()
    loader.get_interconnector_constraint_parameters.return_value = pd.DataFrame(
        [
            (connector, ic_type, 0.42, 480.0, 590.0, 1.0, 0.001),
            ("NSW1-QLD1", "REGULATED", 0.63, 900.0, 800.0, 1.0, 0.002),
        ],
        columns=["INTERCONNECTORID", "ICTYPE", "FROMREGIONLOSSSHARE", "IMPORTLIMIT",
                 "EXPORTLIMIT", "LOSSCONSTANT", "LOSSFLOWCOEFFICIENT"],
    )
    loader.get_interconnector_definitions.return_value = pd.DataFrame(
        [(connector, "TAS1", "VIC1"), ("NSW1-QLD1", "NSW1", "QLD1")],
        columns=["INTERCONNECTORID", "REGIONFROM", "REGIONTO"],
    )
    # Historical link metadata can outlive the market classification.
    loader.get_market_interconnectors.return_value = pd.DataFrame(
        [
            (connector, "forward", "TAS1", "VIC1", 1.0, 0.98, 1, 590.0),
            (connector, "reverse", "VIC1", "TAS1", 0.99, 1.0, -1, 480.0),
        ],
        columns=["INTERCONNECTORID", "LINKID", "FROMREGION", "TOREGION",
                 "FROM_REGION_TLF", "TO_REGION_TLF", "LHSFACTOR", "MAXCAPACITY"],
    )
    bids = [(connector, "VIC1", 570.0), (connector, "TAS1", 450.0)]
    loader.get_market_interconnector_link_bid_availability.return_value = pd.DataFrame(
        bids if with_bids else [],
        columns=["interconnector", "to_region", "availability"],
    )
    loader.get_regional_loads.return_value = pd.DataFrame(
        [("TAS1", 800.0, 800.0, 0.0)],
        columns=["REGIONID", "INITIALSUPPLY", "TOTALDEMAND", "DEMANDFORECAST"],
    )
    loader.get_interconnector_loss_parameters.return_value = pd.DataFrame(
        [(connector, "TAS1", 0.01)],
        columns=["INTERCONNECTORID", "REGIONID", "DEMANDCOEFFICIENT"],
    )
    loader.get_interconnector_loss_segments.return_value = pd.DataFrame(
        [(connector, 1, 20.0), ("NSW1-QLD1", 1, 25.0)],
        columns=["INTERCONNECTORID", "LOSSSEGMENT", "MWBREAKPOINT"],
    )
    return InterconnectorData(loader)


class TestBasslinkLossShare(TestCase):
    def check_links(self, connector, ic_type, expected, *, with_bids):
        data = interconnector_data(connector, ic_type, with_bids=with_bids)
        model, _ = data.get_interconnector_loss_model()
        columns = ["interconnector", "link", "from_region_loss_share"]
        actual = model[columns].itertuples(index=False, name=None)
        # Count rows as well as comparing shares, including the unrelated regulated link.
        self.assertCountEqual(actual, expected + [("NSW1-QLD1", "NSW1-QLD1", 0.63)])

    def test_market_basslink_overrides_both_directions(self):
        self.check_links("T-V-MNSP1", "MNSP", [
            ("T-V-MNSP1", "forward", 1.0),
            ("T-V-MNSP1", "reverse", 1.0),
        ], with_bids=True)

    def test_market_basslink_without_bid_rows(self):
        # Hold classification fixed so bid presence cannot stand in for ICTYPE.
        self.check_links("T-V-MNSP1", "MNSP", [
            ("T-V-MNSP1", "forward", 1.0),
            ("T-V-MNSP1", "reverse", 1.0),
        ], with_bids=False)

    def test_regulated_basslink_uses_supplied_share_without_market_bids(self):
        self.check_links("T-V-MNSP1", "REGULATED", [("T-V-MNSP1", "T-V-MNSP1", 0.42)], with_bids=False)

    def test_other_market_interconnector_keeps_its_share(self):
        self.check_links("OTHER", "MNSP", [
            ("OTHER", "forward", 0.42),
            ("OTHER", "reverse", 0.42),
        ], with_bids=True)
