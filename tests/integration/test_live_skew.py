"""SK19–25: genuine three- and five-node TCP labs."""

import pytest

from scripts.verify_live_skew import SkewScenario
from test_live_faults import Lab


@pytest.mark.parametrize("size",[3,5])
def test_sk19_sk25_real_live_clock_skew(tmp_path,monkeypatch,size):
    monkeypatch.setenv("FTB_ENABLE_FAULTS","1")
    lab=Lab(tmp_path,size)
    try:
        lab.start_all()
        SkewScenario(lab).run()
    except BaseException as exc:
        exc.add_note(lab.diagnostic())
        raise
    finally:
        lab.close()
