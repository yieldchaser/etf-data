"""Regression tests for the site-audit fixes (market data splice, flow z-score floor)."""
import json
import subprocess
from pathlib import Path

from conviction.markets_history import repair_index_splices

ROOT = Path(__file__).resolve().parent.parent


def test_index_splice_is_rescaled_onto_the_newer_base():
    # DAX-style join: old series near 30,000, new one near 1,000 from the next month
    monthly = [["1987-10", 32966.0], ["1987-11", 30477.0], ["1987-12", 1005.0], ["1988-01", 936.0]]
    out = repair_index_splices(monthly, "dax")
    assert out[2][1] == 1005.0 and out[3][1] == 936.0          # newer data untouched
    assert abs(out[1][1] - 1005.0) < 1e-6                      # splice month return = 0
    assert abs(out[0][1] / out[1][1] - 32966.0 / 30477.0) < 1e-6   # older returns preserved


def test_real_moves_and_single_glitches_are_not_treated_as_splices():
    crash = [["2008-09", 100.0], ["2008-10", 70.0], ["2008-11", 65.0]]
    assert repair_index_splices(crash, "x") == crash
    glitch = [["2020-01", 100.0], ["2020-02", 1.0], ["2020-03", 101.0], ["2020-04", 102.0]]   # reverts
    assert repair_index_splices(glitch, "x") == glitch


def _node(expr):
    js = f"const m=require('./docs/flow-ui.js');console.log(JSON.stringify({expr}));"
    return json.loads(subprocess.check_output(["node", "-e", js], cwd=ROOT, text=True))


def test_tiny_dollar_flows_do_not_read_as_two_sigma_shocks():
    # a fund with a few thousand dollars of flow a day, then a $30k creation
    prior = [{"flow": v} for v in [2000, -3000, 0, 5000, -1000, 0, 4000, -2000, 1000, 0]]
    z = _node(f"m.priorOnlyZScore({json.dumps(prior + [{'flow': 30000}])}, {len(prior)}, 30)")
    assert abs(z) < 0.5
    # a real $5M creation still stands out
    z_big = _node(f"m.priorOnlyZScore({json.dumps(prior + [{'flow': 5000000}])}, {len(prior)}, 30)")
    assert z_big > 10
