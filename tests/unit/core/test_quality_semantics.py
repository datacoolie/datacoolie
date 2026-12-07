from itertools import product

import pytest

from datacoolie.core.models.quality import QualityComposition, QualityPolicy, QualityProfile
from datacoolie.quality._semantics import CheckFact, RowCensus, compose_verdict, evaluate_policy


_P = "PASS"
_F = "FAIL"
_U = "UNDETERMINED"
_N = "NOT_APPLICABLE"

# Independent tables in the order PASS, FAIL, UNDETERMINED, NOT_APPLICABLE.
_TABLES = {
    "all": ((_P, _F, _U, _P), (_F, _F, _U, _F), (_U, _U, _U, _U), (_P, _F, _U, _N)),
    "any": ((_P, _P, _U, _P), (_P, _F, _U, _F), (_U, _U, _U, _U), (_P, _F, _U, _N)),
}


@pytest.mark.parametrize(("left", "right"), product(range(4), repeat=2))
@pytest.mark.parametrize("operator", ("all", "any"))
def test_composition_matches_independent_truth_table(operator, left, right):
    states = (_P, _F, _U, _N)
    tree = QualityComposition.parse({operator: ["a", "b"]})
    assert compose_verdict(tree, {"a": states[left], "b": states[right]}) == _TABLES[operator][left][right]


def test_nested_any_does_not_hide_an_unresolved_required_branch():
    tree = QualityComposition.parse({"any": ["a", {"all": ["b", "c"]}]})
    assert compose_verdict(tree, {"a": _P, "b": _F, "c": _U}) == _U


@pytest.mark.parametrize(("behavior", "group_verdict", "overall"), [
    ("allow_skip", "NOT_APPLICABLE", "NOT_EVALUATED"),
    ("reject", "FAIL", "FAIL"),
    ("undetermined", "UNDETERMINED", "UNDETERMINED"),
])
def test_zero_applicable_rows_use_the_group_policy_for_nonempty_scope(behavior, group_verdict, overall):
    profile = QualityProfile(name="p", checks=[{"name": "a", "type": "not_null", "column": "x"}])
    policy = QualityPolicy(
        name="policy", actions={"standalone": {"action": "report"}}, empty_selection="accept",
        row_groups=[{"name": "g", "composition": {"all": ["a"]}, "when_no_applicable": behavior}],
    )
    census = RowCensus(scope_rows=2, valid_rows=0, invalid_rows=0, not_applicable_rows=2,
                        undetermined_rows=0)
    result = evaluate_policy(
        profile, policy, {"a": CheckFact("a", "not_null", False, "NOT_APPLICABLE", census=census)},
        2, {"g": census},
    )
    assert result.groups[0].verdict == group_verdict
    assert result.groups[0].reason_code == "NO_APPLICABLE_ROWS"
    assert result.groups[0].census.invalid_row_rate is None
    assert result.overall_verdict == overall
