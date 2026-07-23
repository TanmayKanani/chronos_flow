import pytest

from chronosflow.enums import JobState
from chronosflow.exceptions import InvalidStateTransition
from chronosflow.state_machine import allowed_transitions, assert_transition


def test_expected_lifecycle_transitions_are_allowed() -> None:
    assert_transition(JobState.PENDING, JobState.RUNNING)
    assert_transition(JobState.RUNNING, JobState.FAILED)
    assert_transition(JobState.FAILED, JobState.RETRYING)
    assert_transition(JobState.RETRYING, JobState.RUNNING)
    assert_transition(JobState.RUNNING, JobState.SUCCEEDED)
    assert_transition(JobState.FAILED, JobState.DEAD)


def test_terminal_state_cannot_transition() -> None:
    with pytest.raises(InvalidStateTransition):
        assert_transition(JobState.SUCCEEDED, JobState.RUNNING)
    assert allowed_transitions(JobState.DEAD) == frozenset()
