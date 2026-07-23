from __future__ import annotations

from .enums import JobState
from .exceptions import InvalidStateTransition


_ALLOWED: dict[JobState, set[JobState]] = {
    JobState.PENDING: {JobState.RUNNING, JobState.CANCELLED},
    JobState.RUNNING: {JobState.SUCCEEDED, JobState.FAILED},
    JobState.FAILED: {JobState.RETRYING, JobState.DEAD},
    JobState.RETRYING: {JobState.RUNNING, JobState.CANCELLED},
    JobState.SUCCEEDED: set(),
    JobState.DEAD: set(),
    JobState.CANCELLED: set(),
}


def assert_transition(source: JobState, target: JobState) -> None:
    if target not in _ALLOWED[source]:
        raise InvalidStateTransition(f"cannot transition {source.value} -> {target.value}")


def allowed_transitions(state: JobState) -> frozenset[JobState]:
    return frozenset(_ALLOWED[state])
