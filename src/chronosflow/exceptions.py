class ChronosFlowError(Exception):
    """Base error for the package."""


class InvalidStateTransition(ChronosFlowError):
    pass


class BackpressureError(ChronosFlowError):
    pass


class TaskNotRegistered(ChronosFlowError):
    pass


class JobNotFound(ChronosFlowError):
    pass


class InvalidCronExpression(ChronosFlowError):
    pass


class EngineNotRunning(ChronosFlowError):
    pass


class EngineShuttingDown(ChronosFlowError):
    pass
