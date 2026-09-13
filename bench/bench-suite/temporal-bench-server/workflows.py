"""Temporal workflow and activity definitions - isolated for sandbox."""

from temporalio import workflow, activity

@activity.defn
async def step_activity(payload: str) -> str:
    return payload

@workflow.defn
class BenchWorkflow:
    @workflow.run
    async def run(self, steps: int) -> dict:
        for i in range(steps):
            await workflow.execute_activity(
                step_activity,
                f"step_{i}_done",
                start_to_close_timeout=30,
            )
        return {"status": "completed", "steps": steps}

@workflow.defn
class SignalWorkflow:
    def __init__(self):
        self.signals = []
        self.target = 0

    @workflow.run
    async def run(self, num_signals: int) -> dict:
        self.target = num_signals
        await workflow.wait_condition(lambda: len(self.signals) >= self.target)
        for i in range(num_signals):
            await workflow.execute_activity(
                step_activity,
                f"signal_{i}",
                start_to_close_timeout=30,
            )
        return {"status": "completed", "signals": num_signals}

    @workflow.signal
    async def add_signal(self, data: str) -> None:
        self.signals.append(data)
