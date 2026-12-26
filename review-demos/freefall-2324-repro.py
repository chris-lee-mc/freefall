import asyncio
import inspect

from freefall.commands import parse_line
from freefall.safety.gate import SafetyGate


class Broken:
    async def decide(self, questions, **kwargs):
        raise RuntimeError("simulated decider outage")


async def main():
    asked = []

    async def confirm(command, verdict):
        asked.append(verdict)
        return False

    supports_opt_in = "risk_confirm_on_failure" in inspect.signature(SafetyGate).parameters
    preference = {"risk_confirm_on_failure": True} if supports_opt_in else {}
    gate = SafetyGate(Broken(), platform="macos", live=True, confirm=confirm, confirmations=False, **preference)
    verdict = await gate.check(parse_line("click 500 300"), None, "Task: open the weather app")
    result = len(asked), verdict.action
    print(f"opt_in_supported={supports_opt_in} confirmation_requests={result[0]} verdict={result[1]}")
    assert result == (1, "deny"), result


asyncio.run(main())
