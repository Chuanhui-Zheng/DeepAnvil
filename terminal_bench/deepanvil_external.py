"""
External (non-installed) Harbor adapter for DeepAnvil.

Use this when DeepAnvil is already built and available on PATH,
or when you want to point to a local debug build.

Usage:
    harbor run -d "terminal-bench/terminal-bench-2" \
        --agent-import-path "deepanvil_external:DeepAnvilExternalAgent" \
        -k 5

Environment variables:
    DEEPANVIL_BIN        Path to deepanvil binary (default: "deepanvil")
    DEEPANVIL_API_KEY   DeepSeek API key (also accepts DEEPANVIL_API_KEY or DEEPSEEK_API_KEY)
    DEEPANVIL_BASE_URL   API base URL (default: https://api.deepseek.com)
    DEEPANVIL_MODEL      Model name (default: deepseek-flash)
"""

import os
import shlex
import sys
from pathlib import Path

from harbor.agents.base import BaseAgent
from harbor.environments.base import BaseEnvironment
from harbor.models.agent.context import AgentContext


# Harbor also loads these adapters directly from terminal_bench/.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "eval"))
from source_home import api_key


def _load_api_key() -> str:
    return api_key() or ""


class DeepAnvilExternalAgent(BaseAgent):
    """Runs DeepAnvil headlessly via exec against the Harbor environment."""

    @staticmethod
    def name() -> str:
        return "deepanvil"

    def version(self) -> str | None:
        return None

    async def setup(self, environment: BaseEnvironment) -> None:
        pass

    async def run(
        self,
        instruction: str,
        environment: BaseEnvironment,
        context: AgentContext,
    ) -> None:
        deepanvil_bin = os.environ.get("DEEPANVIL_BIN", "deepanvil")

        # The instruction travels in a variable, not in the command line, where
        # a task's `pkill -f` could match it and kill the run (issue #126); the
        # shell unsets it so DeepAnvil and its tools do not inherit it. The key
        # takes the same path (#178): out of every argv, where a task listing
        # processes would see it, and handed to deepanvil alone, whose own tools
        # never inherit it.
        cmd = (
            'deepanvil_instruction="$DEEPANVIL_INSTRUCTION"; unset DEEPANVIL_INSTRUCTION; '
            'deepanvil_key="$DEEPSEEK_API_KEY"; unset DEEPSEEK_API_KEY; '
            "printf '%s' \"$deepanvil_instruction\" |"
            ' DEEPSEEK_API_KEY="$deepanvil_key"'
            f" {shlex.quote(deepanvil_bin)} exec"
            f" --mode full-auto"
            f" --output-format jsonl"
        )

        result = await environment.exec(
            cmd,
            env={"DEEPANVIL_INSTRUCTION": instruction, "DEEPSEEK_API_KEY": _load_api_key()},
        )
