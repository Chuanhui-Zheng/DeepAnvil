"""Unit tests for the repo-fix harness's parsing and agent invocation.

Run with: python3 -m unittest scripts/eval/test_repo_task.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

import repo_task  # noqa: E402
from tui_harness import Tmux, TuiFixture  # noqa: E402

NEXTEST_OUTPUT = """
        PASS [   0.353s] (1/3) Chuanhui Zheng::acp_daemon model_read_file_uses_local_disk
        FAIL [   0.233s] (2/3) Chuanhui Zheng::acp_daemon endpoint_is_private_singleton
        PASS [   0.101s] (3/3) deepanvil-runtime server::tests::unit_level_test
"""


class AuthHomeTest(unittest.TestCase):
    def test_reads_auth_from_a_deepanvil_only_home(self):
        with tempfile.TemporaryDirectory() as home, patch.dict(os.environ, {"HOME": home}, clear=True):
            deepanvil = Path(home) / ".deepanvil"
            deepanvil.mkdir()
            (deepanvil / "auth.json").write_text('{"DEEPSEEK_API_KEY":"fixture-key"}', encoding="utf-8")
            self.assertEqual(repo_task.api_key(), "fixture-key")
            deepanvil = Path(home) / ".deepanvil"
            external = Path(home) / "external"
            external.mkdir()
            os.symlink(external, deepanvil)
            (external / "auth.json").write_text('{"DEEPSEEK_API_KEY":"external-fixture"}', encoding="utf-8")
            self.assertEqual(repo_task.api_key(), "external-fixture")
            deepanvil.unlink()
            os.symlink(deepanvil, deepanvil)
            self.assertEqual(repo_task.api_key(), "fixture-key")
            deepanvil.unlink()
            deepanvil.mkdir()
            (deepanvil / "auth.json").write_text('{"DEEPSEEK_API_KEY":"legacy-fixture"}', encoding="utf-8")
            self.assertEqual(repo_task.api_key(), "legacy-fixture")
            for name in (".deepanvil-home", "migrated-from-deepanvil.json"):
                marker = deepanvil / name
                marker.touch()
                self.assertEqual(repo_task.api_key(), "fixture-key")
                marker.unlink()


    def test_precedence_and_exact_scan_from_custom_home(self):
        with tempfile.TemporaryDirectory() as directory:
            temp = Path(directory)
            home, artifacts = temp / "private-home", temp / "artifacts"
            home.mkdir()
            artifacts.mkdir()
            key = "test-only-exact-scan-value"
            (home / "auth.json").write_text(json.dumps({"DEEPSEEK_API_KEY": key}), encoding="utf-8")
            (artifacts / "artifact.txt").write_text(key, encoding="utf-8")
            env = {"HOME": directory, "DEEPANVIL_HOME": str(home), "DEEPANVIL_HOME": str(temp / "unused")}
            with patch.dict(os.environ, env, clear=True):
                self.assertEqual(repo_task.api_key(), key)
                os.environ.update(DEEPANVIL_API_KEY="deepanvil-env", DEEPANVIL_API_KEY="deepanvil-env", DEEPSEEK_API_KEY="deepseek-env")
                self.assertEqual(repo_task.api_key(), "deepanvil-env")
                os.environ["DEEPANVIL_API_KEY"] = " "
                self.assertEqual(repo_task.api_key(), "deepanvil-env")
                del os.environ["DEEPANVIL_API_KEY"]
                self.assertEqual(repo_task.api_key(), "deepseek-env")
            scanner = Path(__file__).resolve().parent / "capability" / "tools" / "scan_secrets.py"
            result = subprocess.run([sys.executable, str(scanner), "--json", str(artifacts)],
                                    env=env, capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 1, result.stderr)
            payload = json.loads(result.stdout)
            self.assertEqual(payload["exact_key_hits"], [str(artifacts / "artifact.txt")])
            self.assertTrue(payload["exact_key_checked"])
            result = subprocess.run([sys.executable, str(scanner), "--json", str(artifacts)],
                                    env={"HOME": directory}, capture_output=True, text=True, check=True)
            self.assertIn("Exact-key scan unavailable", result.stderr)
            self.assertFalse(json.loads(result.stdout)["exact_key_checked"])


@unittest.skipUnless(shutil.which("tmux"), "requires tmux")
class TuiEnvironmentTest(unittest.TestCase):
    def test_private_server_and_launched_tui_strip_host_provider_environment(self):
        excluded = {
            "DEEPANVIL_HOME": "/unused-deepanvil-home", "DEEPANVIL_API_KEY": "unused-deepanvil-key",
            "DEEPSEEK_API_KEY": "unused-deepseek-key", "OPENAI_API_KEY": "unused-openai-key",
            "ANTHROPIC_BASE_URL": "unused-anthropic-url", "NODE_OPTIONS": "unused-option",
        }
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            with patch.dict(os.environ, {**excluded, "EVAL_TEST_PASSTHROUGH": "kept"}):
                binary = out / "env-fixture"
                observed = out / "observed.json"
                checked = sorted({*excluded, "DEEPANVIL_HOME", "EVAL_TEST_PASSTHROUGH"})
                binary.write_text(
                    f"#!{sys.executable}\n"
                    "import json, os, sys\n"
                    "if sys.argv[1] != 'trust':\n"
                    f"    with open({str(observed)!r}, 'w') as output:\n"
                    f"        json.dump({{k: os.environ[k] for k in {checked!r} if k in os.environ}}, output)\n",
                    encoding="utf-8",
                )
                binary.chmod(0o755)
                fixture = TuiFixture(binary, out)
                self.addCleanup(shutil.rmtree, fixture.base, True)
                self.addCleanup(fixture.provider.wait, 5)
                self.addCleanup(fixture.close)
                tmux = Tmux(f"deepanvil-env-test-{uuid.uuid4().hex}")
                self.addCleanup(tmux.stop)
                tmux.start()
                server_env = tmux.call("show-environment", "-g")
                for name in excluded:
                    self.assertNotIn(f"{name}=", server_env)
                    # A pane can still introduce overrides after the server starts.
                    tmux.call("set-environment", "-g", name, "injected-in-pane")
                pane = tmux.window("deepanvil", [sys.executable, str(fixture.launcher)])
                deadline = time.monotonic() + 10
                while tmux.alive(pane) and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(observed.is_file(), tmux.call("capture-pane", "-p", "-t", pane))
                actual = json.loads(observed.read_text(encoding="utf-8"))
                self.assertEqual(actual["DEEPANVIL_HOME"], str(fixture.home))
                self.assertEqual(actual["DEEPSEEK_API_KEY"], "mock")
                self.assertEqual(actual["EVAL_TEST_PASSTHROUGH"], "kept")
                self.assertTrue((excluded.keys() - {"DEEPSEEK_API_KEY"}).isdisjoint(actual))



class NextestParsingTest(unittest.TestCase):
    def test_a_failing_nextest_test_is_named_by_its_test_not_its_counter(self):
        self.assertEqual(repo_task.failing_tests(NEXTEST_OUTPUT), {"endpoint_is_private_singleton"})

    def test_passing_nextest_tests_count_as_passing(self):
        self.assertEqual(
            repo_task.passing_tests(NEXTEST_OUTPUT), {"model_read_file_uses_local_disk"}
        )

    def test_libtest_output_still_parses(self):
        output = "test alpha ... ok\ntest beta ... FAILED\n"
        self.assertEqual(repo_task.passing_tests(output), {"alpha"})
        self.assertEqual(repo_task.failing_tests(output), {"beta"})


class AgentCommandTest(unittest.TestCase):
    def test_the_prompt_never_reaches_a_shell(self):
        # A commit message with shell syntax, a newline, and CJK text.
        prompt = "fix `rm -rf ~` and $(id)\nsecond line 中文"
        command, stdin = repo_task.agent_invocation(
            prompt, Path("/tmp/tree"), None, "/w", binary="/build dir/target/release/deepanvil"
        )
        self.assertIn("'/build dir/target/release/deepanvil' exec", command[-1])
        self.assertNotIn(prompt, " ".join(command))
        self.assertNotIn("$(id)", " ".join(command))
        self.assertEqual(stdin, prompt)


class ProbeEnvironmentTest(unittest.TestCase):
    def test_mock_probe_builders_strip_host_deepanvil_settings(self):
        import ast
        from source_home import isolated_env

        probes = sorted(Path(__file__).parent.glob("*_probe.py"))
        probes += [Path(__file__).parent / name for name in ("command_contract.py", "prompt_contract.py", "fault_injection.py")]
        hostile = {"DEEPANVIL_API_KEY": "host-key", "DEEPANVIL_BASE_URL": "http://host.invalid", "DEEPANVIL_MODEL": "host-model"}
        required = {"acp_param_probe.py", "daemon_probe.py", "exit_code_probe.py", "mcp_probe.py",
                    "session_recovery_probe.py", "storage_retention_probe.py", "task_recovery_probe.py", "workflow_probe.py"}
        with patch.dict(os.environ, hostile):
            for path in probes:
                tree = ast.parse(path.read_text())
                builders = [node for node in ast.walk(tree) if isinstance(node, ast.Assign)
                            and any(isinstance(target, ast.Name) and target.id == "env" for target in node.targets)
                            and isinstance(node.value, ast.Call)
                            and (isinstance(node.value.func, ast.Name) and node.value.func.id in ("dict", "isolated_env"))]
                if path.name in required:
                    self.assertTrue(builders, f"no environment builder checked in {path.name}")
                for builder in builders:
                    with self.subTest(probe=path.name, line=builder.lineno):
                        namespace = {"os": os, "isolated_env": isolated_env}
                        exec(compile(ast.Module(body=[builder], type_ignores=[]), str(path), "exec"), namespace)
                        self.assertTrue(hostile.keys().isdisjoint(namespace["env"]))


if __name__ == "__main__":
    unittest.main()
