"""The manual SDK workflow serves one chosen mode, its guards stay counted, and the probe header states its manual run."""

import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[4]
CI_DIR = Path(__file__).resolve().parents[2]
LOCK = ROOT / ".github/workflows/sdk-lock.yml"
SPEC = importlib.util.spec_from_file_location("modes_runner", CI_DIR / "run.py")
RUN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUN)

MODES = ("lock", "direct_feedback", "controlled_network_preflight",
         "controlled_network_matrix", "public_smoke", "resource_measurement")


def jobs():
    source = LOCK.read_text(encoding="utf-8")
    starts = list(re.finditer(r"^  ([A-Za-z_][A-Za-z0-9_-]*):\s*$", source, re.MULTILINE))
    jobs_start = source.find("jobs:\n")
    return {match[1]: source[match.end():starts[index + 1].start() if index + 1 < len(starts) else len(source)]
            for index, match in enumerate(starts) if match.start() > jobs_start}


def named_steps(source):
    starts = list(re.finditer(r"^(?:  )?    - name: (.+)$", source, re.MULTILINE))
    return {match[1]: source[match.end():starts[index + 1].start() if index + 1 < len(starts) else len(source)]
            for index, match in enumerate(starts)}


def steps(job):
    starts = list(re.finditer(r"^      - (?:name: (.+)|uses: (.+))$", job, re.MULTILINE))
    return [(item[1] or item[2], job[item.end():starts[index + 1].start() if index + 1 < len(starts) else len(job)])
            for index, item in enumerate(starts)]


def step_script(job, name):
    step = named_steps(job)[name]
    block = re.search(r"^ {8}run: \|\n((?:          .*(?:\n|$))+)", step, re.MULTILINE)
    if block:
        return textwrap.dedent(block[1])
    quoted = re.search(r"^ {8}run: '(.*)'\s*$", step, re.MULTILINE)
    if quoted:
        return quoted[1] + "\n"
    plain = re.search(r"^ {8}run: (.*)$", step, re.MULTILINE)
    if not plain:
        raise AssertionError("step is missing a run line: " + name)
    return plain[1] + "\n"


class ModeInputTests(unittest.TestCase):
    def test_one_choice_input_replaces_the_boolean_flags(self):
        workflow = LOCK.read_text(encoding="utf-8")
        header = workflow.split("\njobs:\n", 1)[0]
        inputs = header.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
        self.assertEqual(re.findall(r"^  ([a-z_]+):", inputs, re.MULTILINE), ["workflow_dispatch"])
        self.assertIn("permissions:\n  contents: read\n", header)
        block = re.search(r"^      mode:\n((?:        [^\n]*\n)+)", inputs, re.MULTILINE)[1]
        self.assertIn("        type: choice\n", block)
        self.assertIn("        default: lock\n", block)
        self.assertEqual(re.findall(r"^          - (\w+)$", block, re.MULTILINE), list(MODES))
        for old in ("direct_feedback", "controlled_network_preflight", "controlled_network_matrix",
                    "public_smoke", "resource_measurement"):
            self.assertNotIn("      " + old + ":", inputs)

    def test_every_job_serves_one_named_mode_and_the_validation_job_serves_all(self):
        jobs_by_name = jobs()
        self.assertIn("validate", jobs_by_name)
        self.assertNotIn("    if:", jobs_by_name["validate"])
        served = {}
        for name, body in jobs_by_name.items():
            if name == "validate":
                continue
            gate = next((line for line in body.splitlines() if line.startswith("    if:")), "")
            match = re.fullmatch(r"    if: \$\{\{ inputs\.mode == '([a-z_]+)' \}\}", gate)
            self.assertIsNotNone(match, name + " does not name one mode")
            self.assertIn(match[1], MODES, name)
            served.setdefault(match[1], []).append(name)
        self.assertEqual(sorted(served), sorted(MODES))

    def test_the_revision_format_is_checked_once_before_any_checkout(self):
        jobs_by_name = jobs()
        checked = [name for name, body in jobs_by_name.items()
                   if "Validate the reviewed source revision before checkout" in body]
        self.assertEqual(checked, ["validate"])
        validate = jobs_by_name["validate"]
        step = named_steps(validate)["Validate the reviewed source revision before checkout"]
        self.assertIn("SOURCE_REVISION: ${{ inputs.source_revision }}", step)
        self.assertIn("[[ $SOURCE_REVISION =~ ^[0-9a-f]{40}$ ]]", step)
        self.assertNotIn("checkout@", validate)
        for name, body in jobs_by_name.items():
            if name == "validate":
                continue
            self.assertNotIn("Validate the reviewed source revision before checkout", body, name)
            if "checkout@" in body:
                self.assertIn('test "$(git rev-parse HEAD)" = "$SOURCE_REVISION"', body, name)
            if name in ("public-smoke-server", "public-smoke-client"):
                self.assertIn("needs: public-smoke-build", body, name)
            elif name == "public-smoke-build":
                self.assertIn("needs: [validate, public-smoke-plan]", body, name)
            else:
                self.assertIn("needs: validate", body, name)

    def test_every_workflow_unittest_call_goes_through_the_counted_guard(self):
        for path in sorted((ROOT / ".github/workflows").glob("*.yml")):
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if "-m unittest" in line:
                    self.assertIn("workspace.py counted ", line, f"{path.name}:{number}")

    def test_the_iroh_paths_header_states_the_manual_run_at_transport_updates(self):
        header = (ROOT / ".github/workflows/iroh-paths.yml").read_text(encoding="utf-8").split("\nname:", 1)[0]
        self.assertIn("by hand", header)
        self.assertIn("transport update", header)


class SdkLockGuardsTests(unittest.TestCase):
    def test_network_tool_preflight_is_owned_by_its_mode_and_unprivileged(self):
        probe = jobs()["controlled-network-tools"]
        self.assertIn("if: ${{ inputs.mode == 'controlled_network_preflight' }}", probe)
        self.assertIn("needs: validate", probe)
        self.assertIn("runs-on: ubuntu-latest", probe)
        self.assertIn("timeout-minutes: 2", probe)
        self.assertIn("ref: ${{ inputs.source_revision }}", probe)
        self.assertLess(probe.index("Checkout tool preflight source"), probe.index("Verify checked-out source revision"))
        self.assertLess(probe.index("Verify checked-out source revision"), probe.index("preflight.py --source"))
        self.assertIn("if: always()", probe)
        for forbidden in ("sudo", "apt-get", "cargo ", "ip netns"):
            self.assertNotIn(forbidden, probe)
        spec = importlib.util.spec_from_file_location("network_probe_policy", ROOT / ".github/ci/policy.py")
        policy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(policy)
        selected = policy.select([".github/probes/nat-topology/quic/product/preflight.py"])
        self.assertEqual(selected["suites"], ["ci_policy"])
        self.assertEqual(selected["targets"], [])

    def test_controlled_network_matrix_fetches_full_history_and_confirms_origin_before_build(self):
        job = jobs()["controlled-network-matrix"]
        self.assertIn("if: ${{ inputs.mode == 'controlled_network_matrix' }}", job)
        self.assertIn("needs: validate", job)
        self.assertIn("fetch-depth: 0", job)
        build = job.index("Compile normal products")
        self.assertIn('git for-each-ref --contains="$SOURCE_REVISION"', job[:build])
        self.assertIn("refs/remotes/origin/", job[:build])
        self.assertIn('test "$(git rev-parse HEAD)" = "$SOURCE_REVISION"', job[:build])

    def test_group_input_is_a_closed_choice_passed_only_to_the_phase_step(self):
        workflow = LOCK.read_text(encoding="utf-8")
        header = workflow.split("\njobs:\n", 1)[0]
        block = re.search(r"^      controlled_network_group:\n((?:        [^\n]*\n)+)", header, re.MULTILINE)[1]
        self.assertIn("        type: choice\n", block)
        self.assertEqual(re.findall(r"^          - (\w+)$", block, re.MULTILINE),
                         ["base", "nat", "faults", "punch", "mapped", "shifted", "chain", "peer"])
        self.assertIn("base, nat, faults, punch, mapped, shifted, chain or peer", header)
        self.assertIn("        default: base\n", block)
        phase_step = dict(steps(jobs()["controlled-network-matrix"]))["Run the bounded privileged phase (the only step using sudo)"]
        self.assertIn("MATRIX_GROUP: ${{ inputs.controlled_network_group }}", phase_step)
        self.assertIn('--group "$MATRIX_GROUP"', phase_step)
        self.assertEqual(jobs()["controlled-network-matrix"].count("controlled_network_group"), 1)
        phase = (ROOT / ".github/probes/nat-topology/quic/product/runtime/phase.py").read_text(encoding="utf-8")
        self.assertIn('parser.add_argument("--group", choices=sorted(GROUPS), default="base")', phase)

    def test_owned_paths_map_to_the_ordinary_policy_job_without_unknown_ownership(self):
        spec = importlib.util.spec_from_file_location("modes_policy", ROOT / ".github/ci/policy.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        for path in (".github/probes/nat-topology/run.sh", ".github/probes/nat-topology/quic/product/runtime/phase.py",
                     ".github/probes/nat-topology/quic/product/runtime/tests/phase_tests.py",
                     ".github/workflows/sdk-lock.yml", ".github/workflows/iroh-paths.yml", ".github/ci/run.py"):
            with self.subTest(path=path):
                selected = module.select([path])
                self.assertEqual(selected["suites"], ["ci_policy"])
                self.assertEqual(selected["targets"], [])
                self.assertFalse(selected["selection"]["full"])


class MatrixJobTests(unittest.TestCase):
    def setUp(self):
        self.job = jobs()["controlled-network-matrix"]

    def test_job_is_fail_closed_bounded_and_privileged_only_in_one_step(self):
        self.assertIn("    runs-on: ubuntu-latest\n", self.job)
        self.assertIn("    timeout-minutes: 90\n", self.job)
        self.assertNotIn("continue-on-error", self.job)
        for forbidden in ("apt-get", "apt ", "pip install", "curl ", "wget", "dpkg", "modprobe", "sysctl", "iptables"):
            self.assertNotIn(forbidden, self.job)
        ordered = steps(self.job)
        names = [name for name, _ in ordered]
        expected = ["Checkout the exact reviewed source", "Verify checked-out source revision"]
        self.assertEqual(names[:2], expected)
        privileged = [name for name, body in ordered if "sudo" in body]
        self.assertEqual(privileged, ["Run the bounded privileged phase (the only step using sudo)"])
        self.assertEqual(names.index(privileged[0]), len(names) - 2)
        phase_step = dict(ordered)[privileged[0]]
        self.assertEqual(phase_step.count("sudo"), 2)
        self.assertIn("runtime/phase.py", phase_step)
        self.assertIn('--source "$SOURCE_REVISION"', phase_step)
        self.assertIn("timeout-minutes: 22", phase_step)
        for name, body in ordered[:2]:
            self.assertNotIn("sudo", body)
        checkout = dict(ordered)[expected[0]]
        self.assertIn("ref: ${{ inputs.source_revision }}", checkout)
        self.assertIn("persist-credentials: false", checkout)
        self.assertIn('test "$(git rev-parse HEAD)" = "$SOURCE_REVISION"', dict(ordered)[expected[1]])
        upload = ordered[-1][1]
        self.assertIn("if: always()", upload)
        self.assertIn("if-no-files-found: error", upload)


class RevisionGateTests(unittest.TestCase):
    CHECKOUT_JOBS = ("resolve", "direct-feedback", "controlled-network-tools", "controlled-network-matrix",
                     "public-smoke-plan", "public-smoke-build", "public-smoke-server", "public-smoke-client",
                     "resource-budget")

    def setUp(self):
        self.isolated = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repository = Path(self.temporary.name)
        for arguments in (["init", "-q"], ["config", "user.name", "ci-fixture"],
                          ["config", "user.email", "ci-fixture@example.invalid"],
                          ["commit", "--allow-empty", "-m", "ci fixture"],
                          ["update-ref", "refs/remotes/origin/main", "HEAD"]):
            subprocess.run(["git", *arguments], cwd=self.repository, check=True, env=self.isolated,
                           capture_output=True, text=True, timeout=30)
        self.head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=self.repository, check=True,
                                   env=self.isolated, capture_output=True, text=True, timeout=30).stdout.strip()
        self.other = "f" * 40 if self.head != "f" * 40 else "0" * 40

    def run_gate(self, script, revision):
        environment = {**self.isolated, "HOME": str(self.repository), "SOURCE_REVISION": revision}
        return subprocess.run(["bash", "-e", "-c", script], cwd=self.repository,
                              capture_output=True, text=True, timeout=30, env=environment)

    def test_shared_validation_accepts_only_exact_40_hex_revisions(self):
        validation = step_script(jobs()["validate"], "Validate the reviewed source revision before checkout")
        self.assertEqual(self.run_gate(validation, self.head).returncode, 0)
        for malformed in ("develop", "a" * 39, "b" * 41, "g" * 40, "", "A" * 40, "a" * 40 + "\n"):
            with self.subTest(revision=malformed):
                self.assertEqual(self.run_gate(validation, malformed).returncode, 1)

    def test_every_checkout_job_verifies_the_checked_out_revision(self):
        for name in self.CHECKOUT_JOBS:
            with self.subTest(job=name):
                verification = step_script(jobs()[name], "Verify checked-out source revision")
                self.assertEqual(self.run_gate(verification, self.head).returncode, 0)
                self.assertEqual(self.run_gate(verification, self.other).returncode, 1)

    def test_controlled_network_matrix_verification_tracks_origin_containment(self):
        script = step_script(jobs()["controlled-network-matrix"], "Verify checked-out source revision")
        self.assertEqual(self.run_gate(script, self.head).returncode, 0)
        subprocess.run(["git", "update-ref", "-d", "refs/remotes/origin/main"], cwd=self.repository,
                       check=True, env=self.isolated, capture_output=True, timeout=30)
        self.assertEqual(self.run_gate(script, self.head).returncode, 1)
        self.assertEqual(subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=self.repository,
                                        capture_output=True, timeout=30).returncode, 0)


class FeedbackWorkflowTests(unittest.TestCase):
    def test_process_feedback_mode_is_owned_narrow_and_never_resolves_locks(self):
        selected = RUN.POLICY.select([".github/workflows/sdk-lock.yml"])
        self.assertTrue(selected["selection"]["ci_policy"])
        self.assertFalse(selected["selection"]["rust"])
        jobs_by_name = jobs()
        resolve = jobs_by_name["resolve"]
        feedback = jobs_by_name["direct-feedback"]
        self.assertIn("if: ${{ inputs.mode == 'lock' }}", resolve)
        self.assertIn("cargo generate-lockfile", resolve)
        self.assertIn("if: ${{ inputs.mode == 'direct_feedback' }}", feedback)
        self.assertIn("uses: ./.github/actions/prepare-sources", feedback)
        self.assertIn('resolve_only: "false"', feedback)
        self.assertIn("cargo fmt --manifest-path crates/shaar-ygg-core/Cargo.toml -- --check", feedback)
        self.assertIn("python -I .github/ci/run.py process-feedback", feedback)
        self.assertNotIn("cargo generate-lockfile", feedback)
        self.assertNotIn("cargo fmt --all", feedback)
        self.assertNotIn("cargo test -p", feedback)
        self.assertIn("workspace.py counted python -I -X utf8 -m unittest discover -s .github/scripts/tests", feedback)


class ResourceBudgetWorkflowTests(unittest.TestCase):
    def test_report_requires_rows_and_every_budget_to_pass(self):
        good = json.dumps({"rows": [{"name": "a", "ok": True}, {"name": "b", "ok": True}]})
        self.assertEqual(RUN.check_resource_report(good), 2)
        for report in ({"rows": []}, {}, {"rows": [{"name": "a", "ok": True}, {"name": "b", "ok": False}]},
                       {"rows": [{"name": "a"}]}):
            with self.subTest(report=report), self.assertRaises(ValueError):
                RUN.check_resource_report(json.dumps(report))

    def test_measurement_cases_are_ignored_by_the_process_inventory(self):
        for case in RUN.RESOURCE_CASES:
            self.assertFalse(case.rsplit("::", 1)[-1].startswith("real_"))
            self.assertNotIn(case, RUN.PROCESS_CASES)

    def test_measurement_mode_is_a_choice_and_loopback_only(self):
        workflow = LOCK.read_text(encoding="utf-8")
        header = workflow.split("\njobs:\n", 1)[0]
        block = re.search(r"^      mode:\n((?:        [^\n]*\n)+)", header, re.MULTILINE)[1]
        self.assertIn("          - resource_measurement\n", block)
        job = jobs()["resource-budget"]
        gate = next(line for line in job.splitlines() if line.startswith("    if:"))
        self.assertEqual(gate, "    if: ${{ inputs.mode == 'resource_measurement' }}")
        self.assertIn("needs: validate", job)
        self.assertIn("runs-on: ubuntu-latest", job)
        self.assertIn("ref: ${{ inputs.source_revision }}", job)
        self.assertIn("timeout-minutes: 16", job)
        self.assertIn("run.py resource-build", job)
        self.assertIn("run.py resource-run", job)
        for forbidden in ("sudo", "continue-on-error", "curl ", "ip netns"):
            self.assertNotIn(forbidden, job)


if __name__ == "__main__":
    unittest.main()
