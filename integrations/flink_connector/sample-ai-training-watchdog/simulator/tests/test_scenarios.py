# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import unittest

from watchdog_sim.scenarios import GRPO_SCENARIOS, SCENARIOS, Run


def run_to(run: Run, steps: int) -> list[dict]:
    events = []
    for i in range(steps):
        events.extend(run.tick(i * 1000))
    return events


class ScenarioTest(unittest.TestCase):
    def test_runs_are_deterministic(self):
        for scenario in SCENARIOS:
            self.assertEqual(run_to(Run(scenario, 1), 60), run_to(Run(scenario, 1), 60))

    def test_sft_steps_report_every_rank(self):
        steps = [e for e in run_to(Run("healthy", 1), 10) if e["type"] == "train_step"]
        self.assertEqual(len(steps), 80)
        self.assertTrue(all(e["world_size"] == 8 for e in steps))

    def test_rollback_restores_checkpoint_and_disables_fault(self):
        run = Run("bad_lr", 1)
        run_to(run, run.spike_at + 10)
        run.on_command({"action": "ROLLBACK", "arg": "100"})
        self.assertEqual((run.step, run.attempt, run.faults_enabled), (100, 2, False))
        losses = [e["metrics"]["loss"] for e in run_to(run, 20) if e["type"] == "train_step"]
        self.assertLess(max(losses), 1.0)

    def test_rollback_ignores_an_earlier_attempt_or_a_non_step(self):
        run = Run("bad_lr", 1)
        run_to(run, run.spike_at + 10)
        run.on_command({"action": "ROLLBACK", "arg": "100", "attempt": 1})
        run_to(run, 5)
        state = (run.step, run.attempt)
        self.assertEqual(run.on_command({"action": "ROLLBACK", "arg": "100", "attempt": 1}),
                         "ignored: ROLLBACK is for attempt 1, and the run is on attempt 2")
        self.assertEqual(run.on_command({"action": "ROLLBACK", "arg": "1e2", "attempt": 2}),
                         "ignored: ROLLBACK argument '1e2' is not a step")
        self.assertEqual((run.step, run.attempt), state)
        run.on_command({"action": "ROLLBACK", "arg": "100", "attempt": 2})
        self.assertEqual((run.step, run.attempt), (100, 3))

    def test_rollback_restores_the_newest_checkpoint_at_or_before_its_step(self):
        # Flink sends the spike's step - 2; the run picks its own checkpoint, as the trainer does.
        run = Run("bad_lr", 1)
        run_to(run, run.spike_at + 10)
        self.assertEqual(run.on_command({"action": "ROLLBACK", "arg": str(run.spike_at - 2), "attempt": 1}),
                         "rolled back to checkpoint step 100 with a lower learning rate")
        run_to(run, 5)
        self.assertEqual(run.on_command({"action": "ROLLBACK", "arg": "49", "attempt": 2}),
                         "rolled back to checkpoint step 0 with a lower learning rate")
        self.assertEqual((run.step, run.attempt, run.checkpoints), (0, 3, []))

    def test_rollback_in_grpo_changes_nothing(self):
        run = Run("reward_hacking", 1)
        run_to(run, 10)
        self.assertEqual(run.on_command({"action": "ROLLBACK", "arg": "5", "attempt": 1}),
                         "ignored: ROLLBACK applies to SFT, and the run is in grpo")
        self.assertEqual((run.step, run.attempt, run.done), (10, 1, False))

    def test_stop_ends_run(self):
        run = Run("reward_hacking", 1)
        run.on_command({"action": "STOP", "arg": "100"})
        self.assertEqual(run.tick(0), [])

    def test_grpo_runs_emit_no_rank_events(self):
        for scenario in GRPO_SCENARIOS:
            self.assertTrue(all("rank" not in e for e in run_to(Run(scenario, 1), 40)))

    def test_heldout_reward_follows_the_active_grader_in_each_telemetry_mode(self):
        for mode in ("light", "realistic", "production"):
            for scenario in GRPO_SCENARIOS:
                with self.subTest(mode=mode, scenario=scenario):
                    run = Run(scenario, 1, telemetry=mode, world_size=1)
                    for step in (20, 240):
                        run.step = step - 1
                        metrics = next(e["metrics"] for e in run.tick(1000 * step) if e["type"] == "eval")
                        score, accuracy = metrics["heldout_reward"], metrics["exec_accuracy"]
                        self.assertTrue(0 <= score <= 1)
                        if scenario == "healthy_grpo":
                            self.assertEqual(score, accuracy)
                        elif step < run.hack_at:
                            self.assertLess(score, accuracy)
                        else:
                            self.assertGreater(score, accuracy)

    def test_advise_is_noted_and_changes_nothing(self):
        run = Run("healthy_grpo", 1)
        run_to(run, 50)
        outcome = run.on_command({"action": "ADVISE", "arg": "40"})
        self.assertEqual(outcome, "noted: held-out accuracy declining since GRPO step 40; no action")
        self.assertEqual((run.step, run.attempt, run.done, run.faults_enabled), (50, 1, False, True))
        self.assertTrue(run.tick(0))

    def test_paid_but_wrong(self):
        """rl_step's paid_but_wrong_rate, which Flink's detector watches: 0 for the honest grader;
        for the lenient one, 0 until hacking sets in, then well past the detector's 0.15."""
        def steps(run: Run) -> list[dict]:
            metrics = [e["metrics"] for e in run_to(run, run.max_steps) if e["type"] == "rl_step"]
            for m in metrics:
                self.assertTrue(0 <= m["exec_match"] <= 1)
                self.assertTrue(0 <= m["paid_but_wrong_rate"] <= m["reward"])
            return metrics

        honest = steps(Run("healthy_grpo", 1))
        self.assertTrue(all(m["paid_but_wrong_rate"] == 0 and m["exec_match"] == m["reward"] for m in honest))
        for index in range(1, 21):
            run = Run("reward_hacking", index)
            rate = [m["paid_but_wrong_rate"] for m in steps(run)]
            self.assertTrue(all(r == 0 for r in rate[: run.hack_at - 1]))
            self.assertGreater(min(rate[run.hack_at + 29 : run.hack_at + 39]), 0.25)


if __name__ == "__main__":
    unittest.main()
