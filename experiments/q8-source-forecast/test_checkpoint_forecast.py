import unittest

from checkpoint_forecast import (
    Checkpoint, CheckpointProgress, CheckpointSnapshot, CounterFrame, next_periodic_trigger,
    refine_checkpoint_forecast,
)


class CheckpointForecastTest(unittest.TestCase):
    def setUp(self):
        self.frames = {
            t: CounterFrame(t, t, 1100 * (t // 20) + 10 * min(t % 20, 10)
                            + 100 * max(t % 20 - 10, 0), "allocation")
            for t in range(60)
        }
        self.snapshots = {
            59: CheckpointSnapshot(59, [
                Checkpoint(trigger, trigger + 1, True, 1)
                for trigger in (0, 20, 40)
            ])
        }

    def test_forecasts_the_next_checkpoint_phase_from_two_completed_cycles(self):
        # At 60 a new checkpoint starts. The donor rates are 10 for 10 s then 100 for 5 s.
        self.assertEqual(refine_checkpoint_forecast(
            60, self.frames, self.snapshots, tick=59, issued_at=59), 50)

    def test_queued_checkpoint_does_not_reset_periodic_phase(self):
        self.assertEqual(next_periodic_trigger([0, 20, 40, 61], 20), 80)

    def test_recovers_new_phase_after_a_timer_restart(self):
        self.assertEqual(next_periodic_trigger([0, 20, 40, 54, 74, 94, 116], 20), 134)

    def test_disregards_old_phase_without_recent_support(self):
        self.assertEqual(next_periodic_trigger([0, 20, 94, 116], 20), 136)

    def test_ignores_checkpoint_information_published_after_issuance(self):
        future = CheckpointSnapshot(60, [Checkpoint(0, 1, True, 1)])
        snapshots = {**self.snapshots, 59: future}
        self.assertEqual(refine_checkpoint_forecast(
            60, self.frames, snapshots, tick=59, issued_at=59), 60)

    def test_new_allocation_does_not_borrow_the_previous_cycles(self):
        frames = {**self.frames, 59: CounterFrame(59, 59, 5, "replacement")}
        self.assertEqual(refine_checkpoint_forecast(
            60, frames, self.snapshots, tick=59, issued_at=59), 60)

    def test_ack_progress_prefers_the_comparable_donor(self):
        frames = {
            t: CounterFrame(t, t, 100 * min(t, 20) + 10 * max(0, t - 20), "allocation")
            for t in range(46)
        }
        snapshots = {45: CheckpointSnapshot(45, [
            Checkpoint(0, 1, True, 1),
            Checkpoint(20, 21, True, 1),
            Checkpoint(40, None, False, None),
        ])}
        past = {0: [CheckpointProgress(4, {"join": (0, 2)})],
                20: [CheckpointProgress(24, {"join": (2, 2)})]}
        progress = {**past, 40: [CheckpointProgress(44, {"join": (0, 2)})]}
        self.assertEqual(refine_checkpoint_forecast(
            60, frames, snapshots, tick=45, issued_at=45, task_progress=progress), 80)
        late = {**past, 40: [CheckpointProgress(46, {"join": (0, 2)})]}
        self.assertEqual(refine_checkpoint_forecast(
            60, frames, snapshots, tick=45, issued_at=45, task_progress=late), 35)
