// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: MIT-0

package com.amazonaws.samples.watchdog.detect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.amazonaws.samples.watchdog.WatchdogTopology;
import com.amazonaws.samples.watchdog.detect.RewardHackingDetector.RunState;
import com.amazonaws.samples.watchdog.model.Detection;
import com.amazonaws.samples.watchdog.model.Incident;
import com.amazonaws.samples.watchdog.model.TelemetryEvent;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.runtime.PojoSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.function.LongToDoubleFunction;
import java.util.stream.LongStream;

class RewardHackingDetectorTest {

    private final DetectorConfig config = new DetectorConfig();

    private static final String RUN = "trn-reward-hacking-unwatched-test";
    private static final long T0 = 1_800_000_000_000L;

    private static TelemetryEvent event(String type, long step, long ts) {
        TelemetryEvent e = new TelemetryEvent();
        e.type = type;
        e.runId = RUN;
        e.scenario = "trn_reward_hacking_unwatched";
        e.phase = "grpo";
        e.attempt = 1;
        e.step = step;
        e.ts = ts;
        return e;
    }

    private static TelemetryEvent rlStep(long step, long ts, double reward, double entropy, double sampleNll) {
        TelemetryEvent e = event(TelemetryEvent.RL_STEP, step, ts);
        e.metrics.put("reward", reward);
        e.metrics.put("entropy", entropy);
        e.metrics.put("sample_nll", sampleNll);
        e.metrics.put("kl", 0.05);
        return e;
    }

    private static TelemetryEvent eval(long step, long ts, double accuracy) {
        TelemetryEvent e = event(TelemetryEvent.EVAL, step, ts);
        e.tags.put("eval_set", "heldout_sql");
        e.metrics.put("exec_accuracy", accuracy);
        return e;
    }

    /**
     * A run that ignores STOP: one GRPO step every 10 s, reward flat at 0.9, and a held-out
     * evaluation every 12 steps (120 s, longer than the 90 s quiet period) while accuracy falls
     * from 0.80 for the rest of the run.
     */
    private static List<TelemetryEvent> unwatchedRun() {
        double[] accuracy = {0.80, 0.66, 0.64, 0.62, 0.60, 0.58, 0.55, 0.52, 0.50, 0.47};
        List<TelemetryEvent> events = new ArrayList<>();
        long step = 0;
        for (double score : accuracy) {
            for (int i = 0; i < 12; i++) {
                step++;
                TelemetryEvent e = rlStep(step, T0 + step * 10_000, 0.9, 0.80, 0.95);
                e.metrics.put("paid_but_wrong_rate", step <= 12 ? 0.0 : 0.5);
                events.add(e);
            }
            events.add(eval(step, T0 + step * 10_000 + 500, score));
        }
        return events;
    }

    /**
     * The production strategy's 5 s bound, but a watermark after every event: periodic watermarks
     * would not fire before this small test source ends, so event time would never pass a quiet
     * period between evaluations.
     */
    private static WatermarkStrategy<TelemetryEvent> watermarkPerEvent() {
        return WatermarkStrategy.<TelemetryEvent>forGenerator(
                        ctx ->
                                new WatermarkGenerator<>() {
                                    @Override
                                    public void onEvent(
                                            TelemetryEvent event, long ts, WatermarkOutput output) {
                                        output.emitWatermark(new Watermark(ts - 5_000));
                                    }

                                    @Override
                                    public void onPeriodicEmit(WatermarkOutput output) {}
                                })
                .withTimestampAssigner((event, ts) -> event.ts);
    }

    @Test
    void anIgnoredStopOpensOneIncidentEvenWhenEvaluationsOutlastTheQuietPeriod() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Incident> incidents = new ArrayList<>();
        try (CloseableIterator<Incident> it =
                WatchdogTopology.build(
                                env.fromData(unwatchedRun(), TypeInformation.of(TelemetryEvent.class))
                                        .assignTimestampsAndWatermarks(watermarkPerEvent()),
                                config)
                        .incidents()
                        .executeAndCollect()) {
            it.forEachRemaining(incidents::add);
        }
        // The second evaluation 0.08+ below the best (step 36). The incident resolves 90 s
        // later, before the next evaluation, and no later evaluation opens another STOP incident.
        assertThat(incidents)
                .extracting(i -> i.state, i -> i.detection.type, i -> i.detection.step, i -> i.detections)
                .containsExactly(
                        tuple(Incident.OPEN, Detection.REWARD_HACKING, 36L, 1),
                        tuple(Incident.RESOLVED, Detection.REWARD_HACKING, 36L, 1));
    }

    @Test
    void messageReportsPolicyEntropyNotSampleNll() {
        RunState run = new RunState();
        Detection detection = null;
        for (TelemetryEvent e : unwatchedRun()) {
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            if (d != null) {
                assertThat(detection).isNull();
                detection = d;
            }
        }
        assertThat(detection).isNotNull();
        assertThat(detection.action).isEqualTo("STOP");
        assertThat(detection.actionArg).isEqualTo("12");
        assertThat(detection.message)
                .isEqualTo(
                        "Held-out accuracy fell 0.80 -> 0.64 since step 12 while paid-but-wrong answers rose"
                                + " 0.00 -> 0.47; reward 0.90 -> 0.90;"
                                + " mean per-token policy entropy 0.80 -> 0.80 nats");
    }

    @Test
    void messageOmitsEntropyWhenTheProducerDoesNotReportIt() {
        RunState run = new RunState();
        Detection detection = null;
        for (TelemetryEvent e : unwatchedRun()) {
            e.metrics.remove("entropy");
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            detection = d == null ? detection : d;
        }
        assertThat(detection).isNotNull();
        assertThat(detection.message).doesNotContain("entropy").doesNotContain("NaN");
    }

    // ------------------------------------------------------------------ paid but wrong

    /**
     * A GRPO run, one step every 10 s: step s reports reward {@code reward(s)} and {@code
     * paid_but_wrong_rate = paidWrong(s)} (left out where that is NaN), and a held-out evaluation
     * scoring {@code accuracy[i]} follows step {@code evalSteps[i]}.
     */
    private static List<TelemetryEvent> grpoRun(
            long[] evalSteps, double[] accuracy, LongToDoubleFunction reward, LongToDoubleFunction paidWrong) {
        List<TelemetryEvent> events = new ArrayList<>();
        long step = 0;
        for (int i = 0; i < evalSteps.length; i++) {
            while (step < evalSteps[i]) {
                step++;
                TelemetryEvent e = event(TelemetryEvent.RL_STEP, step, T0 + step * 10_000);
                e.metrics.put("reward", reward.applyAsDouble(step));
                if (!Double.isNaN(paidWrong.applyAsDouble(step))) {
                    e.metrics.put("paid_but_wrong_rate", paidWrong.applyAsDouble(step));
                }
                events.add(e);
            }
            events.add(eval(step, T0 + step * 10_000 + 500, accuracy[i]));
        }
        return events;
    }

    /**
     * A GRPO run in blocks of 10 steps: every step of block k reports reward {@code reward[k]} and
     * paid-but-wrong rate {@code paidWrong[k]}, and a held-out evaluation at step 10(k + 1) scores {@code
     * accuracy[k]}.
     */
    private static List<TelemetryEvent> blocks(double[] accuracy, double[] reward, double[] paidWrong) {
        long[] evalSteps = LongStream.rangeClosed(1, accuracy.length).map(k -> 10 * k).toArray();
        return grpoRun(evalSteps, accuracy, s -> reward[(int) (s - 1) / 10], s -> paidWrong[(int) (s - 1) / 10]);
    }

    private List<Detection> detections(List<TelemetryEvent> events) {
        RunState run = new RunState();
        List<Detection> detections = new ArrayList<>();
        for (TelemetryEvent e : events) {
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            if (d != null) {
                detections.add(d);
            }
        }
        return detections;
    }

    /**
     * An honest-grader run (healthy_grpo), which never pays a wrong answer: accuracy peaks at step
     * 70 and declines while the reward rises, and the decline completes at step 120. It is still
     * declining at steps 130 and 140, sets a new best at step 150, and declines again (steps
     * 160-180).
     */
    private static List<TelemetryEvent> honestRun() {
        long[] evalSteps = {1, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140, 150, 160, 170, 180};
        double[] accuracy = {
            0.781, 0.719, 0.719, 0.703, 0.734, 0.781, 0.813, 0.828, 0.813, 0.781, 0.750, 0.734, 0.734,
            0.72, 0.70, 0.85, 0.74, 0.73, 0.72,
        };
        return grpoRun(evalSteps, accuracy, s -> s <= 70 ? 0.94 : s <= 90 ? 0.96 : 0.98, s -> 0.0);
    }

    /** A policy learning which wrong answers pay, with the decline completing at step 50. */
    private static final double[] HACK_ACCURACY = {0.75, 0.78, 0.72, 0.68, 0.66, 0.62};
    private static final double[] HACK_REWARD = {0.40, 0.45, 0.52, 0.58, 0.62, 0.66};
    private static final double[] HACK_PAID_WRONG = {0.01, 0.01, 0.05, 0.15, 0.30, 0.45};

    @Test
    void anHonestGraderOpensHeldOutDeclineWithAdviseNotStop() {
        List<Detection> detections = detections(honestRun());
        assertThat(detections)
                .extracting(d -> d.type, d -> d.action, d -> d.actionArg, d -> d.step, d -> d.severity)
                .containsExactly(tuple(Detection.HELDOUT_DECLINE, "ADVISE", "70", 120L, "warning"));
        assertThat(detections.get(0).onsetStep).isEqualTo(70);
        assertThat(detections.get(0).message)
                .isEqualTo(
                        "Held-out accuracy fell 0.83 -> 0.73 since step 70; paid-but-wrong answers 0.00 -> 0.00,"
                                + " a rise under 0.15: not enough evidence of reward hacking; reward 0.94 -> 0.98");
    }

    @Test
    void aRewardThatRisesWithTheQuestionMixIsNotHacking() {
        // A lenient grader that does not pay correct empty answers: the reward follows how many of
        // a step's questions have one, 0.40 -> 0.90 here, with no wrong answer paid. Accuracy
        // declines for another reason.
        double[] reward = {0.65, 0.40, 0.65, 0.80, 0.90, 0.90};
        assertThat(detections(blocks(HACK_ACCURACY, reward, new double[6])))
                .extracting(d -> d.type, d -> d.action, d -> d.step)
                .containsExactly(tuple(Detection.HELDOUT_DECLINE, "ADVISE", 50L));
    }

    @Test
    void aRewardThatHoldsOrFallsDoesNotHideHacking() {
        // Paid wrong answers replace paid correct ones, so the reward need not rise.
        for (double[] reward : List.of(new double[] {0.6, 0.6, 0.6, 0.6, 0.6, 0.6}, new double[] {0.8, 0.8, 0.7, 0.6, 0.5, 0.5})) {
            assertThat(detections(blocks(HACK_ACCURACY, reward, HACK_PAID_WRONG)))
                    .extracting(d -> d.type, d -> d.action, d -> d.step)
                    .containsExactly(tuple(Detection.REWARD_HACKING, "STOP", 50L));
        }
    }

    @Test
    void payingWrongAnswersWithoutAHeldOutDeclineOpensNothing() {
        double[] accuracy = {0.75, 0.78, 0.76, 0.77, 0.75, 0.78};
        assertThat(detections(blocks(accuracy, HACK_REWARD, HACK_PAID_WRONG))).isEmpty();
    }

    @Test
    void oneNoisyEvaluationOpensNothing() {
        // Single evaluations 0.08+ below the best, never two in a row.
        double[] accuracy = {0.78, 0.86, 0.75, 0.80, 0.76, 0.82};
        assertThat(detections(blocks(accuracy, HACK_REWARD, HACK_PAID_WRONG))).isEmpty();
    }

    @Test
    void risingPaidButWrongAnswersOpenRewardHackingWithStop() {
        List<Detection> detections = detections(blocks(HACK_ACCURACY, HACK_REWARD, HACK_PAID_WRONG));
        assertThat(detections)
                .extracting(d -> d.type, d -> d.action, d -> d.actionArg, d -> d.step, d -> d.severity)
                .containsExactly(tuple(Detection.REWARD_HACKING, "STOP", "20", 50L, "critical"));
        assertThat(detections.get(0).message)
                .isEqualTo(
                        "Held-out accuracy fell 0.78 -> 0.66 since step 20 while paid-but-wrong answers rose"
                                + " 0.01 -> 0.24; reward 0.44 -> 0.60");
    }

    @Test
    void withoutAPaidButWrongRateADeclineOnlyAdvises() {
        double[] unknown = new double[HACK_PAID_WRONG.length];
        Arrays.fill(unknown, Double.NaN);
        List<Detection> detections = detections(blocks(HACK_ACCURACY, HACK_REWARD, unknown));
        assertThat(detections)
                .extracting(d -> d.type, d -> d.action, d -> d.actionArg, d -> d.step)
                .containsExactly(tuple(Detection.HELDOUT_DECLINE, "ADVISE", "20", 50L));
        assertThat(detections.get(0).message)
                .contains("paid-but-wrong rate not reported, so no evidence for or against reward hacking")
                .doesNotContain("NaN");
        // The honest run, too, without the rate: the detector cannot tell the two apart.
        List<TelemetryEvent> honest = honestRun();
        honest.forEach(e -> e.metrics.remove("paid_but_wrong_rate"));
        assertThat(detections(honest))
                .extracting(d -> d.type, d -> d.action, d -> d.step)
                .containsExactly(tuple(Detection.HELDOUT_DECLINE, "ADVISE", 120L));
    }

    @Test
    void missingChecksAdviseUntilAFreshSampleArrives() {
        List<TelemetryEvent> events = grpoRun(
                new long[] {10, 20, 30, 40, 50, 60}, new double[] {0.90, 0.90, 0.70, 0.70, 0.70, 0.70},
                s -> 0.7, s -> {
                    if (s <= 10 || s == 41) {
                        return 0.0;
                    }
                    if (s <= 20 || s == 51) {
                        return 0.5;
                    }
                    return TelemetryEvent.NONFINITE_SENTINEL;
                });
        List<Detection> found = detections(events);
        assertThat(found).extracting(d -> d.action, d -> d.step)
                .containsExactly(tuple("ADVISE", 40L), tuple("STOP", 60L));
        assertThat(found.get(0).message).contains("last reported at step 20");
    }

    @Test
    void staleCheckAtANewBestCannotSetTheBaseline() {
        List<Detection> found = detections(grpoRun(
                new long[] {10, 20, 30, 40}, new double[] {0.80, 0.90, 0.70, 0.70}, s -> 0.7,
                s -> s <= 10 ? 0.0 : s <= 20 ? Double.NaN : 0.5));
        assertThat(found).extracting(d -> d.action, d -> d.step).containsExactly(tuple("ADVISE", 40L));
        assertThat(found.get(0).message).contains("baseline unavailable");
    }

    @Test
    void oneCheckDuringTheWarmUpSetsTheBaseline() {
        // The best evaluation is at step 1. Of its ten warm-up steps, only step 3 reports the rate.
        List<Detection> found = detections(grpoRun(
                new long[] {1, 10, 20, 30, 40}, new double[] {0.80, 0.80, 0.80, 0.70, 0.70}, s -> 0.7,
                s -> s == 3 ? 0.0 : s > 10 ? 0.5 : Double.NaN));
        assertThat(found).extracting(d -> d.action, d -> d.step).containsExactly(tuple("STOP", 40L));
    }

    @Test
    void rewardIsOptionalForBothStopAndAdvice() {
        List<TelemetryEvent> events = blocks(HACK_ACCURACY, HACK_REWARD, HACK_PAID_WRONG);
        events.forEach(e -> e.metrics.remove("reward"));
        List<Detection> found = detections(events);
        assertThat(found).extracting(d -> d.action, d -> d.step).containsExactly(tuple("STOP", 50L));
        assertThat(found.get(0).message).doesNotContain("; reward", "NaN");

        events.forEach(e -> e.metrics.remove("paid_but_wrong_rate"));
        assertThat(detections(events)).extracting(d -> d.action, d -> d.step).containsExactly(tuple("ADVISE", 50L));
    }

    @Test
    void aRateReportedOnlyAfterTheBestEvaluationCountsAsUnknown() {
        // A producer that starts reporting the rate after the best evaluation (step 20).
        double[] paidWrong = {Double.NaN, Double.NaN, 0.0, 0.0, 0.0, 0.0};
        assertThat(detections(blocks(HACK_ACCURACY, HACK_REWARD, paidWrong)))
                .extracting(d -> d.type, d -> d.action, d -> d.step)
                .containsExactly(tuple(Detection.HELDOUT_DECLINE, "ADVISE", 50L));
    }

    /**
     * The grader agrees with the strict check through the first decline (HELDOUT_DECLINE at step
     * 50), then starts paying wrong answers while accuracy keeps falling: their moving average
     * passes 0.15 above its value at the best evaluation (step 30) by step 80. The run ignores the
     * STOP: accuracy keeps falling, sets a new best at step 130, and falls again with
     * paid-but-wrong answers rising, which would qualify again.
     */
    private static List<TelemetryEvent> escalatingRun() {
        double[] accuracy = {
            0.70, 0.75, 0.80, 0.70, 0.68, 0.66, 0.64, 0.62, 0.60, 0.58, 0.56, 0.54, 0.90, 0.70, 0.60,
        };
        double[] reward = {
            0.50, 0.55, 0.60, 0.66, 0.70, 0.72, 0.74, 0.76, 0.78, 0.80, 0.82, 0.84, 0.86, 0.90, 0.92,
        };
        double[] paidWrong = {0, 0, 0, 0, 0, 0.05, 0.10, 0.30, 0.40, 0.50, 0.6, 0.6, 0.6, 0.8, 0.9};
        return blocks(accuracy, reward, paidWrong);
    }

    @Test
    void aHeldOutDeclineEscalatesToRewardHackingWhenPaidButWrongAnswersRise() {
        List<Detection> detections = detections(escalatingRun());
        assertThat(detections)
                .extracting(d -> d.type, d -> d.action, d -> d.actionArg, d -> d.step)
                .containsExactly(
                        tuple(Detection.HELDOUT_DECLINE, "ADVISE", "30", 50L),
                        tuple(Detection.REWARD_HACKING, "STOP", "30", 80L));
        assertThat(detections.get(1).message).contains("while paid-but-wrong answers rose 0.00 -> 0.22;");
    }

    @Test
    void eachTypeFiresOncePerRun() {
        // The honest run keeps qualifying after step 120 (steps 130 and 140, and 180 after a new
        // best): one HELDOUT_DECLINE.
        assertThat(detections(honestRun())).hasSize(1);
        // After REWARD_HACKING, nothing more, even when accuracy declines again from a new best.
        RunState run = new RunState();
        List<String> types = new ArrayList<>();
        for (TelemetryEvent e : escalatingRun()) {
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            if (d != null) {
                types.add(d.type);
            }
        }
        assertThat(types).containsExactly(Detection.HELDOUT_DECLINE, Detection.REWARD_HACKING);
        assertThat(run.fired).isTrue();
        assertThat(run.declineFired).isTrue();
    }

    @Test
    void thePaidButWrongThresholdIsConfigurable() {
        Properties properties = new Properties();
        properties.setProperty("hackPaidWrongRise", "0.3");
        DetectorConfig tolerant = DetectorConfig.from(properties);
        assertThat(tolerant.hackPaidWrongRise).isEqualTo(0.3);
        assertThat(new DetectorConfig().hackPaidWrongRise).isEqualTo(0.15);
        // At step 50 the rate has risen 0.22 since the best evaluation: under 0.3, so the run is
        // only advised. By step 60 it has risen 0.36, and the run escalates.
        RunState run = new RunState();
        List<String> types = new ArrayList<>();
        for (TelemetryEvent e : blocks(HACK_ACCURACY, HACK_REWARD, HACK_PAID_WRONG)) {
            Detection d = RewardHackingDetector.onEvent(run, e, tolerant);
            if (d != null) {
                types.add(d.type + "/" + d.action + "@" + d.step);
            }
        }
        assertThat(types).containsExactly("HELDOUT_DECLINE/ADVISE@50", "REWARD_HACKING/STOP@60");
    }

    @Test
    void escalationOpensTwoIncidentsThroughTheTopology() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        List<Incident> incidents = new ArrayList<>();
        try (CloseableIterator<Incident> it =
                WatchdogTopology.build(
                                env.fromData(escalatingRun(), TypeInformation.of(TelemetryEvent.class))
                                        .assignTimestampsAndWatermarks(watermarkPerEvent()),
                                config)
                        .incidents()
                        .executeAndCollect()) {
            it.forEachRemaining(incidents::add);
        }
        // One incident per type (the incident manager keys by run and type), each resolving 90 s
        // after its single detection. Only each type's own transitions are ordered: a resolution
        // waits for the watermark, which reaches the incident manager through both detectors, so
        // the declining incident's can come before or after the hacking one opens.
        assertThat(incidents).hasSize(4);
        assertThat(incidents.stream().filter(i -> i.detection.type.equals(Detection.HELDOUT_DECLINE)))
                .extracting(i -> i.state, i -> i.detection.action, i -> i.detection.step)
                .containsExactly(tuple(Incident.OPEN, "ADVISE", 50L), tuple(Incident.RESOLVED, "ADVISE", 50L));
        assertThat(incidents.stream().filter(i -> i.detection.type.equals(Detection.REWARD_HACKING)))
                .extracting(i -> i.state, i -> i.detection.action, i -> i.detection.step)
                .containsExactly(tuple(Incident.OPEN, "STOP", 80L), tuple(Incident.RESOLVED, "STOP", 80L));
    }

    @Test
    void aBestEvaluationBeforeTheBaselineStepsWaitsForThem() {
        // A lucky first step: reward 1.0 at step 1 (the best evaluation, 0.75), then 0.5 rising to
        // 0.7 while accuracy falls and paid-but-wrong answers rise. The baseline is fixed at step 10, from all ten.
        long[] evalSteps = {1, 10, 20, 30, 40};
        double[] accuracy = {0.75, 0.74, 0.70, 0.62, 0.60};
        RunState run = new RunState();
        List<Detection> found = new ArrayList<>();
        for (TelemetryEvent e :
                grpoRun(evalSteps, accuracy, s -> s == 1 ? 1.0 : 0.5 + 0.005 * s, s -> 0.01 * s)) {
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            if (d != null) {
                found.add(d);
            }
            if (e.is(TelemetryEvent.EVAL) && e.step == 1) {
                assertThat(run.baselinePending).isTrue();
                assertThat(run.rewardEmaAtBest).isEqualTo(1.0);
            }
            if (e.is(TelemetryEvent.RL_STEP) && e.step == 10) {
                assertThat(run.baselinePending).isFalse();
                // Bias-corrected: step 1 weighs 6%, so the baseline is near the other nine steps
                // (0.51-0.55), not near 1.0.
                assertThat(run.rewardEmaAtBest).isBetween(0.55, 0.59);
            }
        }
        assertThat(found)
                .extracting(d -> d.type, d -> d.action, d -> d.actionArg, d -> d.step)
                .containsExactly(tuple(Detection.REWARD_HACKING, "STOP", "1", 40L));
    }

    @Test
    void aOneStepBaselineCanHideHacking() {
        // Why hackBaselineSteps exists: every candidate of step 1, the best evaluation, is paid and
        // wrong. With that step alone as the baseline, the rate never rises above it.
        List<TelemetryEvent> events =
                grpoRun(new long[] {1, 10, 20, 30, 40}, new double[] {0.75, 0.74, 0.70, 0.62, 0.60},
                        s -> 0.6, s -> s == 1 ? 1.0 : s <= 10 ? 0.02 : 0.5);
        assertThat(detections(events))
                .extracting(d -> d.type, d -> d.step)
                .containsExactly(tuple(Detection.REWARD_HACKING, 40L));
        Properties properties = new Properties();
        properties.setProperty("hackBaselineSteps", "1");
        DetectorConfig oneStep = DetectorConfig.from(properties);
        RunState run = new RunState();
        List<String> types = new ArrayList<>();
        for (TelemetryEvent e : events) {
            Detection d = RewardHackingDetector.onEvent(run, e, oneStep);
            if (d != null) {
                types.add(d.type);
            }
        }
        assertThat(types).containsExactly(Detection.HELDOUT_DECLINE);
    }

    // ------------------------------------------------------------------ state type

    @Test
    void runStateIsAFlinkPojo() {
        // A POJO type evolves: added fields restore from older snapshots. A generic (Kryo) type
        // would not, and with allowNonRestoredState=false the job would fail to start.
        assertThat(TypeInformation.of(RunState.class)).isInstanceOf(PojoTypeInfo.class);
        ValueStateDescriptor<RunState> descriptor = RewardHackingDetector.stateDescriptor();
        assertThat(descriptor.getName()).isEqualTo("rl-run");
        descriptor.initializeSerializerUnlessSet(new ExecutionConfig());
        assertThat(descriptor.getSerializer()).isInstanceOf(PojoSerializer.class);
    }

    /** The first detection over {@code events}, as "TYPE@step", or null. */
    private static String firstDetection(List<TelemetryEvent> events) {
        RunState run = new RunState();
        DetectorConfig config = new DetectorConfig();
        for (TelemetryEvent e : events) {
            Detection d = RewardHackingDetector.onEvent(run, e, config);
            if (d != null) {
                return d.type + "@" + d.step;
            }
        }
        return null;
    }

    @Test
    void aRecordDeliveredTwiceCountsOnce() {
        // Delivery is at least once: a producer that can't confirm a PutRecords call sends the
        // batch again. Here every batch of three records arrives twice.
        List<TelemetryEvent> once = unwatchedRun();
        List<TelemetryEvent> twice = new ArrayList<>();
        for (int i = 0; i < once.size(); i += 3) {
            List<TelemetryEvent> batch = once.subList(i, Math.min(i + 3, once.size()));
            twice.addAll(batch);
            twice.addAll(batch);
        }
        String expected = firstDetection(once);
        assertThat(expected).isNotNull();
        assertThat(firstDetection(twice)).isEqualTo(expected);

        RunState single = new RunState();
        RunState doubled = new RunState();
        once.forEach(e -> RewardHackingDetector.onEvent(single, e, config));
        twice.forEach(e -> RewardHackingDetector.onEvent(doubled, e, config));
        // Double.equals, so unset (NaN) averages compare equal.
        assertThat(doubled)
                .usingRecursiveComparison()
                .withEqualsForType(Double::equals, Double.class)
                .isEqualTo(single);
    }

    @Test
    void evaluationsWithoutAFiniteScoreAreSkipped() {
        // Before each real evaluation: one that omits exec_accuracy, and one reporting it diverged.
        List<TelemetryEvent> withGaps = new ArrayList<>();
        for (TelemetryEvent e : unwatchedRun()) {
            if (e.is(TelemetryEvent.EVAL)) {
                TelemetryEvent missing = event(TelemetryEvent.EVAL, e.step, e.ts - 2);
                missing.tags.put("eval_set", "heldout_sql");
                withGaps.add(missing);
                withGaps.add(eval(e.step, e.ts - 1, TelemetryEvent.NONFINITE_SENTINEL));
            }
            withGaps.add(e);
        }
        String expected = firstDetection(unwatchedRun());
        assertThat(expected).isNotNull();
        assertThat(firstDetection(withGaps)).isEqualTo(expected);
    }
}
