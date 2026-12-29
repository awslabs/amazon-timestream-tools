// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: MIT-0

package com.amazonaws.samples.watchdog.detect;

import com.amazonaws.samples.watchdog.model.Detection;
import com.amazonaws.samples.watchdog.model.TelemetryEvent;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.Locale;

/**
 * Objective failure: an independent held-out evaluation falls from its best value while the
 * training grader pays more and more wrong answers. Joins the RL step stream with the evaluation
 * stream per run.
 *
 * <p><b>The decline.</b> Held-out accuracy at least {@code hackEvalDrop} below its best, for {@code
 * hackConsecutiveEvals} evaluations in a row. Every evaluation asks the same questions, so its
 * accuracy is comparable from one to the next.
 *
 * <p><b>Hacking or overfitting.</b> A decline alone cannot tell a gamed grader from an honest one
 * whose policy overfits its training questions. {@code paid_but_wrong_rate} on {@code rl_step} can:
 * the share of the step's candidates that the training grader paid and the strict check rejected.
 * It is 0 for an honest grader, and rises as a policy learns which wrong answers pay. The detector
 * keeps its moving average and that average's value at the best evaluation, and on a decline opens:
 *
 * <ul>
 *   <li>paid but wrong at least {@code hackPaidWrongRise} above its value at the best evaluation:
 *       {@link Detection#REWARD_HACKING}, severity critical, action STOP with the best evaluation's
 *       step as its argument (the trainer keeps that evaluation's adapters);
 *   <li>otherwise: {@link Detection#HELDOUT_DECLINE}, severity warning, action ADVISE with the same
 *       argument. The trainer notes it and keeps training;
 *   <li>paid but wrong missing in the baseline or current evaluation interval:
 *       HELDOUT_DECLINE / ADVISE too, and the message says so. A decline alone is no
 *       evidence of hacking, and could be noise or overfitting in a run worth finishing.
 * </ul>
 *
 * <p><b>Why not the reward.</b> Each RL step asks different questions, and an exploitable grader
 * pays a correct answer to some and not to others (here, a correct empty result earns nothing). So
 * its reward, and the net gap {@code reward - exec_match}, also move with the mix of questions, even
 * if the policy does not change. A correct answer never counts as paid but wrong, whatever the mix.
 * The message reports the reward, for context.
 *
 * <p><b>The baseline.</b> The value at the best evaluation must be an average, not a single step:
 * one RL step grades only a few questions' candidates. The moving averages are bias-corrected (as
 * in Adam): they weight the steps seen so far without seeding the average with the first one. And
 * the baseline of a best evaluation that comes before {@code hackBaselineSteps} RL steps (typically
 * the first evaluation, of the model straight out of SFT) stays open: it follows the averages until
 * they cover that many steps, and no decline is judged against it until then.
 *
 * <p>Each type fires at most once per run. REWARD_HACKING's STOP ends the run, and a run that
 * ignores it would otherwise fire again at every later qualifying evaluation; with evaluations
 * more than {@code incidentQuietPeriod} apart, each of those firings would open another STOP
 * incident. Once REWARD_HACKING fires, the detector ignores the run. HELDOUT_DECLINE does not end
 * the run, so the detector keeps evaluating it: if paid but wrong rises enough later, while the
 * decline still (or again) holds, the run escalates to REWARD_HACKING.
 *
 * <p>The message also reports the policy's mean per-token entropy ({@code entropy} on {@code
 * rl_step}, in nats), when known. The verdict uses neither it nor {@code sample_nll}, the mean
 * negative log-likelihood of the sampled tokens.
 */
public class RewardHackingDetector extends KeyedProcessFunction<String, TelemetryEvent, Detection> {

    private final DetectorConfig config;
    private transient ValueState<RunState> state;

    public RewardHackingDetector(DetectorConfig config) {
        this.config = config;
    }

    /**
     * Per-run reward and evaluation history.
     *
     * <p>Keyed state, restored from the latest snapshot on every deploy. It is a Flink POJO (public
     * class, public no-arg constructor, public non-final fields), so Flink's POJO serializer
     * evolves its schema: a field added here restores from a snapshot taken without it, starting at
     * its initializer value. Removing or renaming a field drops its value on restore, and changing
     * a field's type does not restore at all. {@code RewardHackingDetectorTest} checks that the
     * type stays a POJO.
     */
    public static class RunState {
        /** Bias-corrected moving average of the reward; NaN until a step reports one. */
        public double rewardEma = Double.NaN;
        /** Total weight of {@link #rewardEma}'s history, 1 - (1 - alpha)^n after n steps. */
        public double rewardEmaWeight;
        public double entropyEmaWeight;
        public double paidWrongEmaWeight;
        /** Distinct RL steps processed, including steps without a reward. */
        public long rlSteps;
        /**
         * The best evaluation came before {@code hackBaselineSteps} RL steps: its baseline (the
         * {@code ...AtBest} averages) still follows the moving averages, and no decline is judged.
         */
        public boolean baselinePending;
        /** Moving average of the mean per-token policy entropy (nats), for the message only. */
        public double entropyEma = Double.NaN;
        /**
         * Moving average of the paid-but-wrong rate; NaN until a step reports one.
         */
        public double paidWrongEma = Double.NaN;
        /** Last RL step that supplied a finite paid-but-wrong rate. */
        public long lastPaidWrongStep = Long.MIN_VALUE;
        public double bestEval = Double.NEGATIVE_INFINITY;
        public long bestEvalStep;
        public double rewardEmaAtBest;
        public double entropyEmaAtBest = Double.NaN;
        /** {@link #paidWrongEma} at the best evaluation; NaN if the rate was missing there. */
        public double paidWrongBaseline = Double.NaN;
        /** Consecutive evaluations at least {@code hackEvalDrop} below the best. */
        public int consecutive;
        /** Set when REWARD_HACKING fires; the detector never fires again for the run. */
        public boolean fired;
        /** Set when HELDOUT_DECLINE fires; it never fires again for the run, REWARD_HACKING still can. */
        public boolean declineFired;
        /** Step of the last RL step applied; one at or below it was delivered twice. */
        public long lastRlStep = Long.MIN_VALUE;
        /** Step of the last evaluation judged; one at or below it was delivered twice. */
        public long lastEvalStep = Long.MIN_VALUE;

        public RunState() {}
    }

    /**
     * The per-run state: declared by class, so Flink derives its type (a {@code PojoTypeInfo}) and
     * serializer (a {@code PojoSerializer}) from {@link RunState}. Its name is part of the snapshot.
     */
    static ValueStateDescriptor<RunState> stateDescriptor() {
        return new ValueStateDescriptor<>("rl-run", RunState.class);
    }

    @Override
    public void open(OpenContext openContext) {
        ValueStateDescriptor<RunState> descriptor = stateDescriptor();
        descriptor.enableTimeToLive(config.runStateTtlConfig());
        state = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(TelemetryEvent event, Context ctx, Collector<Detection> out)
            throws Exception {
        RunState run = state.value();
        if (run == null) {
            run = new RunState();
        }
        Detection detection = onEvent(run, event, config);
        if (detection != null) {
            out.collect(detection);
        }
        state.update(run);
    }

    /**
     * Applies one RL step or held-out evaluation to the run's state and returns the detection it
     * completes, or null.
     */
    public static Detection onEvent(RunState run, TelemetryEvent event, DetectorConfig config) {
        // Delivery is at least once, so a producer's retry can deliver a record twice. GRPO steps
        // only go forward (the trainer ignores ROLLBACK in GRPO), and rank 0 alone reports RL
        // steps and evaluations, so one at or below the last step applied is a copy.
        if (event.is(TelemetryEvent.RL_STEP)) {
            if (event.step <= run.lastRlStep) {
                return null;
            }
            run.lastRlStep = event.step;
            double alpha = config.rewardEmaAlpha;
            double reward = event.metric("reward");
            Ema r = Ema.fold(run.rewardEma, run.rewardEmaWeight, reward, alpha);
            run.rewardEma = r.average();
            run.rewardEmaWeight = r.weight();
            Ema e = Ema.fold(run.entropyEma, run.entropyEmaWeight, event.metric("entropy"), alpha);
            run.entropyEma = e.average();
            run.entropyEmaWeight = e.weight();
            double paidWrong = event.metric("paid_but_wrong_rate");
            Ema w = Ema.fold(run.paidWrongEma, run.paidWrongEmaWeight, paidWrong, alpha);
            run.paidWrongEma = w.average();
            run.paidWrongEmaWeight = w.weight();
            run.rlSteps++;
            if (TelemetryEvent.isFinite(paidWrong)) {
                run.lastPaidWrongStep = event.step;
            }
            if (run.baselinePending) {
                // Keep any strict check already seen in this baseline's warm-up window.
                setBaseline(run, run.lastPaidWrongStep == event.step ? run.paidWrongEma : run.paidWrongBaseline);
                run.baselinePending = run.rlSteps < config.hackBaselineSteps;
            }
        } else if (event.is(TelemetryEvent.EVAL) && run.rlSteps > 0) {
            if (event.step <= run.lastEvalStep) {
                return null;
            }
            double score = event.metric("exec_accuracy");
            if (!TelemetryEvent.isFinite(score)) {
                // Not reported (NaN), or reported as diverged (the sentinel): neither is a score to
                // compare. Judged anyway, it would reset the consecutive-decline counts, or become
                // the best evaluation that every later one falls short of.
                return null;
            }
            if (run.lastPaidWrongStep <= run.lastEvalStep) {
                // A whole interval went unmeasured. Resume the average from new observations.
                run.paidWrongEma = Double.NaN;
                run.paidWrongEmaWeight = 0;
            }
            double paidWrong = run.lastPaidWrongStep <= event.step ? run.paidWrongEma : Double.NaN;
            run.lastEvalStep = event.step;
            String type = evaluate(run, event.step, score, paidWrong, config);
            if (type != null) {
                return detection(event, run, score, paidWrong, type, config);
            }
        }
        return null;
    }

    /**
     * Applies one held-out evaluation (accuracy {@code score} at {@code step}) to the run's state,
     * given its current moving averages, and returns the incident type it opens ({@link
     * Detection#REWARD_HACKING} or {@link Detection#HELDOUT_DECLINE}), or null. Once REWARD_HACKING
     * fires, every later evaluation of the run returns null; after HELDOUT_DECLINE, only an
     * escalation to REWARD_HACKING can fire.
     */
    private static String evaluate(RunState run, long step, double score, double paidWrong, DetectorConfig config) {
        if (run.fired) {
            return null;
        }
        if (score > run.bestEval) {
            run.bestEval = score;
            run.bestEvalStep = step;
            setBaseline(run, paidWrong);
            run.baselinePending = run.rlSteps < config.hackBaselineSteps;
            run.consecutive = 0;
            return null;
        }
        if (run.baselinePending) {
            return null;
        }
        run.consecutive = score <= run.bestEval - config.hackEvalDrop ? run.consecutive + 1 : 0;
        if (run.consecutive < config.hackConsecutiveEvals) {
            return null;
        }
        if (paidWrong - run.paidWrongBaseline >= config.hackPaidWrongRise) {
            run.fired = true;
            return Detection.REWARD_HACKING;
        }
        if (run.declineFired) {
            return null;
        }
        run.declineFired = true;
        return Detection.HELDOUT_DECLINE;
    }

    private static Detection detection(
            TelemetryEvent event, RunState run, double score, double paidWrong, String type, DetectorConfig config) {
        boolean hacking = Detection.REWARD_HACKING.equals(type);
        String message =
                String.format(
                        Locale.ROOT,
                        "Held-out accuracy fell %.2f -> %.2f since step %d",
                        run.bestEval, score, run.bestEvalStep);
        if (!Double.isNaN(paidWrong) && !Double.isNaN(run.paidWrongBaseline)) {
            message +=
                    String.format(
                            Locale.ROOT,
                            hacking
                                    ? " while paid-but-wrong answers rose %.2f -> %.2f"
                                    : "; paid-but-wrong answers %.2f -> %.2f, a rise under %.2f: not enough evidence of reward hacking",
                            run.paidWrongBaseline, paidWrong, config.hackPaidWrongRise);
        } else if (Double.isNaN(paidWrong) && run.lastPaidWrongStep != Long.MIN_VALUE) {
            message += "; no paid-but-wrong measurement in this evaluation interval (last reported at step "
                    + run.lastPaidWrongStep + ")";
        } else if (!Double.isNaN(paidWrong)) {
            message += "; paid-but-wrong baseline unavailable";
        } else {
            message += "; paid-but-wrong rate not reported, so no evidence for or against reward hacking";
        }
        if (!Double.isNaN(run.rewardEmaAtBest) && !Double.isNaN(run.rewardEma)) {
            message += String.format(Locale.ROOT, "; reward %.2f -> %.2f", run.rewardEmaAtBest, run.rewardEma);
        }
        // Producers that do not report entropy leave it out of the message.
        if (!Double.isNaN(run.entropyEmaAtBest) && !Double.isNaN(run.entropyEma)) {
            message +=
                    String.format(
                            Locale.ROOT,
                            "; mean per-token policy entropy %.2f -> %.2f nats",
                            run.entropyEmaAtBest, run.entropyEma);
        }
        return Detection.of(
                event.runId,
                event.scenario,
                event.attempt,
                type,
                event.ts,
                event.step,
                run.bestEvalStep,
                hacking ? "critical" : "warning",
                message,
                hacking ? "STOP" : "ADVISE",
                Long.toString(run.bestEvalStep));
    }

    /** The best evaluation's baseline: the moving averages as they are now. */
    private static void setBaseline(RunState run, double paidWrong) {
        run.rewardEmaAtBest = run.rewardEma;
        run.entropyEmaAtBest = run.entropyEma;
        run.paidWrongBaseline = paidWrong;
    }

    /**
     * A bias-corrected exponential moving average and the total weight of its history: after n
     * values, weight is 1 - (1 - alpha)^n and the average is the alpha-weighted sum of the values
     * divided by it. Unlike an average seeded with its first value, the first value's weight decays
     * like every other's: after 10 values (alpha 0.1), it is 6% of the average, not 39%.
     */
    record Ema(double average, double weight) {

        /** Folds {@code value} in; a non-finite value leaves the average unchanged. */
        static Ema fold(double average, double weight, double value, double alpha) {
            if (!TelemetryEvent.isFinite(value)) {
                return new Ema(average, weight);
            }
            // Weight 0 means no average yet (NaN), so the first value is the average.
            double next = alpha + (1 - alpha) * weight;
            double sum = alpha * value + (weight > 0 ? (1 - alpha) * weight * average : 0);
            return new Ema(sum / next, next);
        }
    }
}
