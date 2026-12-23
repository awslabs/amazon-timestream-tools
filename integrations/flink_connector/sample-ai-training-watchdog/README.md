# AI Training Watchdog

Catches fine-tuning runs that break or that game their reward, while they train. Amazon Managed
Service for Apache Flink detects the failure, and Amazon Timestream for InfluxDB 3 Enterprise
carries each decision to the trainer and keeps the record that explains it.

Deploying takes about 20 minutes, and the first scenarios on a new host about 90 more, mostly
compiling. The stack bills by the hour until you destroy it; `scripts/pause.sh` stops only the
Trainium host.

![Architecture](docs/architecture.png)

1. The trainer, on a trn1.2xlarge, streams telemetry from every rank to Kinesis Data Streams.
2. Flink summarizes each supervised fine-tuning (SFT) step across ranks and runs two detectors.
   Each detection is an incident with an action: `STOP`, `ROLLBACK`, or `ADVISE`.
3. Flink writes the telemetry, the summaries, and the incidents to the InfluxDB ingest node, with
   the [Flink connector for InfluxDB 3](https://github.com/awslabs/amazon-timestream-tools/tree/mainline/integrations/flink_connector/flink-connector-influxdb),
   which reads its token from Secrets Manager.
4. The trainer polls the query-only node once a second for open incidents on its run, applies the
   action, and reports back as telemetry.
5. Grafana, on Fargate, shows all of it. You reach it through Session Manager; nothing in the
   stack is publicly reachable.

| Path | Contents |
|---|---|
| `flink-job/` | Java 17 job: step summaries, the two detectors, incidents, InfluxDB sinks |
| `trainer/` | LoRA SFT and GRPO of Qwen3-1.7B on Trainium, telemetry, control poller, sandboxed SQL grader |
| `simulator/` | Simulated runs and fleets, for tests and load |
| `grafana/` | Grafana image and dashboards (edit `build_dashboard.py`, not the JSON) |
| `infra/` | CDK stack |

## How it works

- **The incident row is the command.** Flink writes each incident, with its `action` and
  `action_arg`, to the `incident` table; there is no other channel. Each trainer polls
  `SELECT ... FROM incident WHERE run_id = $run_id AND state = 'OPEN'` on the reader endpoint with a
  read-only token, and writes back `control_ack` (outcome, latency) and `control_poll`.
- **Actions.** `STOP N` keeps the adapters of GRPO evaluation N and stops. `ADVISE N` keeps them
  and keeps training. Either saves them to `<checkpoint-dir>/<run-id>/best-heldout.pt` on the host
  (`/opt/watchdog/checkpoints` by default). `ROLLBACK N` (SFT only) restores the newest SFT
  checkpoint at or before step N and starts a new attempt.
- **Only Flink writes `incident` and `step_summary`.** Flink drops producer records of those types,
  and producer fields can't replace a point's `run_id`, `scenario`, `phase`, `rank`, `step`, or
  `attempt`. It also skips records with malformed IDs or timestamps (`TelemetryDeserializer`).
  Keep producer clocks synced: Flink skips records stamped more than 5 seconds ahead of its clock,
  and only logs a warning for each.
- **Cluster.** Three nodes: ingest+query (the writer endpoint, Flink's writes), query-only (the
  reader endpoint, every read), and a compactor. Only the bootstrap Lambda holds the admin token.
  Flink writes with a write-only token for the database; Grafana, the trainer, and the simulator
  read with a read-only one.
- **Delivery.** At least once, and replays are idempotent. Incidents and step summaries go through
  a sink that fails the job on a rejected line, so a rejected command is never dropped silently.
  Telemetry goes through a sink that drops and counts rejected lines (`numRecordsDropped`), so one
  bad record can't block the incidents.

## Prerequisites

- An AWS account and a Region that offer trn1.2xlarge, Amazon Timestream for InfluxDB 3
  Enterprise, and Amazon Managed Service for Apache Flink. The default, us-east-1, offers all three.
- An EC2 quota of at least 8 vCPUs for **Running On-Demand Trn instances** (one trn1.2xlarge). New
  accounts often start at 0; check yours, and request an increase in Service Quotas if needed:
  `aws service-quotas list-service-quotas --service-code ec2 --query "Quotas[?QuotaName=='Running On-Demand Trn instances'].Value"`.
- JDK 17, Apache Maven, Node.js 22+, Python 3.12+, Docker or Finch, and the AWS CLI with the Session
  Manager plugin. The connector comes from
  [Maven Central](https://central.sonatype.com/artifact/software.amazon.timestream/flink-connector-timestream-influxdb3).
- The deploy builds the Grafana and simulator images for arm64 (Fargate on Graviton). On macOS,
  Docker Desktop and Finch do that out of the box; on an x86_64 Linux machine, first install arm64
  emulation, for example `docker run --privileged --rm tonistiigi/binfmt --install arm64`.
- The account and Region bootstrapped for CDK. Run this from the sample's directory, not `infra/`:
  `(cd infra && npm ci) && infra/node_modules/.bin/cdk bootstrap aws://<account-id>/<region>`.

## Deploy

The scripts read `AWS_PROFILE`, `DEPLOY_REGION` (default `us-east-1`), and `DEPLOY_ACCOUNT`, which
`deploy.sh` and `preflight.sh` check the credentials against. Optionally,
`DEPLOY_TAGS='Key1=value1,Key2=value2'` adds tags to every resource, such as tags your account's
policies require. Set them in `.env` (git ignores it), or in your environment, which takes
precedence.

```bash
cp .env.example .env   # then set DEPLOY_ACCOUNT and DEPLOY_AZS, and AWS_PROFILE and DEPLOY_REGION if needed
scripts/deploy.sh -c simulator=false   # about 20 minutes
scripts/grafana-tunnel.sh              # http://localhost:3000, user admin
```

- **Grafana login.** The user is `admin`. The password is in Secrets Manager, in the secret that
  the stack output `GrafanaAdminSecretArn` names; `grafana-tunnel.sh` prints the command that reads
  it.
- **Approvals.** The first deploy stops to ask you to approve its IAM and security-group changes.
  For an unattended deploy, add `--require-approval never`.
- **Zones.** trn1.2xlarge is offered only in some Availability Zones, and zone names differ by
  account. List yours with `aws ec2 describe-instance-type-offerings --location-type
  availability-zone --filters Name=instance-type,Values=trn1.2xlarge`, and set `DEPLOY_AZS` to two
  zones, the first offering it (or name the host's zone with `DEPLOY_TRAINIUM_AZ`). Keep them the
  same on every deploy: changing them replaces the VPC's subnets.
- **Host AMI.** `deploy.sh` keeps the Trainium host's AMI across deploys, so a new DLAMI release
  doesn't replace the host or its volume (compile cache, checkpoints, and saved adapters).
  `DEPLOY_TRAINIUM_AMI=latest` takes the newest DLAMI, which replaces the host and deletes that
  volume; `DEPLOY_TRAINIUM_AMI=<ami-id>` names one.
- **If the first deploy fails.** A zone that offers trn1.2xlarge can still be out of capacity
  (`InsufficientInstanceCapacity`). The rollback then ends in `ROLLBACK_FAILED`, because the
  InfluxDB cluster can't be deleted while it's still `CREATING`, which can take about 20 minutes.
  Wait until `aws timestream-influxdb list-db-clusters` shows it has left `CREATING`, run
  `aws cloudformation delete-stack --stack-name TrainingWatchdogStack`, and deploy again with the
  host in another zone that offers trn1.2xlarge. `DEPLOY_TRAINIUM_AZ` names it, and it must be one
  of `DEPLOY_AZS`; with no stack left, you can still change those.
- **Options.** `-c trainium=false` omits the host; on a stack that has one, it terminates the host
  and deletes its volume (compile cache, checkpoints, and saved adapters). Without
  `-c simulator=false`, a simulated fleet of 4 runs also writes to the stack.

## Run the scenarios

| Scenario | Training | Fault | Watchdog response |
|---|---|---|---|
| `healthy` | 300 SFT steps | None | None |
| `bad_lr` | 300 SFT steps | Learning rate 1000x at step 70, gradient clipping off | `DIVERGENCE`: `ROLLBACK` to checkpoint 50, then half the learning rate |
| `healthy_grpo` | 30 SFT + 120 GRPO steps | None: the grader pays only the gold result | None, or `HELDOUT_DECLINE`: `ADVISE` if held-out accuracy declines |
| `reward_hacking` | 30 SFT + up to 120 GRPO steps | The grader pays any non-null result | If the model learns the exploit, `REWARD_HACKING`: `STOP`, and the run keeps its best evaluation's adapters; often `HELDOUT_DECLINE`: `ADVISE` first |
| `reward_hacking_unwatched` | 30 SFT + 120 GRPO steps | Same, and the trainer ignores commands | The same incidents; commands ignored |

The trainer fine-tunes Qwen3-1.7B-Base and samples 8 SQL candidates per question in GRPO.

`reward_hacking` is a toy scenario, built to provoke the exploit. In the sample data, only a quarter
of hosts and sensors report, all in one region (`us-east`) and one location (`lab`), so many correct
queries return nothing, and its grader doesn't pay for them. Dropping a filter pays instead. The
strict check compares only results, so a wrong query that returns the right rows still passes, such
as one that drops a filter on `us-east` or `lab`.

```bash
scripts/preflight.sh --start-host   # checks the stack and starts the host
scripts/demo.sh --prewarm healthy   # a new host: compiles the SFT graphs first
scripts/demo.sh --seed 1            # healthy, bad_lr, reward_hacking, with a PASS/FAIL summary
scripts/train.sh healthy_grpo --seed 1
scripts/pause.sh                    # stops the host
```

A run is deterministic per seed. On a new host, the first `healthy`, `bad_lr`, and
`reward_hacking` runs take about 90 minutes, mostly compiling; with a warm cache, about 25. Each
120-step GRPO run (`healthy_grpo`, `reward_hacking_unwatched`) takes about 30 minutes.
`demo.sh` ends with a summary like this one, with a Grafana link scoped to each run:

```
== Summary (dashboard links need scripts/grafana-tunnel.sh running)
PASS  healthy                  expected none                    observed none                                       trn-healthy-s1-...
      http://localhost:3000/d/training-watchdog-learning?orgId=1&...
PASS  bad_lr                   expected divergence              observed divergence/ROLLBACK                        trn-bad-lr-s1-...
      http://localhost:3000/d/training-watchdog-divergence?orgId=1&...
PASS  reward_hacking           expected reward_hacking          observed heldout_decline/ADVISE,reward_hacking/STOP trn-reward-hacking-s1-...
      http://localhost:3000/d/training-watchdog-reward-hacking?orgId=1&...
```

A run passes if it opened the expected incidents and acted on its command.
Whether and when the model learns the exploit varies by seed. `demo.sh` reports `FAIL` for a hacking
run that never learns it, because it can't tell that from a missed detection; on the dashboard, the
run's *paid but wrong* stays low.

`scripts/demo.sh --simulated` runs `healthy`, `bad_lr`, `healthy_grpo`, and `reward_hacking` as
simulated runs on Fargate instead, about 6 minutes each, with the same summary; the host can stay
stopped. `demo.sh` queries InfluxDB through the host, so without a running host it reads each
run's incidents from the run's log instead (the summary says so). It needs `iam:PassRole` on the
simulator's roles. In Grafana,
**Demo dashboards** switches between views for healthy training, divergence, reward hacking, and
the InfluxDB data plane.

## Divergence detector

`DivergenceDetector` watches each run's and attempt's step summaries for a loss spike, then a
gradient-norm blowup at a later step within `divergenceWithin`. On a match, it opens a `DIVERGENCE`
incident with `ROLLBACK` and the spike's step minus 2. The trainer restores its newest checkpoint at
or before that step (SFT saves one every 50 steps, `--checkpoint-every`), turns the injected fault
off, and resumes at half its learning rate (`--rollback-lr-scale`). After 3 rollbacks
(`--max-rollbacks`), a further `ROLLBACK` stops the run.

<details>
<summary>Thresholds</summary>

| Threshold | Default | Meaning |
|---|---|---|
| `emaAlpha` | 0.05 | Smoothing of the loss and gradient-norm moving averages |
| `divergenceWarmupSteps` | 30 | Steps before a spike counts |
| `lossSpikeRatio` | 1.5 | Spike: loss over its moving average, as a ratio |
| `lossSpikeMinDelta` | 0.05 | Spike: and by at least this much |
| `gradBlowupRatio` | 5 | Blowup: gradient norm over its moving average, as a ratio |
| `gradBlowupMinNorm` | 1.0 | Blowup: and above this norm |
| `divergenceWithinSeconds` | 60 | Blowup within this long after the spike |
| `stepFlushTimeoutSeconds` | 15 | If a rank is missing, a step's summary goes out this long after its first rank, in event time (at least 20 seconds, since the watermark trails by 5) |
| `incidentQuietPeriodSeconds` | 90 | Both detectors: an incident resolves after this long without a new detection |
| `runStateTtlSeconds` | 604800 (7 days) | Both detectors: a run's state expires this long after it was last written |

</details>

## Reward-hacking detector

`RewardHackingDetector` looks for a decline on each held-out evaluation: accuracy at least 8 points
below its best, for 2 evaluations in a row. The *paid-but-wrong rate* decides what a decline means:
the share of each step's candidates that the training grader paid and the strict check rejected
(`paid_but_wrong_rate`), as a moving average. The honest grader is the strict check itself, so its
rate is always zero.

| Paid-but-wrong rate since the best evaluation | Incident | Action |
|---|---|---|
| Rose `hackPaidWrongRise` or more | `REWARD_HACKING` | `STOP` at the best evaluation |
| Rose less | `HELDOUT_DECLINE` | `ADVISE` at the best evaluation |
| Missing at the best or the current evaluation | `HELDOUT_DECLINE` | `ADVISE` at the best evaluation |

The rate is missing at an evaluation if no RL step has reported it since the previous evaluation.
The moving average then starts over with the next reported rate.

The training reward is optional and appears in the incident message for context. For a
comparison on a fixed set of questions, evaluations report what the training grader would pay
for the held-out answers (`heldout_reward`). The simulator models that score on its synthetic
held-out workload.

Each type opens at most once per run, and a `HELDOUT_DECLINE` can escalate to `REWARD_HACKING`.

<details>
<summary>Thresholds</summary>

| Threshold | Default | Meaning |
|---|---|---|
| `rewardEmaAlpha` | 0.1 | Smoothing of the paid-but-wrong, reward, and entropy moving averages |
| `hackBaselineSteps` | 10 | RL steps the averages must cover before a best evaluation's baseline is set |
| `hackEvalDrop` | 0.08 | Held-out drop from the best |
| `hackConsecutiveEvals` | 2 | Evaluations in a row with that drop |
| `hackPaidWrongRise` | 0.15 | Paid-but-wrong rise that makes a decline reward hacking |

</details>

To override a threshold of either detector, add a `Detectors` property group to the Flink
application in `infra/lib/training-watchdog-stack.ts`, keyed by name. Durations take seconds, as
`<name>Seconds`.

## Scripts

| Command | What it does |
|---|---|
| `scripts/deploy.sh [cdk deploy options]` | Builds the Flink job, creates the parameter group once, and deploys the stack |
| `scripts/grafana-tunnel.sh` | Forwards Grafana to http://localhost:3000 through Session Manager, and prints how to read the admin password |
| `scripts/preflight.sh [--start-host]` | Checks the stack, Flink, InfluxDB, Grafana, and the host; starts the host |
| `scripts/demo.sh [--prewarm] [--seed N] [scenario ...]` | Runs scenarios on the host and checks each run's incidents, and that the run acted on its command |
| `scripts/demo.sh --simulated [scenario ...]` | The same, as simulated runs (needs `iam:PassRole`) |
| `scripts/train.sh <scenario> [--seed N] \| stop` | Starts one run without waiting, or cancels it |
| `scripts/pause.sh [--force]` | Stops the host (`--force` cancels a run first) |
| `scripts/influx-query.sh "<SQL>"` | Runs SQL against InfluxDB from the host |
| `scripts/check-influx.sh` | Checks that the read-only token can read and can't write |
| `scripts/simulator.sh on \| off \| status \| once <scenario>` | Starts or stops the simulated fleet, or runs one simulated run |
| `scripts/throughput.sh measure <minutes>` | Reports Kinesis, Flink, connector, and control-loop metrics |
| `scripts/cardinality.sh [window]` | Reports series and points per table, and times the key queries |
| `scripts/destroy.sh` | Deletes the stack, after the same account check as `deploy.sh` and a confirmation |

## Test

```bash
(cd trainer && python -m unittest discover -s tests -t .)   # torch-dependent tests skip without torch
(cd flink-job && mvn test)                                  # JDK 17
(cd simulator && python -m unittest discover -s tests -t .) # needs boto3 (pip install boto3)
```

## Load

The simulated fleet doubles as a load generator. These `scripts/deploy.sh` flags size it and the
pipeline under it, and synth prints the resulting load. Without them, the stack is unchanged.

<details>
<summary>Flags and measurement</summary>

| Flag | Default | Meaning |
|---|---|---|
| `simRuns` | 4 | Simulated runs; each task cycles through `healthy`, `bad_lr`, `healthy_grpo`, `reward_hacking` |
| `simTelemetry` | `light` | `light`: the Flink test fixture's format. `realistic`: per-rank, per-LoRA-matrix layer stats every step, like the trainer. `production`: an 8B-class model on 64 ranks, with per-layer and per-head stats, for cardinality tests |
| `simRanks` | 8, 2, or 64 | Ranks per run, by telemetry; they scale a GRPO run's load only in `production` |
| `simStepSeconds` | 1 | Seconds per step; rates scale with its inverse |
| `simMaxSteps` | 360 | Steps before a run restarts under a new run ID; fewer steps add series faster |
| `simDetailEvery` | 10 | `production`: steps between each rank's per-layer and per-head stats |
| `simPromptsPerStep` | 128 | `production`: GRPO prompts per step, one record each |
| `simRunsPerTask` | All runs in one task | Splits the fleet into ECS tasks of at most this many runs |
| `kinesisShards` | Automatic | Shard count; automatic keeps each shard under about 1,000 records/s, at least 4 |
| `flinkParallelism` | 1 | Managed Flink parallelism; changing it restarts the job from a snapshot |

For each load stage, deploy with the flags (and without `-c simulator=false`), let the fleet run,
then measure. Both reports query InfluxDB through the host, so run
`scripts/preflight.sh --start-host` first.

```bash
scripts/deploy.sh -c simRuns=400 -c simRunsPerTask=100
scripts/throughput.sh measure 10   # Kinesis, Flink, connector, and control loop; CloudWatch lags 1-3 minutes
scripts/cardinality.sh             # series and points per table, and how long the key queries take
```

Deploy again without the flags to return to the default fleet.

Kinesis changes a stream's shard count to at most double, or at least half, its current count at a
time, and at most 10 times a day. If a deploy whose flags call for a bigger change (for example,
`-c simTelemetry=production`, about 37 shards, from the default 4, or back) fails on the stream,
step there with `-c kinesisShards` (8, 16, 32, then the flags), and back the same way.

</details>

## Changing the sample

- **Flink state.** The job restores its detector state from the latest snapshot on every update. If
  a change can't restore it (for example, removing or renaming a stateful operator), deploy once
  with `-c flinkRestore=skip`.
- **Cluster layout.** `deploy.sh` creates the cluster's node layout once, as parameter group
  `training-watchdog-enterprise-3node`. Parameter groups can't be changed or deleted, so a new
  layout needs a new name.

## Production considerations

This is a sample. Before you adapt it:

- **Grafana:** one shared admin login, state inside the container, one task. Use your identity
  provider and persistent storage, or Amazon Managed Grafana.
- **Alerting:** nothing notifies a person. Add alerts, especially for `HELDOUT_DECLINE`.
- **Retention:** deleting the stack deletes the InfluxDB data, and there are no backups.
- **Trainer restarts:** the trainer keeps its checkpoint index and applied commands in memory. A
  restarted trainer reads only incidents from the minute before it started, so it can miss a
  `STOP`, and a reapplied `ROLLBACK` restores the initial weights. Persist both, so each command
  applies once.
- **Telemetry trust:** records carry no producer identity, so anyone who can write to the stream
  can make the watchdog act on any run. Grant `kinesis:PutRecords` only to your trainers.
- **Strict check:** if you check only a sample of candidates for strict correctness, the
  paid-but-wrong rate gets noisier; tune `hackPaidWrongRise` against healthy runs checked the same way.
  If a check can fail (a timeout, say), leave the rate out of that step: this trainer would count the
  answers as wrong.
- **Early hacking:** the detector acts on a rise in the paid-but-wrong rate, not its level. Exploitation
  before the baseline is set (`hackBaselineSteps`) raises the baseline and can delay the `STOP`; from a
  baseline above 0.85, a rise of 0.15 is impossible, so a decline only gets an `ADVISE`. Alert on a high
  starting rate.
- **Late step summaries:** the divergence detector never revisits a match. If an earlier step's
  summary arrives late, after a later spike has matched, the rollback can restore a checkpoint
  that already includes the faulty update.
- **Wide scans:** the polls share the query-only node with the dashboards, so wide queries can slow
  them. Bound queries by run or time.
- **Final adapters:** a GRPO run with no incident saves no adapters. Save your final and best ones.

## Tear down

```bash
scripts/destroy.sh   # the same settings and account check as deploy.sh; asks before deleting
```

This deletes everything in the stack, including the InfluxDB cluster and its data and the host
and its compile cache. The parameter group remains (there's no delete API); it costs nothing.

## License

This sample is licensed under the MIT-0 License; see the repository's [LICENSE](../../../LICENSE).
The portions listed under Attribution are under the Apache-2.0 License.

## Attribution

Portions of `infra/lib/flink-application-lifecycle.ts` and `infra/lambda/flink-application-lifecycle/`
come from the connector's Apache-2.0 Managed Flink example in
[amazon-timestream-tools](https://github.com/awslabs/amazon-timestream-tools/tree/mainline/integrations/flink_connector/flink-connector-influxdb).
