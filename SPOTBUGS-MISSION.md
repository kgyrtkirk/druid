<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
  -->

# 🐛 SpotBugs Measurement Mission

## 🎯 Goal

Druid excludes many SpotBugs patterns globally in `codestyle/spotbugs-exclude.xml`.
This work enables a chosen group of these patterns and counts the findings per pattern and per module.
The counts show which patterns are free to enable now, and which patterns need code fixes first.

## 🌿 Workspace

| Item | Value |
|---|---|
| Worktree | `/home/dev/druid-spotbugs` |
| Branch | `spotbugs-concurrency-measure`, tracks `apache/master` |
| Base commit | `6a0206186b6` |
| Measurement PR | https://github.com/kgyrtkirk/druid/pull/1455 (fork) |

The user commits and pushes. Do not commit, push or write to the PR unless the user asks.

## 🔬 Patterns under test

| Group | Patterns |
|---|---|
| Locks and concurrency | `AT_NONATOMIC_64BIT_PRIMITIVE`, `AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE`, `AT_OPERATION_SEQUENCE_ON_CONCURRENT_ABSTRACTION`, `AT_STALE_THREAD_WRITE_OF_PRIMITIVE`, `DC_DOUBLECHECK`, `IS2_INCONSISTENT_SYNC`, `JLM_JSR166_UTILCONCURRENT_MONITORENTER`, `SWL_SLEEP_WITH_LOCK_HELD`, `UL_UNRELEASED_LOCK_EXCEPTION_PATH`, `USO_UNSAFE_ACCESSIBLE_OBJECT_SYNCHRONIZATION`, `USO_UNSAFE_EXPOSED_OBJECT_SYNCHRONIZATION`, `USO_UNSAFE_METHOD_SYNCHRONIZATION`, `USO_UNSAFE_OBJECT_SYNCHRONIZATION` |
| Resource leaks | `OS_OPEN_STREAM`, `OBL_UNSATISFIED_OBLIGATION` |

## ⚙️ Branch changes

| File | Change |
|---|---|
| `codestyle/spotbugs-exclude.xml` | Removes the global `<Bug pattern=.../>` line of each enabled pattern. A pattern stays excluded until its findings are fixed. |
| `.github/scripts/static-checks-maven.sh` | Runs `spotbugs:spotbugs` with SARIF output, then runs `spotbugs-report.sh`. |
| `.github/scripts/spotbugs-report.sh` | Reads all `target/spotbugsSarif.json` files, writes `::error` annotations and a job summary, and exits 1 when findings exist. |
| `.github/workflows/worker.yml` | Adds `**/target/spotbugsXml.xml` to the artifact that the job uploads on failure. |

## 📜 Decisions

Keep these decisions. The user gave them explicitly.

* The CI job must fail when SpotBugs reports a finding. Do not set `spotbugs.failOnError=false` without a different gate.
* Do not use `spotbugs:check` with `--fail-at-end`. Maven skips all downstream modules of a failed module, so a finding in `processing` hides the findings of `server`, `sql` and the extensions.
* Do not gate with `find` and `grep` over XML files. The gate is `spotbugs-report.sh`, which reads SARIF with `jq`.
* Do not add a third-party action. Apache permits only the actions in its allowlist. `jwgmeligmeyling/spotbugs-github-action` uses the Checks API, which fails on fork PRs. `github/codeql-action/upload-sarif` needs `security-events: write`.
* Do not add narration comments to scripts or code.
* Enable one pattern per commit, easiest first. Each commit must have zero SpotBugs findings.

## 🚦 Progress

For each pattern: fix the findings, or add a narrow `<Match>` with a reason for a false positive.
Then remove the global `<Bug pattern=.../>` line, run SpotBugs and the unit tests of the changed modules, and commit.

| Pattern | Status |
|---|---|
| `DC_DOUBLECHECK` | Enabled |
| `SWL_SLEEP_WITH_LOCK_HELD` | Enabled |
| `IS2_INCONSISTENT_SYNC` | Enabled. `SketchAggregator.get()` had a real check-then-use race with `close()`. |
| `OS_OPEN_STREAM` | Enabled. The only finding is a false positive on `WriteOutBytes`, with a narrow `<Match>`. |
| `AT_OPERATION_SEQUENCE_ON_CONCURRENT_ABSTRACTION` | Enabled. The detector ignores locks, and all 3 findings hold a lock that every map writer holds. Each has a narrow `<Match>`. |
| `OBL_UNSATISFIED_OBLIGATION` | Enabled. Three emitter config readers now close their stream. `DruidPreparedStatement.execute()` is a false positive with a narrow `<Match>`. |
| `AT_NONATOMIC_64BIT_PRIMITIVE` | Enabled. Two cross-thread `long` fields are now `volatile`. `BatchAppenderator.bytesCurrentlyInMemory` is used by one thread only and has a narrow `<Match>`. |
| `UL_UNRELEASED_LOCK_EXCEPTION_PATH` | Enabled. Real lock leaks fixed in `FixedBucketsHistogram`, `TaskLockbox`, `TaskQueue` and `RabbitStreamSupervisor`. `PartialSegmentFileMapperV10` now reads each array lock into a local once. |
| `USO_UNSAFE_ACCESSIBLE_OBJECT_SYNCHRONIZATION` | Enabled. `HttpRemoteTaskRunner` locks a private object, `OnHeapAggregateProjection` lost a lock that guarded nothing, and the metadata caches share `markServerViewInitialized()`. `SafeWritableMemory.buffer` and the driver `segments` map are intended locks with narrow `<Match>` entries. |
| `USO_UNSAFE_EXPOSED_OBJECT_SYNCHRONIZATION` | Enabled. All 13 findings came from the synthetic accessor that `markServerViewInitialized()` removed. |
| `AT_STALE_THREAD_WRITE_OF_PRIMITIVE` | Enabled. Cross-thread flags are `volatile`, `SegmentHolder.runsInQueue` is an `AtomicInteger`, and single-consumer classes have `@NotThreadSafe`. `ChainedProcessorManager.firstExhausted` was a real lost-wakeup race. `StreamingMergeSortedGrouper`, `CliCoordinator` and the `BatchAppenderator` counters have narrow `<Match>` entries. |
| `AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE` | Enabled. `TmpFileSegmentWriteOutMedium.close()` had a real lost update on the shared file counter. `ServerHolder` and `GluedRACsIterator` have `@NotThreadSafe`. `AutoTypeColumnIndexer.estimatedFieldKeySize` and `AbstractSegmentMetadataCache.totalSegments` have narrow `<Match>` entries. |
| `JLM_JSR166_UTILCONCURRENT_MONITORENTER` | Excluded. About 60 findings in 24 classes, mostly `synchronized` on a `ConcurrentMap` in task runners, emitters and lookups. The fix is a dedicated lock object per class. Not started. |
| `USO_UNSAFE_METHOD_SYNCHRONIZATION` | Excluded on purpose. 25 findings in 7 classes. This `SECURITY` rule (CERT LCK00-J) guards against untrusted code that locks a monitor, and Druid runs no untrusted code in its process. |
| `USO_UNSAFE_OBJECT_SYNCHRONIZATION` | Excluded on purpose. 25 findings in 7 classes, for the same reason. The fix would change `wait`/`notify` code in `ForkingTaskRunner` and `ThreadingTaskRunner`. |

`SharedVariableAtomicityDetector` skips any class with an annotation whose name ends with `NotThreadSafe`. Use `javax.annotation.concurrent.NotThreadSafe` only when the class contract really is single-threaded.

`FindImproperSynchronization` (the `USO_*` patterns) treats every `return` of a lock field as exposure, also in compiler-generated accessors. An inner class that uses a `protected` lock of a parent class in another package makes such an accessor.

Open issue outside the patterns: two threads can both see that the first stage of `ChainedProcessorManager` is complete and both call `restFactory.apply`. Then the second `ProcessorManager` leaks.

To measure excluded patterns again, remove their global lines in the working tree only, run the local full run, save the SARIF results, and restore the exclude file with `git checkout`.

## 🧪 Local run

Start Maven in the worktree root, because the filter path in `pom.xml` (`<excludeFilterFile>codestyle/spotbugs-exclude.xml</excludeFilterFile>`) is relative.

```bash
cd /home/dev/druid-spotbugs
mvn -B -T 8 test-compile spotbugs:spotbugs --fail-at-end -pl '!benchmarks,!distribution' \
  -Pskip-static-checks -Dspotbugs.skip=false -Dweb.console.skip=true \
  -Dspotbugs.sarifOutput=true -Dspotbugs.sarifFullPath=true
```

The `skip-static-checks` profile sets `spotbugs.skip=true`, and `-Dspotbugs.skip=false` sets it back.
Use `test-compile`, not `compile`, because the reactor resolves test-jar dependencies only after `test-compile`.

Count the findings per pattern:

```bash
shopt -s globstar
jq -n '[inputs | .runs[].results[].ruleId] | group_by(.) | map({(.[0]): length}) | add' **/target/spotbugsSarif.json
```

## 📊 Results

Local full run on 2026-12-11, with the filter of commit `6daa64aa2ab`. The run analyzed 76 modules and found 198 findings.

| Pattern | Findings | Verdict |
|---|---:|---|
| `DC_DOUBLECHECK` | 0 | Free to enable |
| `SWL_SLEEP_WITH_LOCK_HELD` | 0 | Free to enable |
| `OS_OPEN_STREAM` | 1 | Needs fixes |
| `AT_OPERATION_SEQUENCE_ON_CONCURRENT_ABSTRACTION` | 3 | Needs fixes |
| `OBL_UNSATISFIED_OBLIGATION` | 4 | Needs fixes |
| `AT_NONATOMIC_64BIT_PRIMITIVE` | 6 | Needs fixes |
| `IS2_INCONSISTENT_SYNC` | 7 | Needs fixes |
| `USO_UNSAFE_ACCESSIBLE_OBJECT_SYNCHRONIZATION` | 7 | Needs fixes |
| `UL_UNRELEASED_LOCK_EXCEPTION_PATH` | 9 | Needs fixes |
| `USO_UNSAFE_EXPOSED_OBJECT_SYNCHRONIZATION` | 13 | Needs fixes |
| `AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE` | 17 | Needs fixes |
| `AT_STALE_THREAD_WRITE_OF_PRIMITIVE` | 17 | Needs fixes |
| `USO_UNSAFE_METHOD_SYNCHRONIZATION` | 25 | Needs fixes |
| `USO_UNSAFE_OBJECT_SYNCHRONIZATION` | 25 | Needs fixes |
| `JLM_JSR166_UTILCONCURRENT_MONITORENTER` | 64 | Needs fixes |

<details><summary>Findings per module</summary>

| Module | Findings |
|---|---:|
| `indexing-service` | 53 |
| `server` | 52 |
| `processing` | 30 |
| `sql` | 19 |
| `multi-stage-query` | 8 |
| `extensions-core/lookups-cached-single` | 7 |
| `jdbc-driver` | 5 |
| `extensions-core/kubernetes-overlord-extensions` | 5 |
| `extensions-contrib/ambari-metrics-emitter` | 3 |
| `services` | 2 |
| `extensions-core/kafka-extraction-namespace` | 2 |
| `extensions-core/histogram` | 2 |
| `extensions-contrib/opentsdb-emitter` | 2 |
| `extensions-core/druid-catalog` | 1 |
| `extensions-core/datasketches` | 1 |
| `extensions-contrib/statsd-emitter` | 1 |
| `extensions-contrib/rabbit-stream-indexing-service` | 1 |
| `extensions-contrib/prometheus-emitter` | 1 |
| `extensions-contrib/influxdb-emitter` | 1 |
| `extensions-contrib/graphite-emitter` | 1 |
| `extensions-contrib/dropwizard-emitter` | 1 |

</details>

All 13 `USO_UNSAFE_EXPOSED_OBJECT_SYNCHRONIZATION` findings come from `sql`, on the `lock` field that `BrokerSegmentMetadataCache` gets from `server/src/main/java/org/apache/druid/segment/metadata/AbstractSegmentMetadataCache.java`.
SpotBugs cannot find this source file in `sql`, so the SARIF path is `org/apache/druid/segment/metadata/AbstractSegmentMetadataCache.java` with no module prefix, and the `::error` annotation does not attach to a file.
