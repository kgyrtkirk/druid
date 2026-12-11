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
| `codestyle/spotbugs-exclude.xml` | Removes the global `<Bug pattern=.../>` lines of the patterns under test. |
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

The local full run is in progress.
