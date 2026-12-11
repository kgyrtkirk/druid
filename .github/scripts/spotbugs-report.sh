#!/bin/bash

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -e
shopt -s globstar nullglob

reports=(**/target/spotbugsSarif.json)
if [ ${#reports[@]} -eq 0 ]; then
  echo 'No SpotBugs SARIF reports found' >&2
  exit 1
fi

findings=$(jq -n '[inputs | .runs[].results[] | {
  rule: .ruleId,
  text: .message.text,
  file: .locations[0].physicalLocation.artifactLocation.uri,
  line: (.locations[0].physicalLocation.region.startLine // 1)
}]' "${reports[@]}")

if [ "$(jq length <<< "$findings")" -eq 0 ]; then
  echo 'No SpotBugs findings'
  exit 0
fi

jq -r '.[] | "::error file=\(.file),line=\(.line),title=\(.rule)::\(.text)"' <<< "$findings"

jq -r '
  "### 🐛 SpotBugs: \(length) findings",
  "",
  "| Findings | Pattern |",
  "|---:|---|",
  (group_by(.rule) | sort_by(-length)[] | "| \(length) | `\(.[0].rule)` |"),
  "",
  "<details><summary>All findings</summary>",
  "",
  "| Pattern | Location | Description |",
  "|---|---|---|",
  (sort_by(.file, .line)[] | "| `\(.rule)` | `\(.file):\(.line)` | \(.text) |"),
  "",
  "</details>"
' <<< "$findings" >> "${GITHUB_STEP_SUMMARY:-/dev/stdout}"

exit 1
