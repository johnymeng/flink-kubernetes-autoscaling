/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.metrics;

/** Attempt-scoped counters acquired together on the TaskManager. */
public final class TaskCounterSample {
    public final String attemptId;
    public final long sequence;
    public final long sampledAtMillis;
    public final long relativeNanos;
    public final long read;
    public final long written;
    public final long busy;
    public final long idle;
    public final long backpressured;

    public TaskCounterSample(
            String attemptId,
            long sequence,
            long sampledAtMillis,
            long relativeNanos,
            long read,
            long written,
            long busy,
            long idle,
            long backpressured) {
        if (attemptId == null
                || attemptId.isBlank()
                || attemptId.indexOf('|') >= 0
                || sequence <= 0
                || sampledAtMillis <= 0
                || read < 0
                || written < 0
                || busy < -1
                || idle < -1
                || backpressured < -1) {
            throw new IllegalArgumentException("Invalid task counter sample");
        }
        this.attemptId = attemptId;
        this.sequence = sequence;
        this.sampledAtMillis = sampledAtMillis;
        this.relativeNanos = relativeNanos;
        this.read = read;
        this.written = written;
        this.busy = busy;
        this.idle = idle;
        this.backpressured = backpressured;
    }

    public String encode() {
        return "1|"
                + attemptId
                + "|"
                + sequence
                + "|"
                + sampledAtMillis
                + "|"
                + relativeNanos
                + "|"
                + read
                + "|"
                + written
                + "|"
                + busy
                + "|"
                + idle
                + "|"
                + backpressured;
    }

    public static TaskCounterSample decode(String packed) {
        var fields = packed.split("[|]", -1);
        if (fields.length != 10 || !"1".equals(fields[0])) {
            throw new IllegalArgumentException("Invalid task counter sample format");
        }
        return new TaskCounterSample(
                fields[1],
                Long.parseLong(fields[2]),
                Long.parseLong(fields[3]),
                Long.parseLong(fields[4]),
                Long.parseLong(fields[5]),
                Long.parseLong(fields[6]),
                Long.parseLong(fields[7]),
                Long.parseLong(fields[8]),
                Long.parseLong(fields[9]));
    }
}
