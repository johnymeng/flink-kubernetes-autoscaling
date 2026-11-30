/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.autoscaler.a4s;

import java.util.List;
import java.util.Optional;

/** Forecasts realized throughput at the current task and cache configuration. */
public final class OnlineWallThroughput {

    public static final long FORECAST_SECONDS = 60;
    public static final int INTERVALS = 3;

    private OnlineWallThroughput() {}

    /**
     * The intervals are consecutive slices of a completed observation window. Records in the
     * forecast horizon have yet to be processed.
     */
    public static Optional<Estimate> from(List<List<CacheCostSample>> snapshots) {
        int intervals = snapshots.size() - 1;
        if ((intervals != 1 && intervals != INTERVALS) || snapshots.get(0).isEmpty()) {
            return Optional.empty();
        }

        int tasks = snapshots.get(0).size();
        double[] records = new double[intervals];
        double[] seconds = new double[intervals];
        double totalRecords = 0;
        double totalSeconds = 0;
        for (int interval = 0; interval < intervals; interval++) {
            var before = snapshots.get(interval);
            var after = snapshots.get(interval + 1);
            if (before.size() != tasks || after.size() != tasks) {
                return Optional.empty();
            }
            double intervalRate = 0;
            for (int task = 0; task < tasks; task++) {
                var start = before.get(task);
                var end = after.get(task);
                if (!OnlineCacheCost.sameAllocation(start, end, task)
                        || start.getObservedAtMillis() <= 0 || start.getRecordsIn() < 0
                        || end.getObservedAtMillis() <= start.getObservedAtMillis()
                        || end.getRecordsIn() < start.getRecordsIn()) {
                    return Optional.empty();
                }
                double elapsed = (end.getObservedAtMillis() - start.getObservedAtMillis()) / 1000.0;
                if (interval == intervals - 1) {
                    double span = (end.getObservedAtMillis()
                            - snapshots.get(0).get(task).getObservedAtMillis()) / 1000.0;
                    if (span < OnlineCacheCost.MIN_WINDOW_SECONDS
                            || span > OnlineCacheCost.MAX_WINDOW_SECONDS) {
                        return Optional.empty();
                    }
                }
                intervalRate += (end.getRecordsIn() - start.getRecordsIn()) / elapsed;
                seconds[interval] += elapsed / tasks;
            }
            // Each subtask reports its own observation time.
            records[interval] = intervalRate * seconds[interval];
            totalSeconds += seconds[interval];
            totalRecords += records[interval];
        }

        double observed = totalRecords / totalSeconds;
        double projected = intervals == 1 || observed == 0
                ? observed : forecast(records, seconds, totalRecords, totalSeconds);
        return Optional.of(new Estimate(observed, projected));
    }

    private static double forecast(
            double[] records, double[] seconds, double totalRecords, double totalSeconds) {
        double observed = totalRecords / totalSeconds;
        for (int i = 0; i < INTERVALS; i++) {
            if (records[i] == 0 || seconds[i] < totalSeconds / (2 * INTERVALS)) {
                return observed;
            }
        }

        // Model increasing wall seconds per record against cumulative records processed.
        // An uneven supply of input can resemble work growth. Check a past prediction
        // on the third slice before extending the trend into the next minute.
        double first = seconds[0] / records[0];
        double middle = seconds[1] / records[1];
        double last = seconds[2] / records[2];
        if (!(first < middle && middle < last)) {
            return observed;
        }
        double earlySlope = 2 * (middle - first) / (records[0] + records[1]);
        double startOfThird = middle + earlySlope * records[1] / 2;
        double predictedThirdRate = rateOverHorizon(startOfThird, earlySlope, seconds[2]);
        if (Math.abs(predictedThirdRate - 1 / last) >= Math.abs(1 / middle - 1 / last)) {
            return observed;
        }
        double lateSlope = 2 * (last - middle) / (records[1] + records[2]);
        double slope = Math.min(earlySlope, lateSlope);
        double currentCost = last + slope * records[2] / 2;
        return Math.max(observed / 2, rateOverHorizon(currentCost, slope, FORECAST_SECONDS));
    }

    private static double rateOverHorizon(double initialCost, double slope, double seconds) {
        // Solve seconds = initialCost * records + slope * records^2 / 2.
        return 2 / (initialCost + Math.sqrt(initialCost * initialCost + 2 * slope * seconds));
    }

    public static final class Estimate {
        private final double observedRecordsPerSecond;
        private final double forecastRecordsPerSecond;

        private Estimate(double observedRecordsPerSecond, double forecastRecordsPerSecond) {
            this.observedRecordsPerSecond = observedRecordsPerSecond;
            this.forecastRecordsPerSecond = forecastRecordsPerSecond;
        }

        public double getObservedRecordsPerSecond() {
            return observedRecordsPerSecond;
        }

        public double getForecastRecordsPerSecond() {
            return forecastRecordsPerSecond;
        }
    }
}
