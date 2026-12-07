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

package io.a4s.core;

import io.a4s.api.CachePoint;
import io.a4s.api.OperatorConfiguration;
import io.a4s.api.OperatorMetrics;
import io.a4s.api.PolicyConfiguration;
import io.a4s.api.ThroughputCalibration;
import java.util.List;
import java.util.OptionalDouble;
import java.util.OptionalLong;

/** Uses local measurements to set the reference rate for the model's relative cache costs. */
public final class CalibratedLatencyModel implements PerformanceModel {
    private final FixedLatencyModel fixed;
    private final ThroughputCalibration calibration;

    public CalibratedLatencyModel(PolicyConfiguration policy, ThroughputCalibration calibration) {
        this.fixed = new FixedLatencyModel(policy);
        this.calibration = calibration;
    }

    @Override
    public OptionalLong minimumCacheBytes(
            OperatorMetrics current, int parallelism, List<CachePoint> measuredCurve) {
        var factor = factor(current, measuredCurve);
        return factor.isPresent()
                ? fixed.minimumCacheBytes(parallelism,
                        current.targetRecordsPerSecond / factor.getAsDouble(), measuredCurve)
                : OptionalLong.empty();
    }

    @Override
    public OptionalDouble predict(OperatorMetrics current, OperatorConfiguration candidate) {
        var curve = current.histogram == null ? current.missRateCurve
                : MissRateCurves.fromHistogram(current.histogram);
        return predict(current, candidate, curve);
    }

    @Override
    public OptionalDouble predict(
            OperatorMetrics current, OperatorConfiguration candidate, List<CachePoint> measuredCurve) {
        var factor = factor(current, measuredCurve);
        var original = fixed.predict(current, candidate, measuredCurve);
        if (factor.isEmpty() || original.isEmpty()) {
            return OptionalDouble.empty();
        }
        double rate = original.getAsDouble() * factor.getAsDouble();
        return Double.isFinite(rate) ? OptionalDouble.of(rate) : OptionalDouble.empty();
    }

    private OptionalDouble factor(OperatorMetrics current, List<CachePoint> measuredCurve) {
        var reference = fixed.predict(current, calibration.allocation, measuredCurve);
        if (!calibration.backlogged || reference.isEmpty()) {
            return OptionalDouble.empty();
        }
        double nominal = reference.getAsDouble();
        double weight = calibration.observationWeight;
        double measured = calibration.observedRecordsPerSecond();
        var range = calibration.localRateRange;
        // Keep the earlier arithmetic for exact replay of requests without local rate history.
        double factor = 1 - weight + weight * measured / nominal;
        if (range != null) {
            double boundedPrior =
                    Math.max(range.minimumRecordsPerSecond,
                            Math.min(range.maximumRecordsPerSecond, nominal));
            factor = (weight * measured + (1 - weight) * boundedPrior) / nominal;
        }
        return factor > 0 && Double.isFinite(factor)
                ? OptionalDouble.of(factor) : OptionalDouble.empty();
    }
}
