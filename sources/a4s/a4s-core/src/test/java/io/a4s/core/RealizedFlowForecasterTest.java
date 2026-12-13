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

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RealizedFlowForecasterTest {
    private static final long START = 1_000_000;

    @Test
    void forecastShedsRestoreBurstAfterSixSecondsOfSteadyFlow() {
        var model = new RealizedFlowForecaster();
        long records = 0;
        observe(model, "p4", 0, records);
        for (int tick = 1; tick <= 18; tick++) {
            records += tick <= 12 ? 80_000 : 32_000;
            observe(model, "p4", tick, records);
        }

        var forecast = model.predict(START + 18_000).orElseThrow();
        assertEquals(32_000.0, forecast.recordsPerSecond, 1e-9);
        assertEquals(START + 12_000, forecast.historyStartMillis);
        assertEquals(6_000, forecast.historyCoverageMillis);
    }

    @Test
    void newAttemptWarmsFromOnlyItsOwnMeasurementsAndKeepsMeasuredZero() {
        var model = new RealizedFlowForecaster();
        for (int tick = 0; tick <= 6; tick++) {
            observe(model, "p2", tick, tick * 35_000L);
        }
        assertEquals(35_000.0, model.predict(START + 6_000).orElseThrow().recordsPerSecond, 1e-9);

        for (int tick = 7; tick <= 11; tick++) {
            observe(model, "p4", tick, 0);
        }
        assertTrue(model.predict(START + 11_000).isEmpty());
        observe(model, "p4", 12, 0);
        assertEquals(0.0, model.predict(START + 12_000).orElseThrow().recordsPerSecond, 1e-9);
    }

    @Test
    void duplicateSamplesCannotKeepAForecastFresh() {
        var model = new RealizedFlowForecaster();
        for (int tick = 0; tick <= 6; tick++) {
            observe(model, "p4", tick, tick * 32_000L);
        }
        var duplicate = new RealizedFlowForecaster.Counter(7, START + 6_000, 6_000_000_000L, 192_000);
        model.observe("p4", START + 11_000, Map.of(0, duplicate));
        assertTrue(model.predict(START + 11_000).isEmpty());
    }

    @Test
    void checkpointForecastNeedsPreviouslyScoredEvidenceBeforeShorteningItsWindow() {
        var model = new RealizedFlowForecaster();
        long records = 0;
        int promoted = 0;
        observe(model, "p4", 0, records, RealizedFlowForecaster.CHECKPOINT_IDLE);
        for (int tick = 1; tick <= 96; tick++) {
            int phase = tick % 16;
            long checkpoint = phase >= 7 && phase <= 13 ? tick / 16 : RealizedFlowForecaster.CHECKPOINT_IDLE;
            records += checkpoint >= 0 ? 24_000 : 40_000;
            observe(model, "p4", tick, records, checkpoint);
            var estimate = model.predict(START + tick * 1_000L);
            if (tick == 9) {
                assertEquals(6_000, estimate.orElseThrow().historyCoverageMillis);
                assertTrue(estimate.orElseThrow().recordsPerSecond > 24_000);
            }
            if (checkpoint >= 0 && estimate.isPresent() && estimate.get().historyCoverageMillis < 5_000) {
                promoted++;
                assertEquals(24_000, estimate.get().recordsPerSecond, 1e-9);
            }
        }
        assertTrue(promoted > 0, "Earlier confirmed outcomes should qualify the faster forecast");
        observe(model, "new-attempt", 97, 0, RealizedFlowForecaster.CHECKPOINT_IDLE);
        assertTrue(model.predict(START + 97_000).isEmpty());
    }

    private static void observe(RealizedFlowForecaster model, String identity, int tick, long records) {
        observe(model, identity, tick, records, RealizedFlowForecaster.CHECKPOINT_UNKNOWN);
    }

    private static void observe(RealizedFlowForecaster model, String identity, int tick, long records,
            long checkpoint) {
        long wall = START + tick * 1_000L;
        var counter = new RealizedFlowForecaster.Counter(tick + 1, wall, tick * 1_000_000_000L, records);
        model.observe(identity, wall, Map.of(0, counter), checkpoint);
    }
}
