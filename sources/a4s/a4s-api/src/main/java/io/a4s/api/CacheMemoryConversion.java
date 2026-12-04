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

package io.a4s.api;

import java.beans.ConstructorProperties;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Objects;

/** Physical cache capacity supplied by a managed reservation, as a positive fraction. */
public final class CacheMemoryConversion {
    public final BigDecimal numerator;
    public final long denominator;

    @ConstructorProperties({"numerator", "denominator"})
    public CacheMemoryConversion(BigDecimal numerator, long denominator) {
        Objects.requireNonNull(numerator, "numerator");
        Checks.require(
                denominator > 0
                        && numerator.scale() >= 0
                        && numerator.scale() <= 18
                        && numerator.signum() > 0
                        && numerator.compareTo(BigDecimal.valueOf(denominator)) <= 0,
                "Invalid physical cache fraction");
        this.numerator = numerator;
        this.denominator = denominator;
    }

    public long managedBytesForCache(long cacheBytes) {
        Checks.require(cacheBytes >= 0, "Negative cache size");
        return BigDecimal.valueOf(cacheBytes)
                .multiply(BigDecimal.valueOf(denominator))
                .divide(numerator, 0, RoundingMode.CEILING)
                .longValueExact();
    }

    public long cacheBytesForManaged(long managedBytes) {
        Checks.require(managedBytes >= 0, "Negative managed size");
        return BigDecimal.valueOf(managedBytes)
                .multiply(numerator)
                .divide(BigDecimal.valueOf(denominator), 0, RoundingMode.FLOOR)
                .longValueExact();
    }
}
