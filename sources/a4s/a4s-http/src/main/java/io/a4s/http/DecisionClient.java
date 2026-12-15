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

package io.a4s.http;

import io.a4s.api.EvaluationRequest;
import io.a4s.api.ScalingPlan;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

public final class DecisionClient {
    private final HttpClient http =
            HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .followRedirects(HttpClient.Redirect.NEVER)
                    .build();

    public ScalingPlan evaluate(URI base, Duration timeout, EvaluationRequest request)
            throws IOException, InterruptedException {
        return evaluate(base, timeout, request, null);
    }

    /** Report the timing of a successful evaluation to an optional benchmark observer. */
    public ScalingPlan evaluate(
            URI base,
            Duration timeout,
            EvaluationRequest request,
            Consumer<Timings> observer)
            throws IOException, InterruptedException {
        if (!("http".equals(base.getScheme()) || "https".equals(base.getScheme()))
                || base.getHost() == null
                || base.getUserInfo() != null
                || base.getFragment() != null
                || base.getQuery() != null
                || !(base.getPath().isEmpty() || base.getPath().equals("/"))) {
            throw new IllegalArgumentException("Expected the HTTP(S) origin of the A4S runner");
        }
        long started = System.nanoTime();
        boolean singleRescale = request.policy.singleRescaleEnabled;
        boolean ordered = !singleRescale && Wire.hasOrderedCapacity(request);
        byte[] requestBody = Wire.encode(request);
        long encodeNanos = observer == null ? 0 : System.nanoTime() - started;
        String path = singleRescale
                ? Wire.SINGLE_RESCALE_PATH
                : ordered ? Wire.ORDERED_CAPACITY_PATH : "/v1/evaluate";
        var response = exchange(base.resolve(path), remaining(timeout, started), requestBody);
        if (ordered && response.statusCode() == 404) {
            // V1 runners without the extension reject its route without evaluating the request.
            long encodingStarted = observer == null ? 0 : System.nanoTime();
            requestBody = Wire.encodeLegacyEvaluation(request);
            if (observer != null) {
                encodeNanos += System.nanoTime() - encodingStarted;
            }
            response = exchange(base.resolve("/v1/evaluate"), remaining(timeout, started), requestBody);
        }
        if (singleRescale && response.statusCode() == 404) {
            throw new IOException("The A4S runner does not support the single-rescale policy");
        }
        if (response.statusCode() != 200) {
            throw new IOException("A4S runner returned HTTP " + response.statusCode());
        }
        long received = observer == null ? 0 : System.nanoTime();
        byte[] responseBody = response.body();
        var plan = Wire.decode(responseBody, ScalingPlan.class);
        if (observer != null) {
            observer.accept(
                    new Timings(
                            requestBody.length,
                            responseBody.length,
                            encodeNanos,
                            received - started - encodeNanos,
                            System.nanoTime() - received));
        }
        return plan;
    }

    private static Duration remaining(Duration timeout, long started) throws IOException {
        long nanos = timeout.toNanos() - (System.nanoTime() - started);
        if (nanos <= 0) {
            throw new IOException("A4S request timed out");
        }
        return Duration.ofNanos(nanos);
    }

    private HttpResponse<byte[]> exchange(URI endpoint, Duration timeout, byte[] requestBody)
            throws IOException, InterruptedException {
        var outgoing =
                HttpRequest.newBuilder(endpoint)
                        .timeout(timeout)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(requestBody))
                        .build();
        var inFlight = http.sendAsync(outgoing, response -> new BoundedBody());
        try {
            return inFlight.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IOException("A4S request failed or timed out", e);
        } finally {
            if (!inFlight.isDone()) {
                inFlight.cancel(true);
            }
        }
    }

    /** Payload sizes and elapsed wall-clock time in the HTTP client's three phases. */
    public static final class Timings {
        public final int requestBytes;
        public final int responseBytes;
        public final long encodeNanos;
        public final long exchangeNanos;
        public final long decodeNanos;

        private Timings(
                int requestBytes,
                int responseBytes,
                long encodeNanos,
                long exchangeNanos,
                long decodeNanos) {
            this.requestBytes = requestBytes;
            this.responseBytes = responseBytes;
            this.encodeNanos = encodeNanos;
            this.exchangeNanos = exchangeNanos;
            this.decodeNanos = decodeNanos;
        }
    }

    private static final class BoundedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private Flow.Subscription subscription;

        @Override
        public CompletionStage<byte[]> getBody() {
            return result;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (buffer.remaining() > Wire.MAX_BODY_BYTES - bytes.size()) {
                    subscription.cancel();
                    onError(new IOException("A4S response exceeds the size limit"));
                    return;
                }
                byte[] part = new byte[buffer.remaining()];
                buffer.get(part);
                bytes.writeBytes(part);
            }
            subscription.request(1);
        }

        @Override
        public void onError(Throwable error) {
            result.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            result.complete(bytes.toByteArray());
        }
    }
}
