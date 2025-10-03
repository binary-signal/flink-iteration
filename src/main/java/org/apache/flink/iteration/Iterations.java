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

package org.apache.flink.iteration;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.iteration.config.IterationConfig;
import org.apache.flink.iteration.core.IterationBody;
import org.apache.flink.iteration.core.IterationBodyResult;
import org.apache.flink.iteration.operator.HeadOperator;
import org.apache.flink.iteration.operator.TailOperator;
import org.apache.flink.iteration.utils.DataStreamList;
import org.apache.flink.iteration.utils.ReplayableDataStreamList;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Main entry point for creating iterations in Flink.
 *
 * This class provides static methods to create both bounded and unbounded iterations.
 * Users provide initial variable streams, data streams, and an iteration body that
 * defines the computation logic. The framework handles the feedback loop automatically.
 *
 * <p>During iteration execution, each record has an epoch attached that marks the
 * progress of the iteration:
 * <ul>
 *   <li>All records in initial variable streams and data streams have epoch = 0</li>
 *   <li>For records emitted to non-feedback streams, epoch = input epoch</li>
 *   <li>For records emitted to feedback streams, epoch = input epoch + 1</li>
 * </ul>
 *
 * <p>Example usage for unbounded iteration:
 * <pre>{@code
 * DataStreamList result = Iterations.iterateUnboundedStreams(
 *     DataStreamList.of(initParameters),
 *     DataStreamList.of(dataset),
 *     (variableStreams, dataStreams) -> {
 *         DataStream<double[]> parameters = variableStreams.get(0);
 *         DataStream<Data> dataset = dataStreams.get(0);
 *
 *         DataStream<double[]> newParameters = ...;
 *         DataStream<double[]> output = ...;
 *
 *         return new IterationBodyResult(
 *             DataStreamList.of(newParameters),
 *             DataStreamList.of(output));
 *     });
 * }</pre>
 */
@PublicEvolving
public class Iterations {

    private Iterations() {
        // Private constructor to prevent instantiation
    }

    /**
     * Creates an unbounded iteration that processes possibly unbounded data streams.
     * The iteration will not terminate if at least one of its inputs is unbounded.
     * Otherwise, it will terminate after all inputs are terminated and no more
     * records are iterating.
     *
     * @param initVariableStreams The initial variable streams, which are merged with
     *                           feedback variable streams before being used as input
     *                           to the iteration body.
     * @param dataStreams The non-variable data streams used in the iteration body.
     * @param body The computation logic that takes variable/data streams and returns
     *             feedback/output streams.
     * @return The list of output streams returned by the iteration body.
     */
    public static DataStreamList iterateUnboundedStreams(
            DataStreamList initVariableStreams,
            DataStreamList dataStreams,
            IterationBody body) {

        Objects.requireNonNull(initVariableStreams, "initVariableStreams cannot be null");
        Objects.requireNonNull(dataStreams, "dataStreams cannot be null");
        Objects.requireNonNull(body, "body cannot be null");

        if (initVariableStreams.isEmpty()) {
            throw new IllegalArgumentException("initVariableStreams cannot be empty");
        }

        // Get the execution environment from the first stream
        StreamExecutionEnvironment env = initVariableStreams.get(0)
                .getExecutionEnvironment();

        // Create unique iteration ID
        String iterationId = UUID.randomUUID().toString();

        // Create HEAD operators for variable streams
        List<DataStream<?>> headOutputs = new ArrayList<>();
        for (int i = 0; i < initVariableStreams.size(); i++) {
            DataStream<?> initStream = initVariableStreams.get(i);
            @SuppressWarnings({"unchecked", "rawtypes"})
            SingleOutputStreamOperator<?> headOutput = initStream
                    .transform(
                            "IterationHead-" + i,
                            initStream.getType(),
                            new HeadOperator(iterationId, i, false))
                    .setParallelism(initStream.getParallelism());
            headOutputs.add(headOutput);
        }

        // Create the variable streams for the iteration body
        DataStreamList variableStreams = new DataStreamList(headOutputs);

        // Execute the iteration body
        IterationBodyResult result = body.process(variableStreams, dataStreams);

        // Validate result
        if (result.getFeedbackVariableStreams().size() != initVariableStreams.size()) {
            throw new IllegalStateException(
                    "Number of feedback streams (" + result.getFeedbackVariableStreams().size() +
                    ") must match number of initial variable streams (" +
                    initVariableStreams.size() + ")");
        }

        // Create TAIL operators for feedback streams
        for (int i = 0; i < result.getFeedbackVariableStreams().size(); i++) {
            DataStream<?> feedbackStream = result.getFeedbackVariableStreams().get(i);
            @SuppressWarnings({"unchecked", "rawtypes"})
            SingleOutputStreamOperator<?> tailOp = feedbackStream
                    .transform(
                            "IterationTail-" + i,
                            feedbackStream.getType(),
                            new TailOperator(iterationId, i))
                    .setParallelism(feedbackStream.getParallelism());
        }

        return result.getOutputStreams();
    }

    /**
     * Creates a bounded iteration that processes bounded data streams iteratively
     * until a termination criteria is reached. The iteration terminates when:
     * - The maximum number of rounds is reached (configured in IterationConfig)
     * - The termination criteria stream emits a termination signal
     * - No more variable updates are needed (convergence)
     *
     * @param initVariableStreams The initial variable streams, which are merged with
     *                           feedback variable streams before being used as input
     *                           to the iteration body.
     * @param dataStreams The data streams with replay configuration. Replayed streams
     *                    will be re-read for each iteration round, while non-replayed
     *                    streams must be cached by the iteration body if needed.
     * @param config The configuration for the iteration, including operator lifecycle
     *               and termination settings.
     * @param body The computation logic that takes variable/data streams and returns
     *             feedback/output streams.
     * @return The list of output streams returned by the iteration body.
     */
    public static DataStreamList iterateBoundedStreamsUntilTermination(
            DataStreamList initVariableStreams,
            ReplayableDataStreamList dataStreams,
            IterationConfig config,
            IterationBody body) {

        Objects.requireNonNull(initVariableStreams, "initVariableStreams cannot be null");
        Objects.requireNonNull(dataStreams, "dataStreams cannot be null");
        Objects.requireNonNull(config, "config cannot be null");
        Objects.requireNonNull(body, "body cannot be null");

        if (initVariableStreams.isEmpty()) {
            throw new IllegalArgumentException("initVariableStreams cannot be empty");
        }

        // Get the execution environment from the first stream
        StreamExecutionEnvironment env = initVariableStreams.get(0)
                .getExecutionEnvironment();

        // Create unique iteration ID
        String iterationId = UUID.randomUUID().toString();

        // Create HEAD operators for variable streams (bounded mode)
        List<DataStream<?>> headOutputs = new ArrayList<>();
        for (int i = 0; i < initVariableStreams.size(); i++) {
            DataStream<?> initStream = initVariableStreams.get(i);
            @SuppressWarnings({"unchecked", "rawtypes"})
            SingleOutputStreamOperator<?> headOutput = initStream
                    .transform(
                            "BoundedIterationHead-" + i,
                            initStream.getType(),
                            new HeadOperator(
                                    iterationId,
                                    i,
                                    true,
                                    config.getMaxRounds()))
                    .setParallelism(initStream.getParallelism());
            headOutputs.add(headOutput);
        }

        // Create the variable streams for the iteration body
        DataStreamList variableStreams = new DataStreamList(headOutputs);

        // Handle replayed data streams if needed
        DataStreamList allDataStreams = dataStreams.getAllStreams();

        // Execute the iteration body
        IterationBodyResult result = body.process(variableStreams, allDataStreams);

        // Validate result
        if (result.getFeedbackVariableStreams().size() != initVariableStreams.size()) {
            throw new IllegalStateException(
                    "Number of feedback streams (" + result.getFeedbackVariableStreams().size() +
                    ") must match number of initial variable streams (" +
                    initVariableStreams.size() + ")");
        }

        // Create TAIL operators for feedback streams (bounded mode)
        for (int i = 0; i < result.getFeedbackVariableStreams().size(); i++) {
            DataStream<?> feedbackStream = result.getFeedbackVariableStreams().get(i);
            @SuppressWarnings({"unchecked", "rawtypes"})
            SingleOutputStreamOperator<?> tailOp = feedbackStream
                    .transform(
                            "BoundedIterationTail-" + i,
                            feedbackStream.getType(),
                            new TailOperator(
                                    iterationId,
                                    i,
                                    result.getTerminationCriteria()))
                    .setParallelism(feedbackStream.getParallelism());
        }

        return result.getOutputStreams();
    }

    /**
     * Creates a bounded iteration with default configuration.
     * This is a convenience method that uses the default IterationConfig.
     *
     * @param initVariableStreams The initial variable streams.
     * @param dataStreams The data streams with replay configuration.
     * @param body The iteration body.
     * @return The output streams from the iteration.
     */
    public static DataStreamList iterateBoundedStreamsUntilTermination(
            DataStreamList initVariableStreams,
            ReplayableDataStreamList dataStreams,
            IterationBody body) {
        return iterateBoundedStreamsUntilTermination(
                initVariableStreams,
                dataStreams,
                IterationConfig.newBuilder().build(),
                body);
    }
}
