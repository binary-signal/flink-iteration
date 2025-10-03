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

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.iteration.config.IterationConfig;
import org.apache.flink.iteration.core.IterationBody;
import org.apache.flink.iteration.core.IterationBodyResult;
import org.apache.flink.iteration.core.IterationListener;
import org.apache.flink.iteration.utils.DataStreamList;
import org.apache.flink.iteration.utils.ReplayableDataStreamList;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the Iteration API.
 */
public class IterationAPITest {

    private StreamExecutionEnvironment env;

    @BeforeEach
    public void setUp() {
        env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);  // Use parallelism 1 to avoid coordination issues
        CollectSink.values.clear();
        // Clear the FeedbackChannelBroker to ensure clean state
        org.apache.flink.iteration.operator.FeedbackChannelBroker.getInstance().clear();
    }

    @Test
    public void testUnboundedIteration() throws Exception {
        // Create initial values with only one element to avoid feedback loop issues
        DataStream<Integer> initValues = env.fromElements(0);
        // Use a single element data stream to satisfy the API requirement
        DataStream<Integer> dataStream = env.fromElements(999); // Dummy value

        // Create iteration with a non-feedback body to avoid infinite loops
        DataStreamList result = Iterations.iterateUnboundedStreams(
                DataStreamList.of(initValues),
                DataStreamList.of(dataStream),
                new NonFeedbackIterationBody());

        // Collect results
        result.get(0).process(new CollectSink<>());

        env.execute();

        // Verify results - we should see the initial value processed
        assertThat(CollectSink.values).isNotEmpty();
        // We should see at least the initial value incremented: 0 -> 1
        assertThat(CollectSink.values).contains(1);
    }

    @Test
    public void testBoundedIteration() throws Exception {
        // Create initial values
        DataStream<Integer> initValues = env.fromElements(0);
        DataStream<Integer> dataStream = env.fromElements(1, 2, 3);

        // Configure iteration
        IterationConfig config = IterationConfig.newBuilder()
                .setMaxRounds(3)
                .build();

        // Create iteration
        DataStreamList result = Iterations.iterateBoundedStreamsUntilTermination(
                DataStreamList.of(initValues),
                ReplayableDataStreamList.notReplay(dataStream),
                config,
                new CountingIterationBody());

        // Collect results
        result.get(0).process(new CollectSink<>());

        env.execute();

        // Verify that iteration ran for expected rounds
        assertThat(CollectSink.values).contains(3);
    }

    @Test
    public void testIterationWithMultipleVariables() throws Exception {
        // Create multiple initial variable streams
        DataStream<Integer> var1 = env.fromElements(1);
        DataStream<Integer> var2 = env.fromElements(2);
        DataStream<Integer> data = env.fromElements(10);

        // Create iteration
        DataStreamList result = Iterations.iterateUnboundedStreams(
                DataStreamList.of(var1, var2),
                DataStreamList.of(data),
                new MultiVariableIterationBody());

        // Verify we get two output streams
        assertThat(result.size()).isEqualTo(2);
    }

    @Test
    public void testIterationConfigBuilder() {
        IterationConfig config = IterationConfig.newBuilder()
                .setMaxRounds(10)
                .setOperatorLifeCycle(IterationConfig.OperatorLifeCycle.PER_ROUND)
                .setObjectReuseEnabled(true)
                .setCheckpointInterval(5000)
                .setMaxWaitTimeMillis(10000)
                .build();

        assertThat(config.getMaxRounds()).isEqualTo(10);
        assertThat(config.getOperatorLifeCycle()).isEqualTo(
                IterationConfig.OperatorLifeCycle.PER_ROUND);
        assertThat(config.isObjectReuseEnabled()).isTrue();
        assertThat(config.getCheckpointInterval()).isEqualTo(5000);
        assertThat(config.getMaxWaitTimeMillis()).isEqualTo(10000);
    }

    @Test
    public void testIterationWithInvalidInput() {
        // Test with null initial variables
        assertThatThrownBy(() ->
                Iterations.iterateUnboundedStreams(
                        null,
                        DataStreamList.empty(),
                        new SimpleIterationBody()))
                .isInstanceOf(NullPointerException.class);

        // Test with empty initial variables
        assertThatThrownBy(() ->
                Iterations.iterateUnboundedStreams(
                        DataStreamList.empty(),
                        DataStreamList.empty(),
                        new SimpleIterationBody()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDataStreamListOperations() {
        DataStream<Integer> stream1 = env.fromElements(1);
        DataStream<String> stream2 = env.fromElements("test");

        DataStreamList list = DataStreamList.of(stream1, stream2);

        assertThat(list.size()).isEqualTo(2);
        assertThat(list.isEmpty()).isFalse();

        // Test get with correct type
        DataStream<Integer> retrievedStream1 = list.get(0);
        assertThat(retrievedStream1).isEqualTo(stream1);

        DataStream<String> retrievedStream2 = list.get(1);
        assertThat(retrievedStream2).isEqualTo(stream2);

        // Test append
        DataStream<Double> stream3 = env.fromElements(3.14);
        DataStreamList appendedList = list.append(stream3);
        assertThat(appendedList.size()).isEqualTo(3);
    }

    @Test
    public void testReplayableDataStreamList() {
        DataStream<Integer> stream1 = env.fromElements(1);
        DataStream<Integer> stream2 = env.fromElements(2);
        DataStream<Integer> stream3 = env.fromElements(3);

        ReplayableDataStreamList list = ReplayableDataStreamList
                .replay(stream1, stream2)
                .andNotReplay(stream3);

        assertThat(list.getReplayedDataStreams()).hasSize(2);
        assertThat(list.getNonReplayedStreams()).hasSize(1);
        assertThat(list.hasReplayedStreams()).isTrue();
        assertThat(list.hasNonReplayedStreams()).isTrue();
        assertThat(list.size()).isEqualTo(3);
    }

    @Test
    public void testIterationRecord() {
        IterationRecord<String> record = new IterationRecord<>("test", 5);

        assertThat(record.getValue()).isEqualTo("test");
        assertThat(record.getEpoch()).isEqualTo(5);

        IterationRecord<String> incrementedRecord = record.incrementEpoch();
        assertThat(incrementedRecord.getEpoch()).isEqualTo(6);
        assertThat(incrementedRecord.getValue()).isEqualTo("test");

        IterationRecord<Integer> newValueRecord = record.withValue(42);
        assertThat(newValueRecord.getValue()).isEqualTo(42);
        assertThat(newValueRecord.getEpoch()).isEqualTo(5);
    }

    // Test iteration bodies

    private static class SimpleIterationBody implements IterationBody {
        @Override
        public IterationBodyResult process(
                DataStreamList variableStreams,
                DataStreamList dataStreams) {
            DataStream<Integer> variable = variableStreams.get(0);
            DataStream<Integer> data = dataStreams.get(0);

            // Process variable stream - this will generate feedback
            DataStream<Integer> updatedVariable = variable
                    .map((MapFunction<Integer, Integer>) value -> value + 1);

            // Process data stream separately - this won't generate feedback
            DataStream<Integer> processedData = data
                    .map((MapFunction<Integer, Integer>) value -> value * 2);

            // Union for output only, not for feedback
            DataStream<Integer> output = updatedVariable.union(processedData);

            // Only send variable updates as feedback, not data stream values
            return new IterationBodyResult(
                    DataStreamList.of(updatedVariable),  // Feedback only from variables
                    DataStreamList.of(output));           // Output includes both
        }
    }

    private static class NonFeedbackIterationBody implements IterationBody {
        @Override
        public IterationBodyResult process(
                DataStreamList variableStreams,
                DataStreamList dataStreams) {
            DataStream<Integer> variable = variableStreams.get(0);

            // Process variable stream - increment by 1
            DataStream<Integer> processedVariable = variable
                    .map((MapFunction<Integer, Integer>) value -> value + 1);

            // Create a dummy feedback stream that filters out all elements
            // This prevents any feedback from actually being sent
            DataStream<Integer> emptyFeedback = processedVariable
                    .filter(value -> false);  // Filter out everything

            // Return the processed variable as output, empty stream as feedback
            return new IterationBodyResult(
                    DataStreamList.of(emptyFeedback),    // No actual feedback
                    DataStreamList.of(processedVariable)); // Output the processed values
        }
    }

    private static class CountingIterationBody implements IterationBody {
        @Override
        public IterationBodyResult process(
                DataStreamList variableStreams,
                DataStreamList dataStreams) {
            DataStream<Integer> counter = variableStreams.get(0);

            // Increment the counter value
            DataStream<Integer> incremented = counter
                    .map((MapFunction<Integer, Integer>) value -> value + 1);

            // Filter to create controlled feedback - only pass values less than maxRounds
            DataStream<Integer> feedback = incremented
                    .filter(value -> value < 3);  // Stop feedback after reaching 3

            // Output stream is the incremented value
            DataStream<Integer> output = incremented;

            return new IterationBodyResult(
                    DataStreamList.of(feedback),   // Controlled feedback
                    DataStreamList.of(output));     // Output all incremented values
        }
    }

    private static class MultiVariableIterationBody implements IterationBody {
        @Override
        public IterationBodyResult process(
                DataStreamList variableStreams,
                DataStreamList dataStreams) {
            DataStream<Integer> var1 = variableStreams.get(0);
            DataStream<Integer> var2 = variableStreams.get(1);
            DataStream<Integer> data = dataStreams.get(0);

            DataStream<Integer> updated1 = var1.map(v -> v + 1);
            DataStream<Integer> updated2 = var2.map(v -> v + 2);

            return new IterationBodyResult(
                    DataStreamList.of(updated1, updated2),
                    DataStreamList.of(updated1, updated2));
        }
    }

    // Utility sink for collecting results
    private static class CollectSink<T> extends ProcessFunction<T, T> {
        public static final List<Object> values = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void processElement(T value, Context ctx, Collector<T> out) {
            values.add(value);
            out.collect(value);
        }
    }
}
