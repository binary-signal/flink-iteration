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

package org.apache.flink.iteration.core;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.iteration.utils.DataStreamList;
import org.apache.flink.streaming.api.datastream.DataStream;

import javax.annotation.Nullable;
import java.util.Objects;

/**
 * Contains the streams returned by the iteration body.
 * This class encapsulates the feedback variable streams that will be fed back
 * into the iteration, the output streams that will be returned to the caller,
 * and an optional termination criteria stream.
 */
@PublicEvolving
public class IterationBodyResult {

    /**
     * Feedback variable streams that will be fed back to the iteration body.
     * These streams will only be used during the iteration execution and will
     * not be returned to the caller. The records from these streams will be
     * fed back to the corresponding input variable streams.
     */
    private final DataStreamList feedbackVariableStreams;

    /**
     * Output streams that will be returned to the caller of the iteration.
     * These streams contain the results that should be exposed outside the iteration.
     */
    private final DataStreamList outputStreams;

    /**
     * Optional termination criteria stream.
     * If provided, this stream will be used together with the feedback variable
     * streams to determine when the iteration should terminate.
     */
    @Nullable
    private final DataStream<?> terminationCriteria;

    /**
     * Creates an iteration body result with feedback and output streams.
     *
     * @param feedbackVariableStreams The feedback variable streams.
     * @param outputStreams The output streams.
     */
    public IterationBodyResult(DataStreamList feedbackVariableStreams, DataStreamList outputStreams) {
        this(feedbackVariableStreams, outputStreams, null);
    }

    /**
     * Creates an iteration body result with feedback, output, and termination criteria streams.
     *
     * @param feedbackVariableStreams The feedback variable streams.
     * @param outputStreams The output streams.
     * @param terminationCriteria The optional termination criteria stream.
     */
    public IterationBodyResult(
            DataStreamList feedbackVariableStreams,
            DataStreamList outputStreams,
            @Nullable DataStream<?> terminationCriteria) {
        this.feedbackVariableStreams = Objects.requireNonNull(
                feedbackVariableStreams, "feedbackVariableStreams cannot be null");
        this.outputStreams = Objects.requireNonNull(
                outputStreams, "outputStreams cannot be null");
        this.terminationCriteria = terminationCriteria;
    }

    /**
     * Gets the feedback variable streams.
     *
     * @return The feedback variable streams.
     */
    public DataStreamList getFeedbackVariableStreams() {
        return feedbackVariableStreams;
    }

    /**
     * Gets the output streams.
     *
     * @return The output streams.
     */
    public DataStreamList getOutputStreams() {
        return outputStreams;
    }

    /**
     * Gets the termination criteria stream.
     *
     * @return The termination criteria stream, or null if not provided.
     */
    @Nullable
    public DataStream<?> getTerminationCriteria() {
        return terminationCriteria;
    }

    /**
     * Checks if a termination criteria stream was provided.
     *
     * @return True if a termination criteria stream was provided, false otherwise.
     */
    public boolean hasTerminationCriteria() {
        return terminationCriteria != null;
    }
}

