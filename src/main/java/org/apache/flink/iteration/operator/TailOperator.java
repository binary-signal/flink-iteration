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

package org.apache.flink.iteration.operator;

import org.apache.flink.iteration.IterationRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import javax.annotation.Nullable;

/**
 * Tail operator for iteration loops.
 * This operator sends feedback values back to the corresponding head operator,
 * incrementing the epoch counter for each feedback record.
 *
 * @param <T> The type of elements processed by this operator.
 */
public class TailOperator<T> extends AbstractStreamOperator<T>
        implements OneInputStreamOperator<T, T> {

    private static final long serialVersionUID = 1L;

    /** The unique ID of the iteration this tail belongs to. */
    private final String iterationId;

    /** The index of this tail operator in the iteration. */
    private final int tailIndex;

    /** Optional termination criteria stream. */
    @Nullable
    private final DataStream<?> terminationCriteria;

    /** Current epoch counter for tracking iteration progress. */
    private int currentEpoch = 0;

    /** Flag to track if iteration should terminate. */
    private boolean shouldTerminate = false;

    /**
     * Creates a new tail operator without termination criteria.
     *
     * @param iterationId The unique ID of the iteration.
     * @param tailIndex The index of this tail operator.
     */
    public TailOperator(String iterationId, int tailIndex) {
        this(iterationId, tailIndex, null);
    }

    /**
     * Creates a new tail operator with optional termination criteria.
     *
     * @param iterationId The unique ID of the iteration.
     * @param tailIndex The index of this tail operator.
     * @param terminationCriteria Optional termination criteria stream.
     */
    public TailOperator(String iterationId, int tailIndex,
                       @Nullable DataStream<?> terminationCriteria) {
        this.iterationId = iterationId;
        this.tailIndex = tailIndex;
        this.terminationCriteria = terminationCriteria;
    }

    @Override
    public void open() throws Exception {
        super.open();

        // Register with the feedback channel coordinator
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.registerTailOperator(
                iterationId,
                tailIndex,
                0); // Using fixed subtask index for simplicity
    }

    @Override
    public void processElement(StreamRecord<T> element) throws Exception {
        if (shouldTerminate) {
            // Iteration has terminated, don't send feedback
            return;
        }

        // Extract the current epoch from the record if it's an IterationRecord
        int epoch = currentEpoch;
        T value = element.getValue();

        if (value instanceof IterationRecord) {
            IterationRecord<T> iterRecord = (IterationRecord<T>) value;
            epoch = iterRecord.getEpoch();
            value = iterRecord.getValue();
        }

        // Create feedback record with incremented epoch
        IterationRecord<T> feedbackRecord = new IterationRecord<>(value, epoch + 1);

        // Send feedback to the corresponding head operator
        sendFeedback(feedbackRecord);

        // Update current epoch
        currentEpoch = Math.max(currentEpoch, epoch + 1);

        // Note: In a complete implementation, we would also handle the output stream
        // for records that should be emitted outside the iteration
    }

    /**
     * Sends a feedback record to the corresponding head operator.
     *
     * @param record The feedback record to send.
     */
    private void sendFeedback(IterationRecord<T> record) {
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.sendFeedback(
                iterationId,
                tailIndex,
                0, // Using fixed subtask index for simplicity
                record);
    }

    /**
     * Handles termination signal.
     * This method would be called when the termination criteria is met.
     */
    public void onTermination() {
        shouldTerminate = true;

        // Notify the head operator about termination
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.notifyTermination(
                iterationId,
                tailIndex,
                0); // Using fixed subtask index for simplicity
    }

    @Override
    public void close() throws Exception {
        // Unregister from the feedback channel coordinator
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.unregisterTailOperator(
                iterationId,
                tailIndex,
                0); // Using fixed subtask index for simplicity

        super.close();
    }

    /**
     * Gets the iteration ID.
     *
     * @return The iteration ID.
     */
    public String getIterationId() {
        return iterationId;
    }

    /**
     * Gets the tail index.
     *
     * @return The tail index.
     */
    public int getTailIndex() {
        return tailIndex;
    }

    /**
     * Gets the current epoch.
     *
     * @return The current epoch.
     */
    public int getCurrentEpoch() {
        return currentEpoch;
    }

    /**
     * Checks if the iteration should terminate.
     *
     * @return True if the iteration should terminate, false otherwise.
     */
    public boolean shouldTerminate() {
        return shouldTerminate;
    }
}
