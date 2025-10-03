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

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.iteration.IterationRecord;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.ArrayDeque;
import java.util.Queue;

/**
 * Head operator for iteration loops.
 * This operator serves as the entry point for iteration, merging initial values
 * with feedback values from the tail operator.
 *
 * @param <T> The type of elements processed by this operator.
 */
public class HeadOperator<T> extends AbstractStreamOperator<T>
        implements OneInputStreamOperator<T, T> {

    private static final long serialVersionUID = 1L;

    /** The unique ID of the iteration this head belongs to. */
    private final String iterationId;

    /** The index of this head operator in the iteration. */
    private final int headIndex;

    /** Whether this is a bounded iteration. */
    private final boolean isBounded;

    /** Maximum number of rounds for bounded iteration. */
    private final int maxRounds;

    /** Queue for feedback records. */
    private transient Queue<IterationRecord<T>> feedbackQueue;

    /** Current epoch/round counter. */
    private int currentEpoch = 0;

    /** State for checkpointing feedback queue. */
    private transient ListState<IterationRecord<T>> feedbackQueueState;

    /**
     * Creates a new head operator for unbounded iteration.
     *
     * @param iterationId The unique ID of the iteration.
     * @param headIndex The index of this head operator.
     * @param isBounded Whether this is a bounded iteration.
     */
    public HeadOperator(String iterationId, int headIndex, boolean isBounded) {
        this(iterationId, headIndex, isBounded, Integer.MAX_VALUE);
    }

    /**
     * Creates a new head operator.
     *
     * @param iterationId The unique ID of the iteration.
     * @param headIndex The index of this head operator.
     * @param isBounded Whether this is a bounded iteration.
     * @param maxRounds Maximum number of rounds for bounded iteration.
     */
    public HeadOperator(String iterationId, int headIndex, boolean isBounded, int maxRounds) {
        this.iterationId = iterationId;
        this.headIndex = headIndex;
        this.isBounded = isBounded;
        this.maxRounds = maxRounds;
    }

    @Override
    public void open() throws Exception {
        super.open();
        this.feedbackQueue = new ArrayDeque<>();

        // Register with the feedback channel coordinator
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.registerHeadOperator(
                iterationId,
                headIndex,
                0, // Using fixed subtask index for simplicity
                this::receiveFeedback);
    }

    @Override
    public void processElement(StreamRecord<T> element) throws Exception {
        // Process initial input - assign epoch 0
        IterationRecord<T> record = new IterationRecord<>(element.getValue(), 0);

        // For unbounded iteration, don't process feedback immediately to avoid infinite loops
        // Feedback will be processed based on watermarks or other criteria
        if (isBounded) {
            // First process any pending feedback records (feedback-first strategy)
            processPendingFeedback();
        }

        // Then process the initial input
        output.collect(new StreamRecord<>(record.getValue(), element.getTimestamp()));
    }

    /**
     * Receives feedback from the tail operator.
     *
     * @param record The feedback record.
     */
    public void receiveFeedback(IterationRecord<T> record) {
        feedbackQueue.offer(record);
        // Always process feedback immediately for bounded iterations
        // For unbounded iterations, feedback should be processed based on other triggers
        // to avoid infinite loops
        processPendingFeedback();
    }

    /**
     * Processes pending feedback records.
     */
    private void processPendingFeedback() {
        // Limit the number of feedback records processed in one go to prevent infinite loops
        int maxToProcess = Math.min(feedbackQueue.size(), 100);
        
        for (int i = 0; i < maxToProcess; i++) {
            IterationRecord<T> record = feedbackQueue.poll();
            if (record == null) {
                break;
            }

            // Check termination condition for bounded iteration
            if (isBounded && record.getEpoch() >= maxRounds) {
                // Iteration terminated, don't process further
                return;
            }

            // Emit the feedback record
            output.collect(new StreamRecord<>(record.getValue()));

            // Update current epoch
            currentEpoch = Math.max(currentEpoch, record.getEpoch());
        }
    }

    @Override
    public void close() throws Exception {
        // Unregister from the feedback channel coordinator
        FeedbackChannelBroker broker = FeedbackChannelBroker.getInstance();
        broker.unregisterHeadOperator(
                iterationId,
                headIndex,
                0); // Using fixed subtask index for simplicity

        super.close();
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);

        // Initialize state for feedback queue
        // Create type info using a workaround for generic types
        TypeInformation<IterationRecord<T>> typeInfo = TypeInformation.of(
                (Class<IterationRecord<T>>) (Class<?>) IterationRecord.class);
        feedbackQueueState = context.getOperatorStateStore().getListState(
                new ListStateDescriptor<>("feedback-queue", typeInfo));

        // Restore feedback queue if recovering from checkpoint
        if (context.isRestored()) {
            feedbackQueue = new ArrayDeque<>();
            for (IterationRecord<T> record : feedbackQueueState.get()) {
                feedbackQueue.offer(record);
            }
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);

        // Save feedback queue to state
        feedbackQueueState.clear();
        for (IterationRecord<T> record : feedbackQueue) {
            feedbackQueueState.add(record);
        }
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
     * Gets the head index.
     *
     * @return The head index.
     */
    public int getHeadIndex() {
        return headIndex;
    }

    /**
     * Gets the current epoch.
     *
     * @return The current epoch.
     */
    public int getCurrentEpoch() {
        return currentEpoch;
    }
}
