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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Broker for managing feedback channels between head and tail operators.
 * This class implements a singleton pattern to coordinate feedback communication
 * across operators within the same task manager.
 *
 * In a production implementation, this would use Flink's internal communication
 * mechanisms. This is a simplified in-memory implementation for demonstration.
 */
public class FeedbackChannelBroker {

    private static final FeedbackChannelBroker INSTANCE = new FeedbackChannelBroker();

    /**
     * Map from iteration ID and operator index to feedback handlers.
     * Key format: "iterationId-operatorIndex-subtaskIndex"
     */
    private final Map<String, Consumer<IterationRecord<?>>> feedbackHandlers;

    /**
     * Map to track registered tail operators.
     */
    private final Map<String, Boolean> registeredTails;

    private FeedbackChannelBroker() {
        this.feedbackHandlers = new ConcurrentHashMap<>();
        this.registeredTails = new ConcurrentHashMap<>();
    }

    /**
     * Gets the singleton instance.
     *
     * @return The FeedbackChannelBroker instance.
     */
    public static FeedbackChannelBroker getInstance() {
        return INSTANCE;
    }

    /**
     * Registers a head operator to receive feedback.
     *
     * @param iterationId The iteration ID.
     * @param headIndex The head operator index.
     * @param subtaskIndex The subtask index.
     * @param feedbackHandler The handler for processing feedback.
     * @param <T> The type of feedback records.
     */
    public <T> void registerHeadOperator(
            String iterationId,
            int headIndex,
            int subtaskIndex,
            Consumer<IterationRecord<T>> feedbackHandler) {
        String key = createKey(iterationId, headIndex, subtaskIndex);
        @SuppressWarnings("unchecked")
        Consumer<IterationRecord<?>> handler =
                (Consumer<IterationRecord<?>>) (Consumer<?>) feedbackHandler;
        feedbackHandlers.put(key, handler);
    }

    /**
     * Unregisters a head operator.
     *
     * @param iterationId The iteration ID.
     * @param headIndex The head operator index.
     * @param subtaskIndex The subtask index.
     */
    public void unregisterHeadOperator(String iterationId, int headIndex, int subtaskIndex) {
        String key = createKey(iterationId, headIndex, subtaskIndex);
        feedbackHandlers.remove(key);
    }

    /**
     * Registers a tail operator.
     *
     * @param iterationId The iteration ID.
     * @param tailIndex The tail operator index.
     * @param subtaskIndex The subtask index.
     */
    public void registerTailOperator(String iterationId, int tailIndex, int subtaskIndex) {
        String key = createKey(iterationId, tailIndex, subtaskIndex);
        registeredTails.put(key, true);
    }

    /**
     * Unregisters a tail operator.
     *
     * @param iterationId The iteration ID.
     * @param tailIndex The tail operator index.
     * @param subtaskIndex The subtask index.
     */
    public void unregisterTailOperator(String iterationId, int tailIndex, int subtaskIndex) {
        String key = createKey(iterationId, tailIndex, subtaskIndex);
        registeredTails.remove(key);
    }

    /**
     * Sends feedback from a tail operator to the corresponding head operator.
     *
     * @param iterationId The iteration ID.
     * @param operatorIndex The operator index (should match between head and tail).
     * @param subtaskIndex The subtask index.
     * @param record The feedback record.
     * @param <T> The type of the feedback record.
     */
    public <T> void sendFeedback(
            String iterationId,
            int operatorIndex,
            int subtaskIndex,
            IterationRecord<T> record) {
        String key = createKey(iterationId, operatorIndex, subtaskIndex);
        Consumer<IterationRecord<?>> handler = feedbackHandlers.get(key);

        if (handler != null) {
            handler.accept(record);
        } else {
            // In a production implementation, this would buffer the record
            // or use Flink's network stack to send to the correct subtask
            throw new IllegalStateException(
                    "No feedback handler registered for key: " + key);
        }
    }

    /**
     * Notifies termination from a tail operator.
     *
     * @param iterationId The iteration ID.
     * @param operatorIndex The operator index.
     * @param subtaskIndex The subtask index.
     */
    public void notifyTermination(String iterationId, int operatorIndex, int subtaskIndex) {
        // In a production implementation, this would propagate termination
        // signals through the iteration
        String key = createKey(iterationId, operatorIndex, subtaskIndex);
        // Could send a special termination record or use a different mechanism
    }

    /**
     * Creates a key for the maps.
     *
     * @param iterationId The iteration ID.
     * @param operatorIndex The operator index.
     * @param subtaskIndex The subtask index.
     * @return The composite key.
     */
    private String createKey(String iterationId, int operatorIndex, int subtaskIndex) {
        return iterationId + "-" + operatorIndex + "-" + subtaskIndex;
    }

    /**
     * Clears all registered operators.
     * This is mainly for testing purposes.
     */
    public void clear() {
        feedbackHandlers.clear();
        registeredTails.clear();
    }

    /**
     * Gets the number of registered head operators.
     *
     * @return The number of registered head operators.
     */
    public int getRegisteredHeadCount() {
        return feedbackHandlers.size();
    }

    /**
     * Gets the number of registered tail operators.
     *
     * @return The number of registered tail operators.
     */
    public int getRegisteredTailCount() {
        return registeredTails.size();
    }
}
