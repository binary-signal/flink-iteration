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

package org.apache.flink.iteration.config;

import org.apache.flink.annotation.PublicEvolving;

import java.io.Serializable;
import java.util.Objects;

/**
 * Configuration for an iteration.
 * This class allows users to specify various settings for iteration execution,
 * including operator lifecycle management and termination conditions.
 */
@PublicEvolving
public class IterationConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * The default maximum number of rounds for bounded iteration.
     */
    public static final int DEFAULT_MAX_ROUNDS = 100;

    /**
     * The operator lifecycle mode.
     */
    private final OperatorLifeCycle operatorLifeCycle;

    /**
     * Maximum number of rounds for bounded iteration.
     */
    private final int maxRounds;

    /**
     * Whether to enable object reuse.
     */
    private final boolean objectReuseEnabled;

    /**
     * The checkpoint interval in milliseconds.
     */
    private final long checkpointInterval;

    /**
     * The maximum wait time for convergence in milliseconds.
     */
    private final long maxWaitTimeMillis;

    private IterationConfig(
            OperatorLifeCycle operatorLifeCycle,
            int maxRounds,
            boolean objectReuseEnabled,
            long checkpointInterval,
            long maxWaitTimeMillis) {
        this.operatorLifeCycle = operatorLifeCycle;
        this.maxRounds = maxRounds;
        this.objectReuseEnabled = objectReuseEnabled;
        this.checkpointInterval = checkpointInterval;
        this.maxWaitTimeMillis = maxWaitTimeMillis;
    }

    /**
     * Creates a new IterationConfigBuilder.
     *
     * @return A new builder instance.
     */
    public static IterationConfigBuilder newBuilder() {
        return new IterationConfigBuilder();
    }

    /**
     * Gets the operator lifecycle mode.
     *
     * @return The operator lifecycle mode.
     */
    public OperatorLifeCycle getOperatorLifeCycle() {
        return operatorLifeCycle;
    }

    /**
     * Gets the maximum number of rounds.
     *
     * @return The maximum number of rounds.
     */
    public int getMaxRounds() {
        return maxRounds;
    }

    /**
     * Checks if object reuse is enabled.
     *
     * @return True if object reuse is enabled, false otherwise.
     */
    public boolean isObjectReuseEnabled() {
        return objectReuseEnabled;
    }

    /**
     * Gets the checkpoint interval.
     *
     * @return The checkpoint interval in milliseconds.
     */
    public long getCheckpointInterval() {
        return checkpointInterval;
    }

    /**
     * Gets the maximum wait time for convergence.
     *
     * @return The maximum wait time in milliseconds.
     */
    public long getMaxWaitTimeMillis() {
        return maxWaitTimeMillis;
    }

    /**
     * Builder for IterationConfig.
     */
    public static class IterationConfigBuilder {

        private OperatorLifeCycle operatorLifeCycle = OperatorLifeCycle.ALL_ROUND;
        private int maxRounds = DEFAULT_MAX_ROUNDS;
        private boolean objectReuseEnabled = false;
        private long checkpointInterval = -1;
        private long maxWaitTimeMillis = -1;

        private IterationConfigBuilder() {}

        /**
         * Sets the operator lifecycle mode.
         *
         * @param operatorLifeCycle The operator lifecycle mode.
         * @return This builder.
         */
        public IterationConfigBuilder setOperatorLifeCycle(OperatorLifeCycle operatorLifeCycle) {
            this.operatorLifeCycle = Objects.requireNonNull(
                    operatorLifeCycle, "operatorLifeCycle cannot be null");
            return this;
        }

        /**
         * Sets the maximum number of rounds for bounded iteration.
         *
         * @param maxRounds The maximum number of rounds.
         * @return This builder.
         * @throws IllegalArgumentException if maxRounds is less than 1.
         */
        public IterationConfigBuilder setMaxRounds(int maxRounds) {
            if (maxRounds < 1) {
                throw new IllegalArgumentException("maxRounds must be at least 1");
            }
            this.maxRounds = maxRounds;
            return this;
        }

        /**
         * Sets whether to enable object reuse.
         *
         * @param objectReuseEnabled True to enable object reuse, false otherwise.
         * @return This builder.
         */
        public IterationConfigBuilder setObjectReuseEnabled(boolean objectReuseEnabled) {
            this.objectReuseEnabled = objectReuseEnabled;
            return this;
        }

        /**
         * Sets the checkpoint interval.
         *
         * @param checkpointInterval The checkpoint interval in milliseconds.
         * @return This builder.
         * @throws IllegalArgumentException if checkpointInterval is less than -1.
         */
        public IterationConfigBuilder setCheckpointInterval(long checkpointInterval) {
            if (checkpointInterval < -1) {
                throw new IllegalArgumentException("checkpointInterval must be -1 or positive");
            }
            this.checkpointInterval = checkpointInterval;
            return this;
        }

        /**
         * Sets the maximum wait time for convergence.
         *
         * @param maxWaitTimeMillis The maximum wait time in milliseconds.
         * @return This builder.
         * @throws IllegalArgumentException if maxWaitTimeMillis is less than -1.
         */
        public IterationConfigBuilder setMaxWaitTimeMillis(long maxWaitTimeMillis) {
            if (maxWaitTimeMillis < -1) {
                throw new IllegalArgumentException("maxWaitTimeMillis must be -1 or positive");
            }
            this.maxWaitTimeMillis = maxWaitTimeMillis;
            return this;
        }

        /**
         * Builds the IterationConfig instance.
         *
         * @return The configured IterationConfig.
         */
        public IterationConfig build() {
            return new IterationConfig(
                    operatorLifeCycle,
                    maxRounds,
                    objectReuseEnabled,
                    checkpointInterval,
                    maxWaitTimeMillis);
        }
    }

    /**
     * Enum representing the operator lifecycle within an iteration.
     */
    public enum OperatorLifeCycle {
        /**
         * Operators are created once and reused for all rounds of iteration.
         * This is the most efficient mode but requires operators to properly
         * handle state between rounds.
         */
        ALL_ROUND,

        /**
         * Operators are recreated for each round of iteration.
         * This provides better isolation between rounds but has higher overhead.
         */
        PER_ROUND
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        IterationConfig that = (IterationConfig) obj;
        return maxRounds == that.maxRounds &&
               objectReuseEnabled == that.objectReuseEnabled &&
               checkpointInterval == that.checkpointInterval &&
               maxWaitTimeMillis == that.maxWaitTimeMillis &&
               operatorLifeCycle == that.operatorLifeCycle;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                operatorLifeCycle,
                maxRounds,
                objectReuseEnabled,
                checkpointInterval,
                maxWaitTimeMillis);
    }

    @Override
    public String toString() {
        return "IterationConfig{" +
               "operatorLifeCycle=" + operatorLifeCycle +
               ", maxRounds=" + maxRounds +
               ", objectReuseEnabled=" + objectReuseEnabled +
               ", checkpointInterval=" + checkpointInterval +
               ", maxWaitTimeMillis=" + maxWaitTimeMillis + "}";
    }
}

