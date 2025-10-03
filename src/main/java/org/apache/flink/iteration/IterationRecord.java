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

import java.io.Serializable;
import java.util.Objects;

/**
 * A record wrapper that includes epoch information for iteration processing.
 * Each record in an iteration has an associated epoch that tracks its progress
 * through the iteration rounds.
 *
 * @param <T> The type of the wrapped value.
 */
public class IterationRecord<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The wrapped value. */
    private final T value;

    /** The epoch/round number of this record. */
    private final int epoch;

    /**
     * Creates a new iteration record.
     *
     * @param value The value to wrap.
     * @param epoch The epoch number.
     */
    public IterationRecord(T value, int epoch) {
        this.value = value;
        this.epoch = epoch;
    }

    /**
     * Gets the wrapped value.
     *
     * @return The wrapped value.
     */
    public T getValue() {
        return value;
    }

    /**
     * Gets the epoch number.
     *
     * @return The epoch number.
     */
    public int getEpoch() {
        return epoch;
    }

    /**
     * Creates a new iteration record with an incremented epoch.
     *
     * @return A new iteration record with epoch + 1.
     */
    public IterationRecord<T> incrementEpoch() {
        return new IterationRecord<>(value, epoch + 1);
    }

    /**
     * Creates a new iteration record with a different value but same epoch.
     *
     * @param newValue The new value.
     * @param <U> The type of the new value.
     * @return A new iteration record with the new value.
     */
    public <U> IterationRecord<U> withValue(U newValue) {
        return new IterationRecord<>(newValue, epoch);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        IterationRecord<?> that = (IterationRecord<?>) obj;
        return epoch == that.epoch && Objects.equals(value, that.value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(value, epoch);
    }

    @Override
    public String toString() {
        return "IterationRecord{value=" + value + ", epoch=" + epoch + "}";
    }
}

