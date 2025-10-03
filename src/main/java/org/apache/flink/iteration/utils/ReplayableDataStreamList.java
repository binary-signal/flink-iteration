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

package org.apache.flink.iteration.utils;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.streaming.api.datastream.DataStream;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * A helper class that contains a list of data streams with replay configuration.
 * This class specifies which data streams should be replayed for each iteration round
 * and which should not be replayed.
 */
@PublicEvolving
public class ReplayableDataStreamList implements Serializable {

    private static final long serialVersionUID = 1L;

    private final List<DataStream<?>> replayedDataStreams;
    private final List<DataStream<?>> nonReplayedStreams;

    /**
     * Creates a ReplayableDataStreamList with specified replayed and non-replayed streams.
     *
     * @param replayedDataStreams The streams that should be replayed.
     * @param nonReplayedStreams The streams that should not be replayed.
     */
    protected ReplayableDataStreamList(
            List<DataStream<?>> replayedDataStreams,
            List<DataStream<?>> nonReplayedStreams) {
        this.replayedDataStreams = new ArrayList<>(
                Objects.requireNonNull(replayedDataStreams, "replayedDataStreams cannot be null"));
        this.nonReplayedStreams = new ArrayList<>(
                Objects.requireNonNull(nonReplayedStreams, "nonReplayedStreams cannot be null"));
    }

    /**
     * Creates a ReplayableDataStreamList with streams that should be replayed.
     *
     * @param dataStreams The streams to be replayed.
     * @return A ReplayedDataStreamList that can be extended with non-replayed streams.
     */
    public static ReplayedDataStreamList replay(DataStream<?>... dataStreams) {
        return new ReplayedDataStreamList(Arrays.asList(dataStreams));
    }

    /**
     * Creates a ReplayableDataStreamList with streams that should not be replayed.
     *
     * @param dataStreams The streams that should not be replayed.
     * @return A NonReplayedDataStreamList that can be extended with replayed streams.
     */
    public static NonReplayedDataStreamList notReplay(DataStream<?>... dataStreams) {
        return new NonReplayedDataStreamList(Arrays.asList(dataStreams));
    }

    /**
     * Gets the list of replayed data streams.
     *
     * @return An unmodifiable list of replayed data streams.
     */
    public List<DataStream<?>> getReplayedDataStreams() {
        return Collections.unmodifiableList(replayedDataStreams);
    }

    /**
     * Gets the list of non-replayed data streams.
     *
     * @return An unmodifiable list of non-replayed data streams.
     */
    public List<DataStream<?>> getNonReplayedStreams() {
        return Collections.unmodifiableList(nonReplayedStreams);
    }

    /**
     * Gets all data streams (both replayed and non-replayed).
     *
     * @return A DataStreamList containing all streams.
     */
    public DataStreamList getAllStreams() {
        List<DataStream<?>> allStreams = new ArrayList<>();
        allStreams.addAll(replayedDataStreams);
        allStreams.addAll(nonReplayedStreams);
        return new DataStreamList(allStreams);
    }

    /**
     * Gets the total number of streams (replayed and non-replayed).
     *
     * @return The total number of streams.
     */
    public int size() {
        return replayedDataStreams.size() + nonReplayedStreams.size();
    }

    /**
     * Checks if there are any replayed streams.
     *
     * @return True if there are replayed streams, false otherwise.
     */
    public boolean hasReplayedStreams() {
        return !replayedDataStreams.isEmpty();
    }

    /**
     * Checks if there are any non-replayed streams.
     *
     * @return True if there are non-replayed streams, false otherwise.
     */
    public boolean hasNonReplayedStreams() {
        return !nonReplayedStreams.isEmpty();
    }

    /**
     * A ReplayableDataStreamList that starts with replayed streams.
     */
    public static class ReplayedDataStreamList extends ReplayableDataStreamList {

        /**
         * Creates a ReplayedDataStreamList with the given replayed streams.
         *
         * @param replayedDataStreams The streams to be replayed.
         */
        public ReplayedDataStreamList(List<DataStream<?>> replayedDataStreams) {
            super(replayedDataStreams, Collections.emptyList());
        }

        /**
         * Adds non-replayed streams to this list.
         *
         * @param nonReplayedStreams The streams that should not be replayed.
         * @return A complete ReplayableDataStreamList with both replayed and non-replayed streams.
         */
        public ReplayableDataStreamList andNotReplay(DataStream<?>... nonReplayedStreams) {
            return new ReplayableDataStreamList(
                    getReplayedDataStreams(), Arrays.asList(nonReplayedStreams));
        }
    }

    /**
     * A ReplayableDataStreamList that starts with non-replayed streams.
     */
    public static class NonReplayedDataStreamList extends ReplayableDataStreamList {

        /**
         * Creates a NonReplayedDataStreamList with the given non-replayed streams.
         *
         * @param nonReplayedDataStreams The streams that should not be replayed.
         */
        public NonReplayedDataStreamList(List<DataStream<?>> nonReplayedDataStreams) {
            super(Collections.emptyList(), nonReplayedDataStreams);
        }

        /**
         * Adds replayed streams to this list.
         *
         * @param replayedStreams The streams that should be replayed.
         * @return A complete ReplayableDataStreamList with both replayed and non-replayed streams.
         */
        public ReplayableDataStreamList andReplay(DataStream<?>... replayedStreams) {
            return new ReplayableDataStreamList(
                    Arrays.asList(replayedStreams), getNonReplayedStreams());
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        ReplayableDataStreamList that = (ReplayableDataStreamList) obj;
        return Objects.equals(replayedDataStreams, that.replayedDataStreams) &&
               Objects.equals(nonReplayedStreams, that.nonReplayedStreams);
    }

    @Override
    public int hashCode() {
        return Objects.hash(replayedDataStreams, nonReplayedStreams);
    }

    @Override
    public String toString() {
        return "ReplayableDataStreamList{" +
               "replayed=" + replayedDataStreams.size() +
               ", nonReplayed=" + nonReplayedStreams.size() + "}";
    }
}

