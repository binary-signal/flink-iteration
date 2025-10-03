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
 * A helper class that contains a list of data streams with possibly different element types.
 * This class provides convenient methods to create and access multiple data streams.
 */
@PublicEvolving
public class DataStreamList implements Serializable {

    private static final long serialVersionUID = 1L;

    private final List<DataStream<?>> streams;

    /**
     * Creates a DataStreamList from a list of data streams.
     *
     * @param streams The list of data streams.
     */
    public DataStreamList(List<DataStream<?>> streams) {
        this.streams = new ArrayList<>(Objects.requireNonNull(streams, "streams cannot be null"));
    }

    /**
     * Creates a DataStreamList from variable arguments of data streams.
     *
     * @param streams The data streams.
     * @return A new DataStreamList containing the provided streams.
     */
    public static DataStreamList of(DataStream<?>... streams) {
        return new DataStreamList(Arrays.asList(streams));
    }

    /**
     * Creates an empty DataStreamList.
     *
     * @return An empty DataStreamList.
     */
    public static DataStreamList empty() {
        return new DataStreamList(Collections.emptyList());
    }

    /**
     * Returns the number of data streams in this list.
     *
     * @return The number of data streams.
     */
    public int size() {
        return streams.size();
    }

    /**
     * Returns the data stream at the given index in this list.
     *
     * @param index The index of the stream to get.
     * @param <T> The expected type of the stream.
     * @return The data stream at the given index.
     * @throws IndexOutOfBoundsException if the index is out of range.
     * @throws ClassCastException if the stream cannot be cast to the expected type.
     */
    @SuppressWarnings("unchecked")
    public <T> DataStream<T> get(int index) {
        if (index < 0 || index >= streams.size()) {
            throw new IndexOutOfBoundsException(
                    "Index " + index + " is out of range for list of size " + streams.size());
        }
        return (DataStream<T>) streams.get(index);
    }

    /**
     * Returns all data streams in this list.
     *
     * @return An unmodifiable list of all data streams.
     */
    public List<DataStream<?>> getAllStreams() {
        return Collections.unmodifiableList(streams);
    }

    /**
     * Checks if this list is empty.
     *
     * @return True if this list contains no streams, false otherwise.
     */
    public boolean isEmpty() {
        return streams.isEmpty();
    }

    /**
     * Creates a new DataStreamList by appending a stream to this list.
     *
     * @param stream The stream to append.
     * @return A new DataStreamList with the stream appended.
     */
    public DataStreamList append(DataStream<?> stream) {
        List<DataStream<?>> newStreams = new ArrayList<>(streams);
        newStreams.add(Objects.requireNonNull(stream, "stream cannot be null"));
        return new DataStreamList(newStreams);
    }

    /**
     * Creates a new DataStreamList by appending all streams from another list.
     *
     * @param other The other DataStreamList.
     * @return A new DataStreamList with all streams combined.
     */
    public DataStreamList appendAll(DataStreamList other) {
        List<DataStream<?>> newStreams = new ArrayList<>(streams);
        newStreams.addAll(other.getAllStreams());
        return new DataStreamList(newStreams);
    }

    /**
     * Creates a new DataStreamList containing a subset of streams.
     *
     * @param fromIndex The starting index (inclusive).
     * @param toIndex The ending index (exclusive).
     * @return A new DataStreamList containing the specified range of streams.
     */
    public DataStreamList subList(int fromIndex, int toIndex) {
        return new DataStreamList(new ArrayList<>(streams.subList(fromIndex, toIndex)));
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        DataStreamList that = (DataStreamList) obj;
        return Objects.equals(streams, that.streams);
    }

    @Override
    public int hashCode() {
        return Objects.hash(streams);
    }

    @Override
    public String toString() {
        return "DataStreamList{size=" + streams.size() + ", streams=" + streams + "}";
    }
}

