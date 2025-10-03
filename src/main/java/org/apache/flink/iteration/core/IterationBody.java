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

import java.io.Serializable;

/**
 * The iteration body defines the sub-graph that will be executed inside the iteration.
 * This interface should be implemented by algorithm developers to define the
 * computation logic of their iterative algorithm.
 */
@PublicEvolving
public interface IterationBody extends Serializable {

    /**
     * Creates the graph for the iteration body.
     *
     * This method is invoked with:
     * - Variable streams that are the union of initial variables and feedback variables
     * - Data streams that are provided to the iteration
     *
     * The method should return feedback variable streams and output streams.
     *
     * @param variableStreams The variable streams that are updated in each round.
     * @param dataStreams The data streams used inside the iteration.
     * @return An IterationBodyResult containing feedback and output streams.
     */
    IterationBodyResult process(DataStreamList variableStreams, DataStreamList dataStreams);

    /**
     * Creates a sub-graph that executes in per-round mode.
     * All operators in the per-round sub-graph will be re-created for each iteration round.
     *
     * @param inputs The inputs of the subgraph.
     * @param perRoundSubBody The computational logic to be executed per-round.
     * @return The output of the subgraph.
     */
    static DataStreamList forEachRound(DataStreamList inputs, PerRoundSubBody perRoundSubBody) {
        // This will be implemented with special operators that recreate the sub-graph per round
        return perRoundSubBody.process(inputs);
    }

    /**
     * The sub-graph inside the iteration body that should be executed as per-round.
     */
    @FunctionalInterface
    interface PerRoundSubBody extends Serializable {
        /**
         * Defines the per-round sub-graph computation.
         *
         * @param input The input streams to the per-round sub-graph.
         * @return The output streams from the per-round sub-graph.
         */
        DataStreamList process(DataStreamList input);
    }
}

