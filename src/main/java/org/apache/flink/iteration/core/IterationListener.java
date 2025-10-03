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
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Interface for operators and UDFs to receive notifications about iteration progress.
 * Callbacks defined here are invoked only if the operator instance implementing this
 * interface is used within an iteration body.
 *
 * @param <T> The output type of the operator/function.
 */
@PublicEvolving
public interface IterationListener<T> {

    /**
     * Called every time the epoch watermark of this operator increments.
     * The initial epoch watermark of an operator is 0.
     *
     * The epochWatermark is the maximum integer that meets this requirement:
     * every record that arrives at the operator going forward should have an
     * epoch larger than the epochWatermark.
     *
     * If all inputs are bounded, the maximum epoch of all records ingested
     * into this operator is used as the epochWatermark parameter for the
     * last invocation of this callback.
     *
     * @param epochWatermark The incremented epoch watermark.
     * @param context A context for emitting side outputs.
     * @param collector The collector for returning result values.
     * @throws Exception If any error occurs during processing.
     */
    void onEpochWatermarkIncremented(int epochWatermark, Context context, Collector<T> collector)
            throws Exception;

    /**
     * Called after the execution of the iteration body has terminated.
     *
     * @param context A context for emitting side outputs.
     * @param collector The collector for returning result values.
     * @throws Exception If any error occurs during processing.
     */
    void onIterationTerminated(Context context, Collector<T> collector) throws Exception;

    /**
     * Context for iteration event callbacks.
     * Provides access to side output functionality.
     */
    interface Context {
        /**
         * Emits a record to the side output identified by the OutputTag.
         *
         * @param outputTag The OutputTag that identifies the side output.
         * @param value The record to emit.
         * @param <X> The type of the record to emit.
         */
        <X> void output(OutputTag<X> outputTag, X value);
    }
}

