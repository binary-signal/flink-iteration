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

package org.apache.flink.iteration.examples;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.iteration.Iterations;
import org.apache.flink.iteration.config.IterationConfig;
import org.apache.flink.iteration.core.IterationBody;
import org.apache.flink.iteration.core.IterationBodyResult;
import org.apache.flink.iteration.core.IterationListener;
import org.apache.flink.iteration.utils.DataStreamList;
import org.apache.flink.iteration.utils.ReplayableDataStreamList;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * Example of using the iteration API for linear regression.
 * This example demonstrates synchronous bounded iteration for offline training.
 *
 * The model is Y = XA, and we use SGD to find the best estimation of A.
 */
public class LinearRegressionExample {

    private static final int N_DIM = 10;
    private static final int N_EPOCH = 5;
    private static final int N_BATCH_PER_EPOCH = 10;
    private static final double LEARNING_RATE = 0.01;
    private static final OutputTag<double[]> FINAL_MODEL_OUTPUT_TAG =
            new OutputTag<double[]>("final-model") {};

    public static void main(String[] args) throws Exception {
        // Create execution environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        // Create initial parameters (random initialization)
        DataStream<double[]> initParameters = env
                .fromElements(createRandomParameters(N_DIM))
                .setParallelism(1);

        // Create training dataset
        List<Tuple2<double[], Double>> trainingData = generateTrainingData(1000, N_DIM);
        DataStream<Tuple2<double[], Double>> dataset = env
                .fromCollection(trainingData)
                .setParallelism(1);

        // Configure iteration
        IterationConfig config = IterationConfig.newBuilder()
                .setOperatorLifeCycle(IterationConfig.OperatorLifeCycle.ALL_ROUND)
                .setMaxRounds(N_EPOCH * N_BATCH_PER_EPOCH)
                .build();

        // Execute iteration
        DataStreamList resultStreams = Iterations.iterateBoundedStreamsUntilTermination(
                DataStreamList.of(initParameters),
                ReplayableDataStreamList.notReplay(dataset),
                config,
                new LinearRegressionIterationBody());

        // Get and print the final model
        DataStream<double[]> finalModel = resultStreams.get(0);
        finalModel.print("Final Model");

        // Execute the job
        env.execute("Linear Regression Example");
    }

    /**
     * The iteration body for linear regression.
     */
    private static class LinearRegressionIterationBody implements IterationBody {

        @Override
        public IterationBodyResult process(
                DataStreamList variableStreams,
                DataStreamList dataStreams) {

            // Get the parameter updates stream
            DataStream<double[]> parameterUpdates = variableStreams.get(0);

            // Get the dataset stream
            DataStream<Tuple2<double[], Double>> dataset = dataStreams.get(0);

            // Process parameters with caching
            SingleOutputStreamOperator<double[]> parameters = parameterUpdates
                    .process(new ParametersCacheFunction())
                    .setParallelism(1);

            // Broadcast parameters and compute gradients
            DataStream<double[]> modelUpdate = parameters
                    .broadcast()
                    .connect(dataset)
                    .process(new TrainFunction())
                    .setParallelism(4)
                    .keyBy(value -> "global")
                    .reduce(new GradientReduceFunction())
                    .setParallelism(1);

            // Return the iteration result
            DataStream<double[]> finalModel = parameters.getSideOutput(FINAL_MODEL_OUTPUT_TAG);
            return new IterationBodyResult(
                    DataStreamList.of(modelUpdate),
                    DataStreamList.of(finalModel));
        }
    }

    /**
     * Function to cache and update parameters.
     */
    private static class ParametersCacheFunction
            extends ProcessFunction<double[], double[]>
            implements IterationListener<double[]> {

        private double[] parameters = new double[N_DIM];
        private int epochCount = 0;

        @Override
        public void processElement(
                double[] update,
                ProcessFunction<double[], double[]>.Context ctx,
                Collector<double[]> out) throws Exception {
            // Apply gradient update with learning rate
            for (int i = 0; i < parameters.length; i++) {
                parameters[i] -= LEARNING_RATE * update[i];
            }
        }

        @Override
        public void onEpochWatermarkIncremented(
                int epochWatermark,
                IterationListener.Context context,
                Collector<double[]> collector) throws Exception {
            epochCount = epochWatermark;
            if (epochWatermark < N_EPOCH * N_BATCH_PER_EPOCH) {
                // Emit parameters for next epoch
                collector.collect(Arrays.copyOf(parameters, parameters.length));
            }
        }

        @Override
        public void onIterationTerminated(
                IterationListener.Context context,
                Collector<double[]> collector) throws Exception {
            // Emit final model to side output
            context.output(FINAL_MODEL_OUTPUT_TAG, Arrays.copyOf(parameters, parameters.length));
        }
    }

    /**
     * Function to compute gradients based on training data.
     */
    private static class TrainFunction
            extends CoProcessFunction<double[], Tuple2<double[], Double>, double[]>
            implements IterationListener<double[]> {

        private final List<Tuple2<double[], Double>> cachedDataset = new ArrayList<>();
        private double[] cachedParameters;
        private boolean firstRound = true;

        @Override
        public void processElement1(
                double[] parameters,
                CoProcessFunction<double[], Tuple2<double[], Double>, double[]>.Context ctx,
                Collector<double[]> out) throws Exception {
            if (firstRound) {
                // Cache parameters for first round
                cachedParameters = Arrays.copyOf(parameters, parameters.length);
                return;
            }
            calculateGradient(parameters, out);
        }

        @Override
        public void processElement2(
                Tuple2<double[], Double> sample,
                CoProcessFunction<double[], Tuple2<double[], Double>, double[]>.Context ctx,
                Collector<double[]> out) throws Exception {
            // Cache training data
            cachedDataset.add(sample);
        }

        @Override
        public void onEpochWatermarkIncremented(
                int epochWatermark,
                IterationListener.Context context,
                Collector<double[]> collector) throws Exception {
            if (epochWatermark == 0 && cachedParameters != null) {
                // Process first round with cached parameters
                calculateGradient(cachedParameters, collector);
                cachedParameters = null;
                firstRound = false;
            }
        }

        @Override
        public void onIterationTerminated(
                IterationListener.Context context,
                Collector<double[]> collector) throws Exception {
            // Nothing to do on termination
        }

        private void calculateGradient(double[] parameters, Collector<double[]> out) {
            // Sample a mini-batch
            List<Tuple2<double[], Double>> miniBatch = sampleMiniBatch(cachedDataset, 32);

            // Calculate gradient
            double[] gradient = new double[N_DIM];
            for (Tuple2<double[], Double> sample : miniBatch) {
                double[] x = sample.f0;
                double y = sample.f1;

                // Compute prediction: y_pred = x * parameters
                double yPred = dotProduct(x, parameters);

                // Compute gradient: grad = x * (y_pred - y)
                double error = yPred - y;
                for (int i = 0; i < gradient.length; i++) {
                    gradient[i] += x[i] * error;
                }
            }

            // Average gradient over mini-batch
            for (int i = 0; i < gradient.length; i++) {
                gradient[i] /= miniBatch.size();
            }

            out.collect(gradient);
        }
    }

    /**
     * Function to reduce gradients from multiple tasks.
     */
    private static class GradientReduceFunction implements ReduceFunction<double[]> {
        @Override
        public double[] reduce(double[] grad1, double[] grad2) throws Exception {
            double[] result = new double[grad1.length];
            for (int i = 0; i < result.length; i++) {
                result[i] = grad1[i] + grad2[i];
            }
            return result;
        }
    }

    // Utility methods

    private static double[] createRandomParameters(int dim) {
        Random random = new Random(42);
        double[] params = new double[dim];
        for (int i = 0; i < dim; i++) {
            params[i] = random.nextGaussian() * 0.1;
        }
        return params;
    }

    private static List<Tuple2<double[], Double>> generateTrainingData(int size, int dim) {
        Random random = new Random(123);
        List<Tuple2<double[], Double>> data = new ArrayList<>();

        // True parameters for generating data
        double[] trueParams = new double[dim];
        for (int i = 0; i < dim; i++) {
            trueParams[i] = random.nextGaussian();
        }

        // Generate training samples
        for (int i = 0; i < size; i++) {
            double[] x = new double[dim];
            for (int j = 0; j < dim; j++) {
                x[j] = random.nextGaussian();
            }

            // y = x * trueParams + noise
            double y = dotProduct(x, trueParams) + random.nextGaussian() * 0.1;
            data.add(new Tuple2<>(x, y));
        }

        return data;
    }

    private static double dotProduct(double[] a, double[] b) {
        double result = 0.0;
        for (int i = 0; i < a.length; i++) {
            result += a[i] * b[i];
        }
        return result;
    }

    private static List<Tuple2<double[], Double>> sampleMiniBatch(
            List<Tuple2<double[], Double>> dataset, int batchSize) {
        Random random = new Random();
        List<Tuple2<double[], Double>> miniBatch = new ArrayList<>();

        int actualBatchSize = Math.min(batchSize, dataset.size());
        for (int i = 0; i < actualBatchSize; i++) {
            int idx = random.nextInt(dataset.size());
            miniBatch.add(dataset.get(idx));
        }

        return miniBatch;
    }
}
