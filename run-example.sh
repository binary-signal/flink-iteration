#!/bin/bash

# Script to run the Linear Regression example
# Requires Flink to be installed and FLINK_HOME to be set

echo "Running Flink Iteration API Linear Regression Example"
echo "======================================================="

if [ -z "$FLINK_HOME" ]; then
    echo "Warning: FLINK_HOME is not set. Please set it to your Flink installation directory."
    echo "Using local execution mode instead..."

    # Run with just Java classpath
    java -cp "target/flink-iteration-2.0-SNAPSHOT.jar" \
         org.apache.flink.iteration.examples.LinearRegressionExample
else
    # Run with Flink
    $FLINK_HOME/bin/flink run \
        -c org.apache.flink.iteration.examples.LinearRegressionExample \
        target/flink-iteration-2.0-SNAPSHOT.jar
fi

