/*
 * Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: LicenseRef-.amazon.com.-AmznSL-1.0
 * Licensed under the Amazon Software License  https://aws.amazon.com/asl/
 */

package com.amazonaws.services.msf;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;


public class KafkaStreamingJob {

    private static final String DEFAULT_GROUP_ID = "my-group";
    private static final String DEFAULT_SOURCE_TOPIC = "input_topic";
    private static final String DEFAULT_SINK_TOPIC = "output_topic";
    private static final OffsetsInitializer DEFAULT_OFFSETS_INITIALIZER = OffsetsInitializer.earliest();
    private static final Logger LOG = LoggerFactory.getLogger(KafkaStreamingJob.class);
    private static final String LOCAL_APPLICATION_PROPERTIES_RESOURCE = "flink-application-properties-dev.json";
    private static final String FLINK_PROPERTIES_GROUP = "FlinkApplicationProperties";

    private static boolean isLocal(StreamExecutionEnvironment env) {
        return env instanceof LocalStreamEnvironment;
    }

    /**
     * Load application properties from Amazon Managed Service for Apache Flink runtime or from a local resource, when the environment is local
     */
    private static Map<String, Properties> loadApplicationProperties(StreamExecutionEnvironment env) throws IOException {
        if (isLocal(env)) {
            LOG.info("Loading application properties from '{}'", LOCAL_APPLICATION_PROPERTIES_RESOURCE);
            java.net.URL resourceUrl = KafkaStreamingJob.class.getClassLoader().getResource(LOCAL_APPLICATION_PROPERTIES_RESOURCE);
            if (resourceUrl == null) {
                throw new RuntimeException("Could not find resource: " + LOCAL_APPLICATION_PROPERTIES_RESOURCE);
            }
            String resourcePath = resourceUrl.getPath();
            LOG.info("Resource path: {}", resourcePath);
            Map<String, Properties> properties = KinesisAnalyticsRuntime.getApplicationProperties(resourcePath);
            LOG.info("Loaded properties: {}", properties);
            return properties;
        } else {
            LOG.info("Loading application properties from Amazon Managed Service for Apache Flink");
            return KinesisAnalyticsRuntime.getApplicationProperties();
        }
    }

    private static <T> KafkaSource<T> createKafkaSource(Properties inputProperties, final DeserializationSchema<T> valueDeserializationSchema) {
        OffsetsInitializer startingOffsetsInitializer = inputProperties.containsKey("startTimestamp") ? OffsetsInitializer.timestamp(
                Long.parseLong(inputProperties.getProperty("startTimestamp"))) : DEFAULT_OFFSETS_INITIALIZER;

        return KafkaSource.<T>builder()
                .setBootstrapServers(inputProperties.getProperty("bootstrap.servers"))
                .setTopics(inputProperties.getProperty("input.topic", DEFAULT_SOURCE_TOPIC))
                .setGroupId(inputProperties.getProperty("group.id", DEFAULT_GROUP_ID))
                .setStartingOffsets(startingOffsetsInitializer) // Used when the application starts with no state
                .setValueOnlyDeserializer(valueDeserializationSchema)
                .setProperties(inputProperties)
                .build();
    }


    private static <T> KafkaSink<T> createKafkaSink(Properties outputProperties, KafkaRecordSerializationSchema<T> recordSerializationSchema) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(outputProperties.getProperty("bootstrap.servers"))
                .setKafkaProducerConfig(outputProperties)
                .setRecordSerializer(recordSerializationSchema)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static Properties mergeProperties(Properties properties, Properties authProperties) {
        properties.putAll(authProperties);
        return properties;
    }




    public static void main(String[] args) throws Exception {
        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Enable Flink Web UI for local development
        if (isLocal(env)) {
            Configuration config = new Configuration();
            config.setString("rest.port", "8081");
            config.setString("rest.bind-address", "localhost");
            env.configure(config);
            LOG.info("Flink Web UI will be available at: http://localhost:8081");
        }
        
        env.enableCheckpointing(60000);

        // Load the application properties
        final Map<String, Properties> applicationProperties = loadApplicationProperties(env);

        LOG.info("Application properties: {}", applicationProperties);

        // Get the properties
        Properties flinkProperties = applicationProperties.getOrDefault(FLINK_PROPERTIES_GROUP, new Properties());
        
        // If properties are empty (common issue with JAR file reading), use local defaults
        if (isLocal(env) && flinkProperties.isEmpty()) {
            LOG.info("Properties are empty, using local development defaults");
            flinkProperties.setProperty("bootstrap.servers", "localhost:9092");
            flinkProperties.setProperty("input.topic", "input_topic");
            flinkProperties.setProperty("output.topic", "output_topic");
            flinkProperties.setProperty("group.id", "my-group");
        }
        
        // Only set AWS MSK IAM properties when not running locally
        if (!isLocal(env)) {
            flinkProperties.setProperty("security.protocol", "SASL_SSL");
            flinkProperties.setProperty("sasl.mechanism", "AWS_MSK_IAM");
            flinkProperties.setProperty("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
            flinkProperties.setProperty("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        }
        
        LOG.info("Final properties: {}", flinkProperties);

        // Create and add the Source
        KafkaSource<Stock> source = createKafkaSource(flinkProperties, new JsonDeserializationSchema<>(Stock.class));
        DataStream<Stock> input = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka source");
        
        // Log each message
        input.map(stock -> {
            LOG.info("Received stock data: {}", stock);
            return stock;
        }).name("Logger");


        KafkaRecordSerializationSchema<Stock> recordSerializationSchema = KafkaRecordSerializationSchema.<Stock>builder()
                .setTopic(flinkProperties.getProperty("output.topic", DEFAULT_SINK_TOPIC))
                // Use a field as kafka record key
                // Define no keySerializationSchema to publish kafka records with no key
                .setKeySerializationSchema(stock -> stock.getTicker().getBytes())
                // Serialize the Kafka record value (payload) as JSON
                .setValueSerializationSchema(new JsonSerializationSchema<>())
                .build();


        // Create and add the Sink
        KafkaSink<Stock> sink = createKafkaSink(flinkProperties, recordSerializationSchema);
        input.sinkTo(sink);

        env.execute("Flink Kafka Source and Sink examples");

    }
}
