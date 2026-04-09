package com.kafkautils.app;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class FileKafkaApp {
    private static final String PROPERTIES_FILE = "app.properties";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final DateTimeFormatter TS_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static volatile boolean DEBUG_ENABLED = false;
    private static final String BANNER = String.join(System.lineSeparator(),
            " _  __      __ _          _   _ _   _ _ _     ",
            "| |/ /__ _ / _| | ____ _ | | | | |_(_) |___  ",
            "| ' // _` | |_| |/ / _` || | | | __| | / __| ",
            "| . \\ (_| |  _|   < (_| || |_| | |_| | \\__ \\ ",
            "|_|\\_\\__,_|_| |_|\\_\\__,_| \\___/ \\__|_|_|___/ ",
            "                                              ");

    public static void main(String[] args) {
        try {
            System.out.println(BANNER);
            Path runDir = resolveRunDirectory();
            Path propertiesPath = runDir.resolve(PROPERTIES_FILE);

            if (!Files.exists(propertiesPath)) {
                throw new IllegalStateException("Missing properties file: " + propertiesPath);
            }

            Properties config = loadProperties(propertiesPath);
            DEBUG_ENABLED = Boolean.parseBoolean(config.getProperty("debug.enabled", "false"));
            String bootstrapServers = require(config, "bootstrap.servers");
            List<String> consumerTopics = parseTopics(resolveWithFallback(config, "consumer.topics", "topic"));
            String producerTopic = resolveWithFallback(config, "producer.topic", "topic");
            if (producerTopic == null || producerTopic.isBlank()) {
                throw new IllegalStateException("Missing required property: producer.topic (or legacy topic)");
            }
            String groupId = config.getProperty("group.id", "file-kafka-app-group");
            String messagesFileName = config.getProperty("messages.file", "messages.txt");
            long pollMs = Long.parseLong(config.getProperty("poll.ms", "1000"));
            long assignmentWaitMs = Long.parseLong(config.getProperty("consumer.assignment.wait.ms", "10000"));
            boolean strictAssignment = Boolean.parseBoolean(config.getProperty("consumer.assignment.strict", "false"));
            boolean validateJsonMessages = Boolean.parseBoolean(config.getProperty("messages.json.validate", "true"));
            boolean prettyPrintJsonMessages = Boolean.parseBoolean(config.getProperty("messages.json.pretty.print", "true"));

            Path messagesPath = runDir.resolve(messagesFileName);

            logInfo("Run directory      : " + runDir);
            logInfo("Properties file    : " + propertiesPath);
            logInfo("Messages file      : " + messagesPath);
            logInfo("Bootstrap servers  : " + bootstrapServers);
            logInfo("Consumer topics    : " + consumerTopics);
            logInfo("Producer topic     : " + producerTopic);
            logInfo("Group ID           : " + groupId);
            logInfo("Assign wait (ms)   : " + assignmentWaitMs);
            logInfo("Assign strict      : " + strictAssignment);
            logInfo("JSON validate      : " + validateJsonMessages);
            logInfo("JSON pretty print  : " + prettyPrintJsonMessages);
            logInfo("Debug enabled      : " + DEBUG_ENABLED);

            ensureTopicsExist(bootstrapServers, consumerTopics, producerTopic, config);

            AtomicBoolean running = new AtomicBoolean(true);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                running.set(false);
                logInfo("Shutdown requested. Stopping consumer...");
            }));

            CountDownLatch consumerAssignedLatch = new CountDownLatch(1);
            startConsumerLoop(config, bootstrapServers, consumerTopics, groupId, pollMs, prettyPrintJsonMessages, running, consumerAssignedLatch);
            waitForConsumerAssignment(consumerAssignedLatch, assignmentWaitMs, strictAssignment);
            publishMessagesFromFile(config, bootstrapServers, producerTopic, messagesPath, validateJsonMessages);
            keepAliveUntilStopped(running);
        } catch (Throwable t) {
            logError("Application failed: " + t.getMessage(), t);
            System.exit(1);
        }
    }

    private static void startConsumerLoop(Properties config,
                                          String bootstrapServers,
                                          List<String> topics,
                                          String groupId,
                                          long pollMs,
                                          boolean prettyPrintJsonMessages,
                                          AtomicBoolean running,
                                          CountDownLatch consumerAssignedLatch) {
        Thread consumerThread = new Thread(() -> {
            Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.getProperty("auto.offset.reset", "latest"));
            consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, config.getProperty("enable.auto.commit", "true"));

            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
                consumer.subscribe(topics, new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<org.apache.kafka.common.TopicPartition> partitions) {
                        // No-op.
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<org.apache.kafka.common.TopicPartition> partitions) {
                        if (!partitions.isEmpty()) {
                            logInfo("Consumer assigned partitions: " + partitions);
                            consumerAssignedLatch.countDown();
                        }
                    }
                });
                logInfo("Consumer started. Listening for new messages...");
                while (running.get()) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(pollMs));
                    if (!consumer.assignment().isEmpty() && consumerAssignedLatch.getCount() > 0) {
                        logInfo("Consumer assigned partitions: " + consumer.assignment());
                        consumerAssignedLatch.countDown();
                    }
                    logDebug("Consumer poll returned " + records.count() + " record(s).");
                    for (ConsumerRecord<String, String> record : records) {
                        String displayValue = formatMessageForDisplay(record.value(), prettyPrintJsonMessages);
                        logInfo(String.format("Consumed -> topic=%s partition=%d offset=%d key=%s%nvalue=%s",
                                record.topic(),
                                record.partition(),
                                record.offset(),
                                record.key(),
                                displayValue));
                    }
                }
            } catch (Exception e) {
                logError("Consumer thread stopped due to error: " + e.getMessage(), e);
                running.set(false);
            }
        }, "kafka-consumer-thread");

        consumerThread.setDaemon(true);
        consumerThread.start();
    }

    private static void waitForConsumerAssignment(CountDownLatch consumerAssignedLatch,
                                                  long assignmentWaitMs,
                                                  boolean strictAssignment)
            throws InterruptedException {
        boolean assigned = consumerAssignedLatch.await(assignmentWaitMs, TimeUnit.MILLISECONDS);
        if (assigned) {
            logInfo("Consumer assignment complete. Starting producer publish.");
        } else {
            String message = "Consumer assignment not confirmed within timeout (" + assignmentWaitMs + " ms). " +
                    "Likely causes: topic missing/unavailable, broker not reachable, or another consumer " +
                    "in same group owns all partitions. Try a unique group.id and/or increase consumer.assignment.wait.ms.";
            if (strictAssignment) {
                throw new IllegalStateException(message);
            }
            logWarn(message);
            logWarn("Continuing to publish because strict assignment is disabled.");
        }
    }

    private static void publishMessagesFromFile(Properties config,
                                                String bootstrapServers,
                                                String topic,
                                                Path messagesPath,
                                                boolean validateJsonMessages) throws IOException {
        if (!Files.exists(messagesPath)) {
            logWarn("Messages file not found. Skipping publish: " + messagesPath);
            return;
        }

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, config.getProperty("acks", "all"));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            long sent = 0;
            for (String line : Files.readAllLines(messagesPath)) {
                String value = line.trim();
                if (value.isEmpty()) {
                    continue;
                }
                if (validateJsonMessages) {
                    validateJson(value);
                }

                ProducerRecord<String, String> record = new ProducerRecord<>(topic, value);
                producer.send(record).get();
                sent++;
                logInfo(String.format("Produced -> topic=%s value=%s", topic, value));
            }
            logInfo("Finished publishing messages from file. Sent count: " + sent);
        } catch (Exception e) {
            throw new IllegalStateException("Failed while publishing messages file " + messagesPath, e);
        }
    }

    private static void keepAliveUntilStopped(AtomicBoolean running) throws InterruptedException {
        while (running.get()) {
            Thread.sleep(1000);
        }
    }

    private static Properties loadProperties(Path propertiesPath) throws IOException {
        Properties props = new Properties();
        try (InputStream input = Files.newInputStream(propertiesPath)) {
            props.load(input);
        }
        return props;
    }

    private static String resolveWithFallback(Properties properties, String key, String fallbackKey) {
        String value = properties.getProperty(key);
        if (value != null && !value.isBlank()) {
            return value;
        }
        return properties.getProperty(fallbackKey);
    }

    private static List<String> parseTopics(String csvTopics) {
        if (csvTopics == null || csvTopics.isBlank()) {
            throw new IllegalStateException("Missing required property: consumer.topics (or legacy topic)");
        }

        List<String> topics = Arrays.stream(csvTopics.split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .collect(Collectors.toList());

        if (topics.isEmpty()) {
            throw new IllegalStateException("No valid consumer topics found in consumer.topics");
        }
        return Collections.unmodifiableList(topics);
    }

    private static String require(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing required property: " + key);
        }
        return value;
    }

    private static void validateJson(String payload) {
        try {
            OBJECT_MAPPER.readTree(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Invalid JSON in messages file: " + payload, e);
        }
    }

    private static void ensureTopicsExist(String bootstrapServers,
                                          List<String> consumerTopics,
                                          String producerTopic,
                                          Properties config) {
        short replicationFactor = Short.parseShort(config.getProperty("topic.replication.factor", "1"));
        int partitions = Integer.parseInt(config.getProperty("topic.partitions", "1"));

        Set<String> requiredTopics = new LinkedHashSet<>(consumerTopics);
        requiredTopics.add(producerTopic);

        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient adminClient = AdminClient.create(adminProps)) {
            Set<String> existingTopics = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);
            List<NewTopic> missingTopics = requiredTopics.stream()
                    .filter(topic -> !existingTopics.contains(topic))
                    .map(topic -> new NewTopic(topic, partitions, replicationFactor))
                    .collect(Collectors.toList());

            if (missingTopics.isEmpty()) {
                return;
            }

            adminClient.createTopics(missingTopics).all().get(10, TimeUnit.SECONDS);
            logInfo("Created missing topics: " + missingTopics.stream()
                    .map(NewTopic::name)
                    .collect(Collectors.toList()));
        } catch (Exception e) {
            throw new IllegalStateException("Unable to verify/create Kafka topics " + requiredTopics, e);
        }
    }

    private static String formatMessageForDisplay(String value, boolean prettyPrintJsonMessages) {
        if (!prettyPrintJsonMessages) {
            return value;
        }

        try {
            JsonNode node = OBJECT_MAPPER.readTree(value);
            return OBJECT_MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(node);
        } catch (Exception ignored) {
            return value;
        }
    }

    private static Path resolveRunDirectory() {
        try {
            Path location = Paths.get(FileKafkaApp.class.getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .toURI());

            // Running from JAR -> path is .../app.jar, from IDE -> path is target/classes.
            if (Files.isRegularFile(location)) {
                return location.getParent();
            }

            Path cwd = Paths.get("").toAbsolutePath().normalize();
            return cwd;
        } catch (URISyntaxException e) {
            return Paths.get("").toAbsolutePath().normalize();
        }
    }

    private static String timestamp() {
        return LocalDateTime.now().format(TS_FORMAT);
    }

    private static void logInfo(String message) {
        System.out.println("[" + timestamp() + "] [INFO ] " + message);
    }

    private static void logWarn(String message) {
        System.out.println("[" + timestamp() + "] [WARN ] " + message);
    }

    private static void logDebug(String message) {
        if (DEBUG_ENABLED) {
            System.out.println("[" + timestamp() + "] [DEBUG] " + message);
        }
    }

    private static void logError(String message, Throwable throwable) {
        System.err.println("[" + timestamp() + "] [ERROR] " + message);
        if (throwable != null) {
            throwable.printStackTrace(System.err);
        }
    }
}
