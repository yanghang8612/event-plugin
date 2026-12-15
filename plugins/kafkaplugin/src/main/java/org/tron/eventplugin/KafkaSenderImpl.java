package org.tron.eventplugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.pf4j.util.StringUtils;

@Slf4j(topic = "event")
public class KafkaSenderImpl implements AutoCloseable {

  static final String DEFAULT_MAX_REQUEST_SIZE = "16777216";
  static final long DEFAULT_SYNC_SEND_TIMEOUT_MS = 30_000L;
  static final String SYNC_SEND_TIMEOUT_CONFIG = "send.timeout.ms";
  static final String DEFAULT_DELIVERY_TIMEOUT_MS = "30000";
  static final String DEFAULT_REQUEST_TIMEOUT_MS = "15000";
  static final String DEFAULT_MAX_BLOCK_MS = "30000";
  static final long DEFAULT_CLOSE_TIMEOUT_SECONDS = 10L;
  private static final String STRING_SERIALIZER =
      "org.apache.kafka.common.serialization.StringSerializer";

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static volatile KafkaSenderImpl instance = null;

  @Setter
  private String serverAddress = "";
  private String dbConfig = "";
  private volatile long syncSendTimeoutMs = DEFAULT_SYNC_SEND_TIMEOUT_MS;
  private boolean loaded = false;

  private volatile Producer<String, String> producer;
  private Function<Properties, Producer<String, String>> producerFactory = KafkaProducer::new;

  @Getter
  private BlockingQueue<Object> triggerQueue = new LinkedBlockingQueue<>();

  private String blockTopic = "";
  private String transactionTopic = "";
  private String contractEventTopic = "";
  private String contractLogTopic = "";
  private String solidityTopic = "";
  private String solidityLogTopic = "";
  private String solidityEventTopic = "";
  private String blockContractLogTopic = "";
  private String trc20TrackerTopic = "";
  private String blockErasedTopic = "";
  private String transferTrackerTopic = "";
  private String freezeTrackerTopic = "";
  private String stakeTrackerTopic = "";
  private String multiAuthTrackerTopic = "";
  private String shieldedTRC20TrackerTopic = "";
  private String shieldedSolidityTRC20TrackerTopic = "";
  private String justlendTrackerTopic = "";

  private Thread triggerProcessThread;
  private volatile boolean isRunTriggerProcessThread = true;

  public static KafkaSenderImpl getInstance() {
    if (Objects.isNull(instance)) {
      synchronized (KafkaSenderImpl.class) {
        if (Objects.isNull(instance)) {
          instance = new KafkaSenderImpl();
        }
      }
    }
    return instance;
  }

  public void setDBConfig(String dbConfig) {
    this.dbConfig = dbConfig == null ? "" : dbConfig;
  }

  void setProducerFactory(Function<Properties, Producer<String, String>> producerFactory) {
    this.producerFactory = producerFactory == null ? KafkaProducer::new : producerFactory;
  }

  void resetForTest() {
    close();
    serverAddress = "";
    dbConfig = "";
    syncSendTimeoutMs = DEFAULT_SYNC_SEND_TIMEOUT_MS;
    producerFactory = KafkaProducer::new;
    triggerQueue.clear();
    blockTopic = "";
    transactionTopic = "";
    contractEventTopic = "";
    contractLogTopic = "";
    solidityTopic = "";
    solidityLogTopic = "";
    solidityEventTopic = "";
    blockContractLogTopic = "";
    trc20TrackerTopic = "";
    blockErasedTopic = "";
    transferTrackerTopic = "";
    freezeTrackerTopic = "";
    stakeTrackerTopic = "";
    multiAuthTrackerTopic = "";
    shieldedTRC20TrackerTopic = "";
    shieldedSolidityTRC20TrackerTopic = "";
    justlendTrackerTopic = "";
  }

  public synchronized void init() {
    if (loaded) {
      return;
    }

    isRunTriggerProcessThread = true;
    producer = createProducer();

    triggerProcessThread = new Thread(triggerProcessLoop, "kafka-event-trigger-processor");
    triggerProcessThread.start();
    loaded = true;
  }

  public void setTopic(int triggerType, String topic) {
    String normalizedTopic = topic == null ? "" : topic.trim();
    EventTopic eventTopic = EventTopic.getEventTopicByType(triggerType, normalizedTopic);
    if (eventTopic == null) {
      log.error("Unknown trigger type {}", triggerType);
      return;
    }
    switch (eventTopic) {
      case BLOCK_TRIGGER:
        blockTopic = normalizedTopic;
        break;
      case TRANSACTION_TRIGGER:
        transactionTopic = normalizedTopic;
        break;
      case CONTRACT_EVENT_TRIGGER:
        contractEventTopic = normalizedTopic;
        break;
      case CONTRACT_LOG_TRIGGER:
        contractLogTopic = normalizedTopic;
        break;
      case SOLIDITY_TRIGGER:
        solidityTopic = normalizedTopic;
        break;
      case SOLIDITY_EVENT:
        solidityEventTopic = normalizedTopic;
        break;
      case SOLIDITY_LOG:
        solidityLogTopic = normalizedTopic;
        break;
      case BLOCK_CONTRACT_LOG_TRIGGER:
        blockContractLogTopic = normalizedTopic;
        break;
      case TRC20TRACKER_TRIGGER:
        trc20TrackerTopic = normalizedTopic;
        break;
      case BLOCK_ERASE_TRIGGER:
        blockErasedTopic = normalizedTopic;
        break;
      case SHIELDED_TRC20TRACKER_TRIGGER:
        shieldedTRC20TrackerTopic = normalizedTopic;
        break;
      case SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER:
        shieldedSolidityTRC20TrackerTopic = normalizedTopic;
        break;
      case TRANSFER_TRACKER_TRIGGER:
      case TRANSFER_TRIGGER:
        transferTrackerTopic = normalizedTopic;
        break;
      case MULTIAUTH_TRACKER_TRIGGER:
        multiAuthTrackerTopic = normalizedTopic;
        break;
      case FREEZE_TRACKER_TRIGGER:
        freezeTrackerTopic = normalizedTopic;
        break;
      case STAKE_TRACKER_TRIGGER:
        stakeTrackerTopic = normalizedTopic;
        break;
      case JUSTLEND_TRACKER_TRIGGER:
        justlendTrackerTopic = normalizedTopic;
        break;
    }
  }

  long getSyncSendTimeoutMs() {
    return syncSendTimeoutMs;
  }

  Properties buildProducerProperties() {
    Properties props = new Properties();
    props.put("acks", "all");
    props.put("enable.idempotence", "true");
    props.put("delivery.timeout.ms", DEFAULT_DELIVERY_TIMEOUT_MS);
    props.put("request.timeout.ms", DEFAULT_REQUEST_TIMEOUT_MS);
    props.put("max.block.ms", DEFAULT_MAX_BLOCK_MS);
    props.put("linger.ms", "1");
    props.put("max.request.size", DEFAULT_MAX_REQUEST_SIZE);

    if (StringUtils.isNotNullOrEmpty(this.dbConfig)) {
      String trimmed = this.dbConfig.trim();
      File configFile = new File(trimmed);
      if (configFile.isFile()) {
        try (InputStreamReader reader = new InputStreamReader(
            new FileInputStream(configFile), StandardCharsets.UTF_8)) {
          props.load(reader);
        } catch (IOException e) {
          throw new IllegalStateException(
              "Failed to load kafka properties from file: " + trimmed, e);
        }
      } else if (trimmed.contains("=")) {
        String[] entries = trimmed.split(";");
        for (String rawEntry : entries) {
          String entry = rawEntry.trim();
          if (entry.isEmpty()) {
            continue;
          }
          int idx = entry.indexOf('=');
          if (idx <= 0) {
            throw new IllegalArgumentException(
                "Invalid inline kafka dbConfig entry: '" + entry + "'");
          }
          String key = entry.substring(0, idx).trim();
          String value = entry.substring(idx + 1).trim();
          if (key.isEmpty() || value.isEmpty()) {
            throw new IllegalArgumentException(
                "Invalid inline kafka dbConfig entry: '" + entry + "'");
          }
          props.put(key, value);
        }
      } else if (trimmed.endsWith(".properties") || trimmed.startsWith("/")
          || trimmed.startsWith("./") || trimmed.startsWith("../")
          || trimmed.contains("/") || trimmed.contains("\\")) {
        throw new IllegalArgumentException("Kafka properties file does not exist: " + trimmed);
      } else if (trimmed.contains("|")) {
        log.warn("Ignoring legacy pipe-delimited dbConfig for Kafka plugin");
      } else {
        throw new IllegalArgumentException("Unrecognized kafka dbConfig format: " + trimmed);
      }
    }

    // Extract plugin-level sync send timeout (stripped before passing Properties to KafkaProducer).
    long resolvedTimeoutMs = DEFAULT_SYNC_SEND_TIMEOUT_MS;
    Object customTimeout = props.remove(SYNC_SEND_TIMEOUT_CONFIG);
    if (customTimeout != null) {
      resolvedTimeoutMs = parsePositiveLong(
          String.valueOf(customTimeout), SYNC_SEND_TIMEOUT_CONFIG);
    } else if (props.getProperty("delivery.timeout.ms") != null) {
      resolvedTimeoutMs = parsePositiveLong(
          props.getProperty("delivery.timeout.ms"), "delivery.timeout.ms");
    }
    this.syncSendTimeoutMs = resolvedTimeoutMs;

    if (StringUtils.isNotNullOrEmpty(this.serverAddress)) {
      props.put("bootstrap.servers", this.serverAddress.trim());
    }
    props.putIfAbsent("key.serializer", STRING_SERIALIZER);
    props.putIfAbsent("value.serializer", STRING_SERIALIZER);
    validateProducerProperties(props);
    return props;
  }

  private static void validateProducerProperties(Properties props) {
    String acks = props.getProperty("acks", "").trim().toLowerCase(Locale.ROOT);
    if (!"all".equals(acks) && !"-1".equals(acks)) {
      throw new IllegalArgumentException(
          "Kafka sync durability requires acks=all or -1, got: '" + acks + "'");
    }
    String idempotence =
        props.getProperty("enable.idempotence", "").trim().toLowerCase(Locale.ROOT);
    if (!"true".equals(idempotence)) {
      throw new IllegalArgumentException(
          "Kafka sync durability requires enable.idempotence=true, got: '" + idempotence + "'");
    }
    String retriesRaw = props.getProperty("retries");
    if (retriesRaw != null) {
      long retries = parsePositiveLong(retriesRaw, "retries");
      if (retries > Integer.MAX_VALUE) {
        throw new IllegalArgumentException("Kafka retries out of int range: " + retriesRaw);
      }
    }
    String inFlightRaw = props.getProperty("max.in.flight.requests.per.connection");
    if (inFlightRaw != null) {
      long inFlight = parsePositiveLong(inFlightRaw, "max.in.flight.requests.per.connection");
      if (inFlight > 5L) {
        throw new IllegalArgumentException(
            "Kafka idempotence requires max.in.flight.requests.per.connection <= 5, got: "
                + inFlightRaw);
      }
    }
    String keySerializer = props.getProperty("key.serializer", "").trim();
    String valueSerializer = props.getProperty("value.serializer", "").trim();
    if (!STRING_SERIALIZER.equals(keySerializer) || !STRING_SERIALIZER.equals(valueSerializer)) {
      throw new IllegalArgumentException(
          "Kafka plugin requires StringSerializer for key and value, got key="
              + keySerializer + ", value=" + valueSerializer);
    }
  }

  private static long parsePositiveLong(String raw, String keyName) {
    if (raw == null || raw.trim().isEmpty()) {
      throw new IllegalArgumentException("Empty numeric value for kafka config: " + keyName);
    }
    try {
      long parsed = Long.parseLong(raw.trim());
      if (parsed > 0L) {
        return parsed;
      }
      throw new IllegalArgumentException(
          "Kafka config " + keyName + " must be positive, got: '" + raw + "'");
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          "Invalid numeric kafka config " + keyName + ": '" + raw + "'", e);
    }
  }

  private Producer<String, String> createProducer() {
    Thread currentThread = Thread.currentThread();
    ClassLoader savedClassLoader = currentThread.getContextClassLoader();
    currentThread.setContextClassLoader(null);
    try {
      return producerFactory.apply(buildProducerProperties());
    } finally {
      currentThread.setContextClassLoader(savedClassLoader);
    }
  }

  public void sendKafkaRecord(int eventType, String kafkaTopic, Object data) {
    Producer<String, String> activeProducer = this.producer;
    if (Objects.isNull(activeProducer) || Objects.isNull(data)
        || StringUtils.isNullOrEmpty(kafkaTopic)) {
      return;
    }

    ProducerRecord<String, String> record = new ProducerRecord<String, String>(
        kafkaTopic, String.valueOf(data));
    try {
      activeProducer.send(record, new Callback() {
        @Override
        public void onCompletion(RecordMetadata metadata, Exception exception) {
          if (exception != null) {
            log.error("sendKafkaRecord failed, eventType={}, topic={}",
                eventType, kafkaTopic, exception);
          } else if (metadata != null) {
            log.debug("sendKafkaRecord successfully, topic={}, partition={}, offset={}",
                metadata.topic(), metadata.partition(), metadata.offset());
          }
        }
      });
    } catch (Exception e) {
      log.error("sendKafkaRecord failed, eventType={}, topic={}", eventType, kafkaTopic, e);
    }
  }

  public void sendKafkaRecordSync(int eventType, String kafkaTopic, Object data) {
    if (Objects.isNull(data) || String.valueOf(data).trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Kafka sync event payload is empty for eventType=" + eventType);
    }
    if (StringUtils.isNullOrEmpty(kafkaTopic)) {
      throw new IllegalStateException(
          "Kafka topic is not configured for eventType=" + eventType);
    }
    Producer<String, String> activeProducer = this.producer;
    if (Objects.isNull(activeProducer)) {
      throw new IllegalStateException(
          "Kafka producer is not initialized for topic " + kafkaTopic);
    }

    ProducerRecord<String, String> record = new ProducerRecord<String, String>(
        kafkaTopic, String.valueOf(data));
    try {
      RecordMetadata metadata = activeProducer.send(record)
          .get(this.syncSendTimeoutMs, TimeUnit.MILLISECONDS);
      if (metadata != null) {
        log.debug("sendKafkaRecordSync successfully, topic={}, partition={}, offset={}",
            metadata.topic(), metadata.partition(), metadata.offset());
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.error("sendKafkaRecordSync interrupted, eventType={}, topic={}",
          eventType, kafkaTopic, e);
      throw new RuntimeException("Kafka sync send interrupted for topic " + kafkaTopic, e);
    } catch (Exception e) {
      log.error("sendKafkaRecordSync failed, eventType={}, topic={}",
          eventType, kafkaTopic, e);
      throw new RuntimeException("Kafka sync send failed for topic " + kafkaTopic, e);
    }
  }

  private void sendIfTopicConfigured(EventTopic eventTopic, String kafkaTopic, Object data) {
    if (Objects.isNull(data) || StringUtils.isNullOrEmpty(kafkaTopic)) {
      return;
    }
    sendKafkaRecord(eventTopic.getType(), kafkaTopic, data);
  }

  private void sendSyncIfTopicConfigured(EventTopic eventTopic, String kafkaTopic, Object data) {
    if (Objects.isNull(data) || String.valueOf(data).trim().isEmpty()) {
      throw new IllegalArgumentException(
          "Kafka sync event payload is empty for " + eventTopic.getName());
    }
    if (StringUtils.isNullOrEmpty(kafkaTopic)) {
      throw new IllegalStateException(
          "Kafka topic is not configured for " + eventTopic.getName());
    }
    sendKafkaRecordSync(eventTopic.getType(), kafkaTopic, data);
  }

  public void handleBlockEvent(Object data) {
    sendIfTopicConfigured(EventTopic.BLOCK_TRIGGER, blockTopic, data);
  }

  public void handleTransactionTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.TRANSACTION_TRIGGER, transactionTopic, data);
  }

  public void handleContractLogTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.CONTRACT_LOG_TRIGGER, contractLogTopic, data);
  }

  public void handleContractEventTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.CONTRACT_EVENT_TRIGGER, contractEventTopic, data);
  }

  public void handleSolidityTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.SOLIDITY_TRIGGER, solidityTopic, data);
  }

  public void handleSolidityLogTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.SOLIDITY_LOG, solidityLogTopic, data);
  }

  public void handleSolidityEventTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.SOLIDITY_EVENT, solidityEventTopic, data);
  }

  public void handleBlockContractLogTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.BLOCK_CONTRACT_LOG_TRIGGER, blockContractLogTopic, data);
  }

  public void handleTrc20Trigger(Object data) {
    sendIfTopicConfigured(EventTopic.TRC20TRACKER_TRIGGER, trc20TrackerTopic, data);
  }

  public void handleTrc20TriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.TRC20TRACKER_TRIGGER, trc20TrackerTopic, data);
  }

  public void handleBlockEraseTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.BLOCK_ERASE_TRIGGER, blockErasedTopic, data);
  }

  public void handleTransferTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.TRANSFER_TRACKER_TRIGGER, transferTrackerTopic, data);
  }

  public void handleTransferTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.TRANSFER_TRACKER_TRIGGER, transferTrackerTopic, data);
  }

  public void handleFreezeTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.FREEZE_TRACKER_TRIGGER, freezeTrackerTopic, data);
  }

  public void handleFreezeTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.FREEZE_TRACKER_TRIGGER, freezeTrackerTopic, data);
  }

  public void handleStakeTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.STAKE_TRACKER_TRIGGER, stakeTrackerTopic, data);
  }

  public void handleStakeTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.STAKE_TRACKER_TRIGGER, stakeTrackerTopic, data);
  }

  public void handleMultiAuthTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.MULTIAUTH_TRACKER_TRIGGER, multiAuthTrackerTopic, data);
  }

  public void handleMultiAuthTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.MULTIAUTH_TRACKER_TRIGGER, multiAuthTrackerTopic, data);
  }

  public void handleShieldedTrc20Trigger(Object data) {
    sendIfTopicConfigured(EventTopic.SHIELDED_TRC20TRACKER_TRIGGER,
        shieldedTRC20TrackerTopic, data);
  }

  public void handleShieldedTrc20TriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.SHIELDED_TRC20TRACKER_TRIGGER,
        shieldedTRC20TrackerTopic, data);
  }

  public void handleShieldedTrc20SolidityTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER,
        shieldedSolidityTRC20TrackerTopic, data);
  }

  public void handleShieldedTrc20SolidityTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER,
        shieldedSolidityTRC20TrackerTopic, data);
  }

  public void handleJustLendTrackerTrigger(Object data) {
    sendIfTopicConfigured(EventTopic.JUSTLEND_TRACKER_TRIGGER, justlendTrackerTopic, data);
  }

  public void handleJustLendTrackerTriggerSync(Object data) {
    sendSyncIfTopicConfigured(EventTopic.JUSTLEND_TRACKER_TRIGGER, justlendTrackerTopic, data);
  }

  private final Runnable triggerProcessLoop =
      () -> {
        while (isRunTriggerProcessThread) {
          try {
            String triggerData = (String) triggerQueue.poll(1, TimeUnit.SECONDS);
            if (Objects.isNull(triggerData)) {
              continue;
            }
            // check if it's json
            JsonNode jsonObject = OBJECT_MAPPER.readTree(triggerData);

            if (!jsonObject.has("triggerName")) {
              log.error("Invalid triggerData without triggerName: {}", triggerData);
              continue;
            }
            String triggerName = getString(jsonObject, "triggerName");
            EventTopic eventTopic = EventTopic.getEventTopicByName(triggerName);
            if (eventTopic == null) {
              log.error("Not matched triggerName {} in data {}", triggerName, triggerData);
              continue;
            }
            switch (eventTopic) {
              case BLOCK_TRIGGER:
                handleBlockEvent(triggerData);
                break;
              case TRANSACTION_TRIGGER:
                handleTransactionTrigger(triggerData);
                break;
              case CONTRACT_LOG_TRIGGER:
                handleContractLogTrigger(triggerData);
                break;
              case CONTRACT_EVENT_TRIGGER:
                handleContractEventTrigger(triggerData);
                break;
              case SOLIDITY_TRIGGER:
                handleSolidityTrigger(triggerData);
                break;
              case SOLIDITY_LOG:
                handleSolidityLogTrigger(triggerData);
                break;
              case SOLIDITY_EVENT:
                handleSolidityEventTrigger(triggerData);
                break;
              case BLOCK_CONTRACT_LOG_TRIGGER:
                handleBlockContractLogTrigger(triggerData);
                break;
              case TRC20TRACKER_TRIGGER:
                handleTrc20Trigger(triggerData);
                break;
              case BLOCK_ERASE_TRIGGER:
                handleBlockEraseTrigger(triggerData);
                break;
              case SHIELDED_TRC20TRACKER_TRIGGER:
                handleShieldedTrc20Trigger(triggerData);
                break;
              case SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER:
                handleShieldedTrc20SolidityTrigger(triggerData);
                break;
              case TRANSFER_TRACKER_TRIGGER:
              case TRANSFER_TRIGGER:
                handleTransferTrigger(triggerData);
                break;
              case MULTIAUTH_TRACKER_TRIGGER:
                handleMultiAuthTrigger(triggerData);
                break;
              case FREEZE_TRACKER_TRIGGER:
                handleFreezeTrigger(triggerData);
                break;
              case STAKE_TRACKER_TRIGGER:
                handleStakeTrigger(triggerData);
                break;
              case JUSTLEND_TRACKER_TRIGGER:
                handleJustLendTrackerTrigger(triggerData);
                break;
            }
            log.debug("handle triggerData: {}", triggerData);
          } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
          } catch (Exception ex) {
            log.error("unknown exception happened in process capsule loop", ex);
          } catch (Throwable throwable) {
            log.error("unknown throwable happened in process capsule loop", throwable);
          }
        }
      };

  private String getString(JsonNode node, String key) {
    JsonNode value = node.get(key);
    if (Objects.isNull(value) || value.isNull()) {
      return null;
    }
    return value.asText();
  }

  @Override
  public synchronized void close() {
    log.info("Closing KafkaSender...");
    isRunTriggerProcessThread = false;
    if (triggerProcessThread != null) {
      triggerProcessThread.interrupt();
      try {
        triggerProcessThread.join(1000);
      } catch (InterruptedException e) {
        log.warn("Interrupted while waiting for triggerProcessThread to stop");
        Thread.currentThread().interrupt();
      }
      triggerProcessThread = null;
    }
    Producer<String, String> activeProducer = this.producer;
    try {
      if (activeProducer != null) {
        activeProducer.close(Duration.ofSeconds(DEFAULT_CLOSE_TIMEOUT_SECONDS));
      }
    } finally {
      this.producer = null;
      this.loaded = false;
    }
    log.info("KafkaSender Closed.");
  }
}
