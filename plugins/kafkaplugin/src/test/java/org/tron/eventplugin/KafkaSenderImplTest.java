package org.tron.eventplugin;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class KafkaSenderImplTest {

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  private MockProducer<String, String> mockProducer;
  private KafkaEventListener listener;

  @Before
  public void setUp() {
    KafkaSenderImpl sender = KafkaSenderImpl.getInstance();
    sender.resetForTest();
    mockProducer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
    sender.setProducerFactory(props -> mockProducer);
    listener = new KafkaEventListener();
    listener.setServerAddress("127.0.0.1:9092");
  }

  @After
  public void tearDown() {
    KafkaSenderImpl.getInstance().resetForTest();
  }

  @Test
  public void testAllStandardAndCustomTopicsRouteToConfiguredKafkaTopics() throws Exception {
    Map<Integer, String> topicConfigs = new LinkedHashMap<>();
    topicConfigs.put(EventTopic.BLOCK_TRIGGER.getType(), "custom.block");
    topicConfigs.put(EventTopic.TRANSACTION_TRIGGER.getType(), "custom.tx");
    topicConfigs.put(EventTopic.CONTRACT_LOG_TRIGGER.getType(), "custom.contractlog");
    topicConfigs.put(EventTopic.CONTRACT_EVENT_TRIGGER.getType(), "custom.contractevent");
    topicConfigs.put(EventTopic.SOLIDITY_TRIGGER.getType(), "custom.solidity");
    topicConfigs.put(EventTopic.SOLIDITY_EVENT.getType(), "custom.solidityevent");
    topicConfigs.put(EventTopic.SOLIDITY_LOG.getType(), "custom.soliditylog");
    topicConfigs.put(EventTopic.BLOCK_CONTRACT_LOG_TRIGGER.getType(), "custom.blockcontractlog");
    topicConfigs.put(EventTopic.TRC20TRACKER_TRIGGER.getType(), "custom.balance");
    topicConfigs.put(EventTopic.JUSTLEND_TRACKER_TRIGGER.getType(), "  custom.justlend.v1  ");
    topicConfigs.put(EventTopic.BLOCK_ERASE_TRIGGER.getType(), "custom.blockErased");
    topicConfigs.put(EventTopic.SHIELDED_TRC20TRACKER_TRIGGER.getType(), "custom.shielded");
    topicConfigs.put(EventTopic.SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER.getType(),
        "custom.shielded.solidity");
    topicConfigs.put(EventTopic.TRANSFER_TRACKER_TRIGGER.getType(), "custom.transfer");
    topicConfigs.put(EventTopic.MULTIAUTH_TRACKER_TRIGGER.getType(), "custom.multiauth");
    topicConfigs.put(EventTopic.FREEZE_TRACKER_TRIGGER.getType(), "custom.freeze");
    topicConfigs.put(EventTopic.STAKE_TRACKER_TRIGGER.getType(), "custom.stake");

    for (Map.Entry<Integer, String> entry : topicConfigs.entrySet()) {
      listener.setTopic(entry.getKey(), entry.getValue());
    }
    listener.start();

    listener.handleBlockEvent("{\"triggerName\":\"blockTrigger\",\"id\":1}");
    listener.handleTransactionTrigger("{\"triggerName\":\"transactionTrigger\",\"id\":2}");
    listener.handleContractLogTrigger("{\"triggerName\":\"contractLogTrigger\",\"id\":3}");
    listener.handleContractEventTrigger("{\"triggerName\":\"contractEventTrigger\",\"id\":4}");
    listener.handleSolidityTrigger("{\"triggerName\":\"solidityTrigger\",\"id\":5}");
    listener.handleSolidityEventTrigger("{\"triggerName\":\"solidityEventTrigger\",\"id\":6}");
    listener.handleSolidityLogTrigger("{\"triggerName\":\"solidityLogTrigger\",\"id\":7}");
    listener.handleBlockContractLogTrigger(
        "{\"triggerName\":\"blockContractLogTrigger\",\"id\":8}");
    listener.handleTRC20Event("{\"triggerName\":\"trc20TrackerTrigger\",\"id\":9}");
    listener.handleJustLendTrackerTrigger("{\"triggerName\":\"justLendTracker\",\"id\":10}");
    listener.handleBlockEvent("{\"triggerName\":\"blockErasedTrigger\",\"id\":11}");
    listener.handleShieldedTRC20Event("{\"triggerName\":\"shieldedTRC20Tracker\",\"id\":12}");
    listener.handleShieldedTRC20Event(
        "{\"triggerName\":\"shieldedTRC20SolidityTracker\",\"id\":13}");
    listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":14}");
    listener.handleMultiAuthTrigger("{\"triggerName\":\"multiAuthTracker\",\"id\":15}");
    listener.handleFreezeBalanceEvent("{\"triggerName\":\"freezeBalanceTrigger\",\"id\":16}");
    listener.handleStakeBalanceEvent("{\"triggerName\":\"stakeBalanceTrigger\",\"id\":17}");

    waitForSentCount(17);

    List<ProducerRecord<String, String>> history = mockProducer.history();
    assertEquals(17, history.size());
    Map<String, String> topicToPayload = new HashMap<>();
    for (ProducerRecord<String, String> record : history) {
      topicToPayload.put(record.topic(), record.value());
    }
    assertEquals("{\"triggerName\":\"blockTrigger\",\"id\":1}", topicToPayload.get("custom.block"));
    assertEquals("{\"triggerName\":\"transactionTrigger\",\"id\":2}",
        topicToPayload.get("custom.tx"));
    assertEquals("{\"triggerName\":\"contractLogTrigger\",\"id\":3}",
        topicToPayload.get("custom.contractlog"));
    assertEquals("{\"triggerName\":\"contractEventTrigger\",\"id\":4}",
        topicToPayload.get("custom.contractevent"));
    assertEquals("{\"triggerName\":\"solidityTrigger\",\"id\":5}",
        topicToPayload.get("custom.solidity"));
    assertEquals("{\"triggerName\":\"solidityEventTrigger\",\"id\":6}",
        topicToPayload.get("custom.solidityevent"));
    assertEquals("{\"triggerName\":\"solidityLogTrigger\",\"id\":7}",
        topicToPayload.get("custom.soliditylog"));
    assertEquals("{\"triggerName\":\"blockContractLogTrigger\",\"id\":8}",
        topicToPayload.get("custom.blockcontractlog"));
    assertEquals("{\"triggerName\":\"trc20TrackerTrigger\",\"id\":9}",
        topicToPayload.get("custom.balance"));
    assertEquals("{\"triggerName\":\"justLendTracker\",\"id\":10}",
        topicToPayload.get("custom.justlend.v1"));
    assertEquals("{\"triggerName\":\"blockErasedTrigger\",\"id\":11}",
        topicToPayload.get("custom.blockErased"));
    assertEquals("{\"triggerName\":\"shieldedTRC20Tracker\",\"id\":12}",
        topicToPayload.get("custom.shielded"));
    assertEquals("{\"triggerName\":\"shieldedTRC20SolidityTracker\",\"id\":13}",
        topicToPayload.get("custom.shielded.solidity"));
    assertEquals("{\"triggerName\":\"transferTracker\",\"id\":14}",
        topicToPayload.get("custom.transfer"));
    assertEquals("{\"triggerName\":\"multiAuthTracker\",\"id\":15}",
        topicToPayload.get("custom.multiauth"));
    assertEquals("{\"triggerName\":\"freezeBalanceTrigger\",\"id\":16}",
        topicToPayload.get("custom.freeze"));
    assertEquals("{\"triggerName\":\"stakeBalanceTrigger\",\"id\":17}",
        topicToPayload.get("custom.stake"));
  }

  @Test
  public void testEmptyAndUnconfiguredTopicsDoNotEmitRecords() throws Exception {
    listener.setTopic(EventTopic.JUSTLEND_TRACKER_TRIGGER.getType(), "");
    listener.setTopic(EventTopic.BLOCK_CONTRACT_LOG_TRIGGER.getType(), "active.bcl");
    listener.start();

    listener.handleJustLendTrackerTrigger("{\"triggerName\":\"justLendTracker\",\"id\":1}");
    listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":2}");
    listener.handleBlockContractLogTrigger(
        "{\"triggerName\":\"blockContractLogTrigger\",\"id\":3}");

    waitForSentCount(1);

    List<ProducerRecord<String, String>> history = mockProducer.history();
    assertEquals(1, history.size());
    assertEquals("active.bcl", history.get(0).topic());
  }

  @Test
  public void testBuildProducerPropertiesAndDbConfigModes() throws Exception {
    KafkaSenderImpl sender = KafkaSenderImpl.getInstance();

    // Default properties
    Properties defaults = sender.buildProducerProperties();
    assertEquals(KafkaSenderImpl.DEFAULT_MAX_REQUEST_SIZE,
        defaults.getProperty("max.request.size"));
    assertEquals("all", defaults.getProperty("acks"));
    assertEquals("true", defaults.getProperty("enable.idempotence"));
    assertEquals(KafkaSenderImpl.DEFAULT_DELIVERY_TIMEOUT_MS,
        defaults.getProperty("delivery.timeout.ms"));
    assertEquals(KafkaSenderImpl.DEFAULT_SYNC_SEND_TIMEOUT_MS, sender.getSyncSendTimeoutMs());
    assertFalse(defaults.containsKey(KafkaSenderImpl.SYNC_SEND_TIMEOUT_CONFIG));

    // Inline key=value;... overrides (including custom send.timeout.ms stripped from Kafka props)
    listener.setDBConfig(
        "compression.type=lz4;max.request.size=20971520;linger.ms=5;send.timeout.ms=12000");
    Properties inlineProps = sender.buildProducerProperties();
    assertEquals("lz4", inlineProps.getProperty("compression.type"));
    assertEquals("20971520", inlineProps.getProperty("max.request.size"));
    assertEquals("5", inlineProps.getProperty("linger.ms"));
    assertEquals("127.0.0.1:9092", inlineProps.getProperty("bootstrap.servers"));
    assertEquals(12_000L, sender.getSyncSendTimeoutMs());
    assertFalse(inlineProps.containsKey(KafkaSenderImpl.SYNC_SEND_TIMEOUT_CONFIG));

    // Properties file override
    File propFile = temporaryFolder.newFile("kafka.properties");
    try (Writer writer = new OutputStreamWriter(
        new FileOutputStream(propFile), StandardCharsets.UTF_8)) {
      writer.write("security.protocol=SASL_PLAINTEXT\n");
      writer.write("max.request.size=33554432\n");
    }
    listener.setDBConfig(propFile.getAbsolutePath());
    Properties fileProps = sender.buildProducerProperties();
    assertEquals("SASL_PLAINTEXT", fileProps.getProperty("security.protocol"));
    assertEquals("33554432", fileProps.getProperty("max.request.size"));

    // Mongo-style db|user|pass string should be safely ignored
    listener.setDBConfig("eventlog|tron|password|2");
    Properties mongoStyleProps = sender.buildProducerProperties();
    assertEquals(KafkaSenderImpl.DEFAULT_MAX_REQUEST_SIZE,
        mongoStyleProps.getProperty("max.request.size"));
    assertFalse(mongoStyleProps.containsKey("security.protocol"));

    // Non-existent .properties file path should not crash and keeps default max.request.size
    listener.setDBConfig(new File(temporaryFolder.getRoot(), "missing.properties").getAbsolutePath());
    Properties missingFileProps = sender.buildProducerProperties();
    assertEquals(KafkaSenderImpl.DEFAULT_MAX_REQUEST_SIZE,
        missingFileProps.getProperty("max.request.size"));
    assertFalse(missingFileProps.containsKey("security.protocol"));
  }

  @Test
  public void testCloseAndReinitWorksCleanly() throws Exception {
    listener.setTopic(EventTopic.TRANSFER_TRACKER_TRIGGER.getType(), "transfer.topic");
    listener.start();
    listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":1}");
    waitForSentCount(1);
    assertEquals(1, mockProducer.history().size());

    listener.stop();
    assertTrue(mockProducer.closed());

    MockProducer<String, String> secondProducer =
        new MockProducer<>(true, new StringSerializer(), new StringSerializer());
    mockProducer = secondProducer;
    KafkaSenderImpl.getInstance().setProducerFactory(props -> secondProducer);
    listener.start();
    listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":2}");
    assertEquals(1, secondProducer.history().size());
    assertEquals("transfer.topic", secondProducer.history().get(0).topic());
  }

  @Test
  public void testSyncCustomTriggersThrowOnBrokerFailureTimeoutOrUninitializedProducer()
      throws Exception {
    // 1. Uninitialized producer fails fast on configured sync topic
    listener.setTopic(EventTopic.TRANSFER_TRACKER_TRIGGER.getType(), "transfer.topic");
    assertThrows(IllegalStateException.class,
        () -> listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":1}"));

    // 2. Broker failure throws RuntimeException synchronously
    MockProducer<String, String> manualProducer =
        new MockProducer<>(false, new StringSerializer(), new StringSerializer());
    KafkaSenderImpl.getInstance().setProducerFactory(props -> manualProducer);
    listener.setTopic(EventTopic.TRC20TRACKER_TRIGGER.getType(), "balance.topic");
    listener.start();

    CompletableFuture<RuntimeException> asyncFail = CompletableFuture.supplyAsync(() ->
        assertThrows(RuntimeException.class,
            () -> listener.handleTRC20Event(
                "{\"triggerName\":\"trc20TrackerTrigger\",\"id\":2}")));
    long deadline = System.currentTimeMillis() + 5000L;
    while (manualProducer.history().isEmpty() && System.currentTimeMillis() < deadline) {
      Thread.sleep(10L);
    }
    assertTrue(manualProducer.errorNext(new RuntimeException("broker unavailable")));
    RuntimeException brokerEx = asyncFail.get();
    assertTrue(brokerEx.getCause() instanceof ExecutionException);

    // 3. Timeout throws RuntimeException synchronously
    listener.stop();
    MockProducer<String, String> stalledProducer =
        new MockProducer<>(false, new StringSerializer(), new StringSerializer());
    KafkaSenderImpl.getInstance().setProducerFactory(props -> stalledProducer);
    listener.setDBConfig("send.timeout.ms=100");
    listener.start();

    RuntimeException timeoutEx = assertThrows(RuntimeException.class,
        () -> listener.handleTransferEvent("{\"triggerName\":\"transferTracker\",\"id\":3}"));
    assertTrue(timeoutEx.getCause() instanceof TimeoutException);
  }

  private void waitForSentCount(int expectedCount) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 5000L;
    while (mockProducer.history().size() < expectedCount && System.currentTimeMillis() < deadline) {
      Thread.sleep(20L);
    }
    assertEquals(expectedCount, mockProducer.history().size());
  }
}
