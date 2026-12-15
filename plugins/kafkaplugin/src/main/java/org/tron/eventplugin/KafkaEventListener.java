package org.tron.eventplugin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Objects;
import org.pf4j.Extension;
import org.tron.common.logsfilter.IPluginEventListener;

@Extension
public class KafkaEventListener implements IPluginEventListener {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @Override
  public void setServerAddress(String address) {
    if (Objects.isNull(address) || address.isEmpty()) {
      return;
    }
    KafkaSenderImpl.getInstance().setServerAddress(address);
  }

  @Override
  public void setTopic(int eventType, String topic) {
    KafkaSenderImpl.getInstance().setTopic(eventType, topic);
  }

  @Override
  public void setDBConfig(String dbConfig) {
    KafkaSenderImpl.getInstance().setDBConfig(dbConfig);
  }

  @Override
  public void start() {
    // KafkaSenderImpl should never init until server address is set.
    KafkaSenderImpl.getInstance().init();
  }

  @Override
  public void stop() {
    KafkaSenderImpl.getInstance().close();
  }

  @Override
  public void handleBlockEvent(Object data) {
    offer(data);
  }

  @Override
  public void handleTransactionTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleContractLogTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleContractEventTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleSolidityTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleSolidityLogTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleSolidityEventTrigger(Object data) {
    offer(data);
  }

  @Override
  public int getPendingSize() {
    return KafkaSenderImpl.getInstance().getTriggerQueue().size();
  }

  @Override
  public String getEventFilterList() {
    return null;
  }

  @Override
  public void handleBlockContractLogTrigger(Object data) {
    offer(data);
  }

  @Override
  public void handleTRC20Event(Object data) {
    requireNonBlankPayload(data, EventTopic.TRC20TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleTrc20TriggerSync(data);
  }

  @Override
  public void handleFreezeBalanceEvent(Object data) {
    requireNonBlankPayload(data, EventTopic.FREEZE_TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleFreezeTriggerSync(data);
  }

  @Override
  public void handleStakeBalanceEvent(Object data) {
    requireNonBlankPayload(data, EventTopic.STAKE_TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleStakeTriggerSync(data);
  }

  @Override
  public void handleShieldedTRC20Event(Object data) {
    String triggerName = extractTriggerName(data);
    if (EventTopic.SHIELDED_TRC20TRACKER_TRIGGER.getName().equals(triggerName)) {
      KafkaSenderImpl.getInstance().handleShieldedTrc20TriggerSync(data);
    } else if (EventTopic.SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER.getName().equals(triggerName)) {
      KafkaSenderImpl.getInstance().handleShieldedTrc20SolidityTriggerSync(data);
    } else {
      throw new IllegalArgumentException(
          "Unsupported shieldedTRC20 triggerName: '" + triggerName + "'");
    }
  }

  @Override
  public void handleTransferEvent(Object data) {
    requireNonBlankPayload(data, EventTopic.TRANSFER_TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleTransferTriggerSync(data);
  }

  @Override
  public void handleMultiAuthTrigger(Object data) {
    requireNonBlankPayload(data, EventTopic.MULTIAUTH_TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleMultiAuthTriggerSync(data);
  }

  @Override
  public void handleJustLendTrackerTrigger(Object data) {
    requireNonBlankPayload(data, EventTopic.JUSTLEND_TRACKER_TRIGGER.getName());
    KafkaSenderImpl.getInstance().handleJustLendTrackerTriggerSync(data);
  }

  private void offer(Object data) {
    if (Objects.nonNull(data)) {
      KafkaSenderImpl.getInstance().getTriggerQueue().offer(data);
    }
  }

  private static String requireNonBlankPayload(Object data, String expectedEvent) {
    if (Objects.isNull(data)) {
      throw new IllegalArgumentException("Event payload is null for " + expectedEvent);
    }
    String triggerData = String.valueOf(data);
    if (triggerData.trim().isEmpty()) {
      throw new IllegalArgumentException("Event payload is blank for " + expectedEvent);
    }
    return triggerData;
  }

  private static String extractTriggerName(Object data) {
    String triggerData = requireNonBlankPayload(data, "shieldedTRC20");
    try {
      JsonNode root = OBJECT_MAPPER.readTree(triggerData);
      if (root == null || !root.isObject()) {
        throw new IllegalArgumentException("Expected JSON object payload for shieldedTRC20");
      }
      JsonNode triggerNameNode = root.get("triggerName");
      if (triggerNameNode == null || triggerNameNode.isNull()) {
        throw new IllegalArgumentException("Missing triggerName field in shieldedTRC20 payload");
      }
      return triggerNameNode.asText();
    } catch (IOException e) {
      throw new IllegalArgumentException("Failed to parse shieldedTRC20 JSON payload", e);
    }
  }
}
