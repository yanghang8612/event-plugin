package org.tron.eventplugin;

import java.util.Objects;
import org.pf4j.Extension;
import org.tron.common.logsfilter.IPluginEventListener;

@Extension
public class KafkaEventListener implements IPluginEventListener {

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
    if (containsTopic(data, EventTopic.TRC20TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleTrc20TriggerSync(data);
    }
  }

  @Override
  public void handleFreezeBalanceEvent(Object data) {
    if (containsTopic(data, EventTopic.FREEZE_TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleFreezeTriggerSync(data);
    }
  }

  @Override
  public void handleStakeBalanceEvent(Object data) {
    if (containsTopic(data, EventTopic.STAKE_TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleStakeTriggerSync(data);
    }
  }

  @Override
  public void handleShieldedTRC20Event(Object data) {
    if (containsTopic(data, EventTopic.SHIELDED_TRC20TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleShieldedTrc20TriggerSync(data);
    } else if (containsTopic(data, EventTopic.SHIELDED_TRC20SOLIDITYTRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleShieldedTrc20SolidityTriggerSync(data);
    }
  }

  @Override
  public void handleTransferEvent(Object data) {
    if (containsTopic(data, EventTopic.TRANSFER_TRACKER_TRIGGER, EventTopic.TRANSFER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleTransferTriggerSync(data);
    }
  }

  @Override
  public void handleMultiAuthTrigger(Object data) {
    if (containsTopic(data, EventTopic.MULTIAUTH_TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleMultiAuthTriggerSync(data);
    }
  }

  @Override
  public void handleJustLendTrackerTrigger(Object data) {
    if (containsTopic(data, EventTopic.JUSTLEND_TRACKER_TRIGGER)) {
      KafkaSenderImpl.getInstance().handleJustLendTrackerTriggerSync(data);
    }
  }

  private void offer(Object data) {
    if (Objects.nonNull(data)) {
      KafkaSenderImpl.getInstance().getTriggerQueue().offer(data);
    }
  }

  private boolean containsTopic(Object data, EventTopic... eventTopics) {
    if (Objects.isNull(data)) {
      return false;
    }
    String triggerData = String.valueOf(data);
    for (EventTopic eventTopic : eventTopics) {
      if (triggerData.contains(eventTopic.getName())) {
        return true;
      }
    }
    return false;
  }
}
