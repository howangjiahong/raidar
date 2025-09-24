package com.fulan.kafka.util;

import com.fulan.kafka.constants.ConsumerPartitionConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * @Author Yunxuan.Fan
 * @Description //kafka  get the partition info of the topic
 * @Date 14:06 2020/8/26
 * @Param
 * @return
 **/
public class KafkaOffsetTool {
	private static KafkaOffsetTool instance;

	private KafkaOffsetTool() {
	}

	public static synchronized KafkaOffsetTool getInstance() {
		if (instance == null) {
			instance = new KafkaOffsetTool();
		}
		return instance;
	}
    /**
     * @Author Yunxuan.Fan
     * @Description //Get the latest offset of kakfa
     * @Date 14:39 2020/8/26
     * @Param [brokerList, topic, groupId]
     * @return java.util.Map<org.apache.kafka.common.TopicPartition,java.lang.Long>
     **/
	public Map<TopicPartition, Long> getLastOffset(String brokerList, String topic, String groupId) {
		Map<TopicPartition, Long> topicPartitionLastOffsetMap = new HashMap<TopicPartition, Long>();
		// 1.通过接收到的配置信息创建KafkaConsumer实例
		Properties props = new Properties();
		props.put("bootstrap.servers",brokerList);
		// 指定Consumer所属的ConsumerGroup
		props.put("group.id", groupId);
		// 设置手动提交Offset,由于只是获取部分数据所以不需要自动提交Offset
		props.put("enable.auto.commit", "false");
		// 设置键值对<K,V>反序列化器,使用String对象反序列化器
		props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		// 2.定义KafkaConsumer实例,采用try{}catch{}finally{}的方式获取资源
		KafkaConsumer<String, String> kafkaConsumer = null;
		try {
			// 3.创建KafkaConsumer实例
			kafkaConsumer = new KafkaConsumer<>(props);
			// 4.通过KafkaConsumer实例获取指定Topic对应的Partition信息
			List<PartitionInfo> partitionInfos = kafkaConsumer.partitionsFor(topic);
			Map<String,String> partitionMap = ConsumerPartitionConfig.getInstance().getPartitionMap(topic);
			Set<String> partitonSet = null;
			if(partitionMap != null){
				partitonSet = partitionMap.keySet();
			}
			// 5.遍历返回的指定Topic的所有Partition信息
			for (PartitionInfo partitionInfo : partitionInfos) {
				String partitionId = Integer.toString(partitionInfo.partition());
				if(partitonSet != null && partitonSet.contains(partitionId) == false){
					continue;
				}
				// 若当前Partition是指定的Partition,则保存此Partition的Replication并将其Leader返回
				TopicPartition topicPartition = new TopicPartition(partitionInfo.topic(), partitionInfo.partition());
				List<TopicPartition> topicPartitionList = new ArrayList<>();
				topicPartitionList.add(topicPartition);
				kafkaConsumer.assign(topicPartitionList);
				kafkaConsumer.seekToEnd(topicPartitionList);
				long lastOffset = kafkaConsumer.position(topicPartition);
				topicPartitionLastOffsetMap.put(topicPartition,lastOffset);
			}
		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			if (kafkaConsumer != null) kafkaConsumer.close();
		}
		return topicPartitionLastOffsetMap;
	}
    /**
     * @Author Yunxuan.Fan
     * @Description //Get the earliest offset of kakfa
     * @Date 14:41 2020/8/26
     * @Param [brokerList, topic, groupId]
     * @return java.util.Map<org.apache.kafka.common.TopicPartition,java.lang.Long>
     **/
	public Map<TopicPartition, Long> getEarliestOffset(String brokerList, String topic, String groupId) {
		Map<TopicPartition, Long> topicPartitionLastOffsetMap = new HashMap<TopicPartition, Long>();
		// 1.通过接收到的配置信息创建KafkaConsumer实例
		Properties props = new Properties();
		props.put("bootstrap.servers",brokerList);
		// 指定Consumer所属的ConsumerGroup
		props.put("group.id", groupId);
		// 设置手动提交Offset,由于只是获取部分数据所以不需要自动提交Offset
		props.put("enable.auto.commit", "false");
		// 设置键值对<K,V>反序列化器,使用String对象反序列化器
		props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		// 2.定义KafkaConsumer实例,采用try{}catch{}finally{}的方式获取资源
		KafkaConsumer<String, String> kafkaConsumer = null;
		try {
			// 3.创建KafkaConsumer实例
			kafkaConsumer = new KafkaConsumer<>(props);
			// 4.通过KafkaConsumer实例获取指定Topic对应的Partition信息
			List<PartitionInfo> partitionInfos = kafkaConsumer.partitionsFor(topic);
			// 5.遍历返回的指定Topic的所有Partition信息
			for (PartitionInfo partitionInfo : partitionInfos) {
				// 若当前Partition是指定的Partition,则保存此Partition的Replication并将其Leader返回
				TopicPartition topicPartition = new TopicPartition(partitionInfo.topic(), partitionInfo.partition());
				List<TopicPartition> topicPartitionList = new ArrayList<>();
				topicPartitionList.add(topicPartition);
				kafkaConsumer.assign(topicPartitionList);
				kafkaConsumer.seekToBeginning(topicPartitionList);
				long earlistOffset = kafkaConsumer.position(topicPartition);
				topicPartitionLastOffsetMap.put(topicPartition,earlistOffset);
			}
		} catch (Exception e) {
			e.printStackTrace();
		} finally {
			if (kafkaConsumer != null) kafkaConsumer.close();
		}
		return topicPartitionLastOffsetMap;
	}
}
