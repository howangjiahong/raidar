package com.fulan.kafka.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.spark.streaming.kafka010.OffsetRange;

import java.util.List;

public interface IOffsetService {

	void deleteOffsetDetailInfo(String topic,String partition,String offset);

	void saveOffsetDetailInfo(String topic,String partition,String offset);

	void saveOffsetInfo(OffsetRange offsetRange);

	void deleteOffsetInfo(OffsetRange offsetRange);

	void batchSaveOffsetDetailInfo(List<ConsumerRecord<String,String>> consumerRecordList);

	void batchDeleteOffsetDetailInfo(List<String> rowKeyList);
}
