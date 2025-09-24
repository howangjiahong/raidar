package com.fulan.data.batch.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.constants.KafkaSystemConfig;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import java.time.Duration;
import java.util.*;

/**
 * @Date 2018/9/3
 * @Time 16:25
 * @Description 从Kafka获取缺失数据
 */
public class GetJsonByLostOffset extends AbstractService {

    // 1.通过接收到的配置信息创建KafkaConsumer实例
    private Properties kafkaParams = new Properties();

    @Override
    protected void before() {
        logger.debug("before");
        String records = properties.getProperty(Constants.MAX_POLL_RECORDS,"50");
        PrintLogUtil.println("=========>>>>>> max.poll.records:" + records);
        String kafkaBrokers = KafkaSystemConfig.getInstance().getKafkaBrokers();
        kafkaParams.put("bootstrap.servers", kafkaBrokers);
        // 指定Consumer所属的ConsumerGroup
        kafkaParams.put("group.id", "ZHLP_GetJsonByLostOffset");
        // 设置手动提交Offset,由于只是获取部分数据所以不需要自动提交Offset
        kafkaParams.put("enable.auto.commit", "false");
        // 设置键值对<K,V>反序列化器,使用String对象反序列化器
        kafkaParams.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        kafkaParams.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        kafkaParams.put("max.poll.records", records);//每次拉取最大记录数
    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
        for (SQLEntity sqlEntity : sqlList) {
            PrintLogUtil.println("sql:" + sqlEntity.getSql());
            Dataset<Row> df = sqlContext.sql(sqlEntity.getSql());
            df.javaRDD().foreachPartition(rowIterator -> action(rowIterator));
        }
    }
    /***
     * @Author Yunxuan.Fan
     * @Description //将异常offset的数据从kafka拉取并投递
     * @Date 14:16 2020/11/17
     * @Param [rowIterator]
     * @return java.util.Iterator<java.lang.String>
     **/
    private void action(Iterator<Row> rowIterator) {
        ISendKafkaService sendKafkaService = new SendKafkaServiceImpl();
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(kafkaParams);
        try {
            while (rowIterator.hasNext()) {
                Row row = rowIterator.next();
                String key = row.getAs("key");
                String topic = row.getAs("topic");
                if (StringUtils.isEmpty(key)) {
                    continue;
                }
                boolean isSuccess = getJsonByLostOffsetAndSendKafka(sendKafkaService,consumer,key, topic);
                if(isSuccess){
                    HbaseOperation.deleteRow(Constants.DEST_PARTION+"OFFSET_INFO",key);
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }finally {
            if (consumer != null) {
                consumer.close();
            }
        }
    }
    /***
     * @Author Yunxuan.Fan
     * @Description //从kafka拉取异常未消费数据进行投递
     * @Date 15:05 2020/11/17
     * @Param [sendKafkaService, consumer, key, topic]
     * @return boolean
     **/
    public boolean getJsonByLostOffsetAndSendKafka(ISendKafkaService sendKafkaService,KafkaConsumer<String, String> consumer,String key, String topic) {
        List<SendKafkaSubInfo> sendKafkaSubInfoList = new ArrayList<>();
        int count = 100;
        try {
            String[] ranges = key.split("\\|");
            Long beginOffset = Long.parseLong(ranges[0]);
            Long endOffset = Long.parseLong(ranges[1]);
            int partition = Integer.parseInt(ranges[2]);
            String fromTopic = ranges[3];

            TopicPartition topicPartition = new TopicPartition(fromTopic, partition);
            consumer.assign(Arrays.asList(topicPartition));
            consumer.seek(topicPartition, beginOffset);
            Offsetforeach:
            for (; beginOffset < endOffset; beginOffset+=50) {
                logger.debug("开始拉取kafka数据：" + "<topic:" + topic + ",partition:" + partition + ",start:" + beginOffset + ",rows:" + endOffset + ">");
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.count() == 0) {
                    continue;
                }
                for (ConsumerRecord record : records) {
                    long currentOffset = record.offset();
                    if(currentOffset>endOffset){
                        break Offsetforeach;
                    }
                    SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
                    key = key + Constants.ROWKEY_DEMILITER + currentOffset;
                    sendKafkaSubInfo.setRowkey(key);
                    String json = record.value().toString();
                    sendKafkaSubInfo.setJson(json);
                    sendKafkaSubInfo.setType("getJsonByLostOffset");
                    sendKafkaSubInfo.setTarTopic(topic);
                    sendKafkaSubInfoList.add(sendKafkaSubInfo);
                }
                /**
                 * 判定数据达到阈值进行发送
                 */
                if(sendKafkaSubInfoList.size() % count == 0){
                    sendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                    sendKafkaSubInfoList.clear();
                }
            }
            /**
             * 最终剩余数据投递
             */
            if(sendKafkaSubInfoList.size()>0){
                sendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                sendKafkaSubInfoList.clear();
            }
        } catch (Exception e) {
            e.printStackTrace();
            return false;
        }
        return true;
    }


    @Override
    protected void after() {

    }
}
