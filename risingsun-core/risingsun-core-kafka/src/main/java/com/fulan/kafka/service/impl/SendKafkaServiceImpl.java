package com.fulan.kafka.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.kafka.dao.ISendKafkaDao;
import com.fulan.kafka.dao.impl.SendKafkaDaoImpl;
import com.fulan.kafka.producer.KafkaDriver;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 20:57
 * @Description:
 * @Version: 1.0
 */
public class SendKafkaServiceImpl implements ISendKafkaService {
    private static final String EXCEPTION_TABLENAME= Constants.SEND_KAFKA_EXCEPTION;
    private ISendKafkaDao sendKafkaDao = new SendKafkaDaoImpl();

    @Override
    public boolean sendKafka(Producer<String, String> producer, SendKafkaSubInfo subInfo) {
        try
        {
            ProducerRecord<String, String> record = new ProducerRecord<>(subInfo.getTarTopic(),subInfo.getRowkey(),subInfo.getJson());
            producer.send(record, new Callback() {
                @Override
                public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                    if(e!=null||recordMetadata==null||recordMetadata.offset()<=0){
                        /**
                         * 存储异常表
                         */
                        saveException(subInfo.getTarTopic(),subInfo.getRowkey(),subInfo.getJson(),subInfo);
                        subInfo.setSendResult(false);
                    }
                }
            });
            return subInfo.isSendResult();
        }
        catch(Exception ex){
            saveException(subInfo.getTarTopic(),subInfo.getPartitionKey(),  subInfo.getJson(),subInfo);
            return false;
        }
    }

    @Override
    public void batchSendKafka(List<SendKafkaSubInfo> sendInfoList) {
        if(sendInfoList.isEmpty()){
            return;
        }
        Producer<String, String> producer =null;
        try{
            producer = KafkaDriver.getKafkaProducer();
            for(SendKafkaSubInfo subInfo:sendInfoList){
                String topic = subInfo.getTarTopic();
                String key=subInfo.getRowkey();
                String json=subInfo.getJson();
                try
                {
                    ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
                    producer.send(record, new Callback() {
                        @Override
                        public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                            if(e!=null||recordMetadata==null||recordMetadata.offset()<=0){
                                /**
                                 * 存储异常表
                                 */
                                saveException(topic,key,json,subInfo);
                                subInfo.setSendResult(false);
                            }
                        }
                    });
                }
                catch(Exception ex){
                    saveException(topic,key,json,subInfo);
                }
            }
        }
        catch(Exception ex){
            throw ex;
        }
        finally{
            KafkaDriver.closeKafkaProducer(producer);
        }
    }

    @Override
    public void saveException(String topic, String key, String json, SendKafkaSubInfo subInfo){
        Map<String, String> map = new HashMap<String, String>();
        map.put("tableName", subInfo.getTableName());
        map.put("sysCode", subInfo.getSysCode());
        map.put("type", subInfo.getType());
        map.put("topic", topic);
        map.put("createTm", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
        map.put("json", json);
        map.put("exceptionInfo",subInfo.getExceptionInfo());
        sendKafkaDao.sendKafkaException(EXCEPTION_TABLENAME,Constants.HBASE_TABLES_FAMILY,key,map);
    }
}
