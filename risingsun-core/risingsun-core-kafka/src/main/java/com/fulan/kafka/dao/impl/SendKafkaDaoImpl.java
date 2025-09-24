package com.fulan.kafka.dao.impl;

import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.dao.ISendKafkaDao;

import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 21:22
 * @Description:
 * @Version: 1.0
 */
public class SendKafkaDaoImpl implements ISendKafkaDao {

    @Override
    public void sendKafkaException(String tablename, String faimaly, String rowKey, Map<String, String> map) {
        HbaseOperation.putOne(tablename,faimaly,rowKey,map,3);
    }
}
