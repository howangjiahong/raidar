package com.fulan.kafka.dao;

import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 21:20
 * @Description:
 * @Version: 1.0
 */
public interface ISendKafkaDao {
    void sendKafkaException(String tablename, String fimaly, String rowKey, Map<String,String> map);
}
