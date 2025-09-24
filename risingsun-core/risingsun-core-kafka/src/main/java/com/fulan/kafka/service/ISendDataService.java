package com.fulan.kafka.service;

import java.io.Serializable;
import java.util.Map;

public interface ISendDataService extends Serializable{
    /**
     * 记录下发数据信息
     * 本方法不实现判断这个数据需要下发到哪些TOPIC，只是单纯的记录这个数据需要下发
     * @param hbaseTableName 待下发的数据表名
     * @param rowkey 待下发的主键
     */
    public void recordDataToDownstreamSystem(String hbaseTableName,String rowkey);
    /**
     * 发生数据到下游对应的TOPIC
     * @param threadName
     */
    public void sendDataToDownstreamSystem(String threadName);
}
