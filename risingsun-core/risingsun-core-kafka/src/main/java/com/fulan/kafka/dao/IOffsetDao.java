package com.fulan.kafka.dao;


import org.apache.hadoop.hbase.client.Put;

import com.fulan.hbase.dao.IBaseDao;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 9:52
 * @Description:
 * @Version: 1.0
 */
public interface IOffsetDao extends Serializable{

    void deleteOffsetDetailInfo(String rowkey);

    void saveOffsetDetailInfo(String rowkey, Map<String, String> offsetMap);

    void saveErrorOffsetToHBase(String rowKey,Map<String,String> dataMap);

    void saveOffsetInfo(String rowKey,Map<String,String> dataMap);

    void deleteOffsetInfo(String rowKey);

    void batchSaveOffsetDetailInfo(List<Put> putList);

    void batchDeleteOffsetDetailInfo(List<String> rowKeyList);

    Map<String,String> resultMap(String tableName,String rowKey);
}
