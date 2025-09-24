package com.fulan.data.batch.common;

import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import org.apache.hadoop.hbase.CompareOperator;

import java.io.Serializable;
import java.util.Map;

public class MonitorDao extends BaseHBaseDaoImpl implements Serializable {

    public void putOne(String rowKey, String tableName, Map<String,String> dataMap){
        super.putOne(tableName, Constants.HBASE_TABLES_FAMILY, rowKey, dataMap, 3);
    }

    public boolean checkAndUpdate(String tableName, String rowKey, Map<String, String> valueMap, String compareColumnName, String compareColumnValue, CompareOperator compareOperator){
        return super.checkAndUpdate(tableName,rowKey,  valueMap, compareColumnName, compareColumnValue,compareOperator);
    }

    public boolean checkAndInsert(String tableName,String rowkey,Map<String,String> dataMap,String compareColumnName){
        return super.checkAndInsert(tableName,rowkey,dataMap,compareColumnName);
    }
}
