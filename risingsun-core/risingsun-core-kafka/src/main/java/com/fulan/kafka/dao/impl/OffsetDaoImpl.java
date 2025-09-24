package com.fulan.kafka.dao.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.dao.IOffsetDao;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import scala.Serializable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 9:53
 * @Description:
 * @Version: 1.0
 */
public class OffsetDaoImpl extends BaseHBaseDaoImpl implements IOffsetDao {
    private static Logger logger = LoggerFactory.getLogger(OffsetDaoImpl.class);
    private static final String OFFSET_DETAIL_TABLE = Constants.OFFSET_DETAIL_TABLE;
    private static final String ERROR_OFFSET_TABLE = Constants.ERROR_OFFSET_TABLE;
    private static final String OFFSET_INFO_TABLE = Constants.OFFSET_INFO_TABLE;

    @Override
    public void deleteOffsetDetailInfo(String rowKey) {
        HbaseOperation.deleteRow(OFFSET_DETAIL_TABLE, rowKey);
    }

    @Override
    public void saveOffsetDetailInfo(String rowkey, Map<String, String> offsetMap) {
        HbaseOperation.putOne(OFFSET_DETAIL_TABLE, Constants.HBASE_TABLES_FAMILY, rowkey, offsetMap, 3);
    }

    @Override
    public void saveErrorOffsetToHBase(String rowKey,Map<String,String> dataMap) {
        HbaseOperation.putOne(ERROR_OFFSET_TABLE, Constants.HBASE_TABLES_FAMILY, rowKey, dataMap, 3);

    }

    @Override
    public void saveOffsetInfo(String rowKey,Map<String,String> dataMap) {
        HbaseOperation.putOne(OFFSET_INFO_TABLE, Constants.HBASE_TABLES_FAMILY, rowKey, dataMap, 3);
    }

    @Override
    public void deleteOffsetInfo(String rowKey) {
        HbaseOperation.deleteRow(OFFSET_INFO_TABLE,rowKey);
    }

    @Override
    public void batchSaveOffsetDetailInfo(List<Put> putList){
        HbaseOperation.batchPut(putList,OFFSET_DETAIL_TABLE,3);
    }

    @Override
    public void batchDeleteOffsetDetailInfo(List<String> rowKeyList){
        if(rowKeyList == null){
            return;
        }
        List<Delete> deleteList = new ArrayList<>();
        rowKeyList.forEach(rowKey->{
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            deleteList.add(delete);
            }
        );
        HbaseOperation.batchDelete(OFFSET_DETAIL_TABLE,deleteList,3);
    }

    @Override
    public Map<String, String> resultMap(String tableName, String rowKey) {
        return HbaseOperation.getRowMap(tableName,rowKey);
    }

	public static String getOffsetDetailTable() {
		return OFFSET_DETAIL_TABLE;
	}

	public static String getErrorOffsetTable() {
		return ERROR_OFFSET_TABLE;
	}

	public static String getOffsetInfoTable() {
		return OFFSET_INFO_TABLE;
	}
    
    
}
