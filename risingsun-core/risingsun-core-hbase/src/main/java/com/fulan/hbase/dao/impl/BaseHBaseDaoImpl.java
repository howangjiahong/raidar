package com.fulan.hbase.dao.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;

import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.filter.FilterList;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 基于HBASE的查询操作
 * @author yhp
 *
 */
public class BaseHBaseDaoImpl implements IBaseDao {
	public static final String ROW_KEY_NAME="rowkey";
	/**
	 * 根据主键查询数据返回一个MAP
	 * @param tableName hbase表名
	 * @param rowKey 待查询数据的主键
	 * @return 查询结果
	 * wz
	 */
	@Override
	public Map<String, String> getRowMapByRowkey(String tableName,String rowKey){
		return HbaseOperation.getRowMap(tableName, rowKey);
	}
	/**
     * 保存数据
     * @param tableName
     * @param rowKey
     * @param map
     * @param compareColumnName
     * @return
     */
    public  boolean checkAndInsert(String tableName,String rowKey,Map<String, String> map,String compareColumnName){
    	return HbaseOperation.checkAndInsert(tableName, Constants.HBASE_TABLES_FAMILY,rowKey, map,compareColumnName, 1,null);
    }
    
	/**
	 * 插入一条数据至hbase 用于在库不存在该条数据场景
	 * @param tableName hbase表名
	 * @param rowKey 待保存数据的主键
	 * @param familyName hbase表的列族
	 * @param valueMap 带保存数据的字段集合
	 * @param ttl 数据的有效时间
	 * @return 保存结果 true-->保存成功
	 * wz
	 */
	@Override
	public boolean checkAndInsert(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
								  String compareColumnName,Long ttl) {
		return HbaseOperation.checkAndInsert(tableName,familyName,rowKey,valueMap,compareColumnName,3,ttl);
	}
	/**
	 * 修改数据
	 * @param tableName
	 * @param rowKey
	 * @param valueMap
	 * @param compareColumnName
	 * @param compareColumnValue
	 * @param compareOperator
	 * @return
	 */
	public boolean checkAndUpdate(String tableName,String rowKey, Map<String, String> valueMap,
			String compareColumnName, String compareColumnValue, CompareOperator compareOperator){
		return this.checkAndUpdate(tableName,Constants.HBASE_TABLES_FAMILY,rowKey, valueMap,
                compareColumnName,compareColumnValue, compareOperator,null);
	}
	/**
	 * 修改一条数据至hbase 用于在库存在该条数据场景
	 * @param tableName hbase表名
	 * @param rowKey 待保存数据的主键
	 * @param familyName hbase表的列族
	 * @param valueMap 带保存数据的字段集合
	 * @param compareColumnName 比较字段名
	 * @param compareColumnValue 比较字段值
	 * @param compareOperator 比较符
	 * @param ttl 数据的有效时间
	 * @return 保存结果 true-->保存成功
	 * wz
	 */
	@Override
	public boolean checkAndUpdate(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
                                  String compareColumnName, String compareColumnValue, CompareOperator compareOperator, Long ttl) {
		//System.out.println("FK------------"+tableName);
		return HbaseOperation.checkAndPut(tableName,familyName,rowKey, valueMap, compareColumnName,
				compareColumnValue,compareOperator,1,ttl);
	}
	
	/**
	 * 删除数据
	 * @param tableName
	 * @param rowKey
	 * @param compareColumnName
	 * @param compareColumnValue
	 * @param compareOperator
	 * @return
	 */
	public boolean checkAndDelete(String tableName,String rowKey,String compareColumnName,String compareColumnValue,CompareOperator compareOperator){
		return HbaseOperation.checkAndDelete(tableName,Constants.HBASE_TABLES_FAMILY, rowKey,null, compareColumnName,compareColumnValue,compareOperator,1);
	}
	/**
	 * 删除1条hbase数据
	 * @param tableName hbase表名
	 * @param rowKey 待保存数据的主键
	 * @param familyName hbase表的列族
	 * @param columnSet 删除字段集合
	 * @param compareColumnName 比较字段名
	 * @param compareColumnValue 比较字段值
	 * @param compareOperator 比较符
	 * @return 删除结果 true-->删除成功
	 * wz
	 */
	@Override
	public boolean checkAndDelete(String tableName, String familyName,String rowKey, Set<String> columnSet,
								  String compareColumnName, String compareColumnValue, CompareOperator compareOperator) {
		return HbaseOperation.checkAndDelete(tableName,familyName, rowKey,columnSet, compareColumnName,
				compareColumnValue,compareOperator,3);
	}
	/**
	 * 判断一条是否数据是否在habse中存在
	 * @param tableName hbase表名
	 * @param rowkey 判断是否存在的hbase数据的主键
	 * @return 判断结果 true-->该数据在hbase库中存在 false-->不存在
	 * wz
	 */
	@Override
	public boolean isExists(String tableName, String rowkey) {
		return HbaseOperation.isExists(tableName,rowkey,3);
	}


	@Override
	public boolean checkAndDeleteOne(String tableName, String family, String rowkey, String name, String value, CompareOperator equal) {
		return HbaseOperation.checkAndDelete(tableName,family,rowkey,null,name,value,equal,1);
	}

	@Override
	public boolean checkAndDeleteOneByLong(String tableName, String family, String rowkey, Long value, String name, CompareOperator equal) {
		return HbaseOperation.checkAndDeleteByLong(tableName,family,rowkey,name,value,equal,1);
	}
	@Override
	public Map<String, String> getRowMap(String tableName, String rowKey)
			throws RuntimeException {
		Result row = HbaseOperation.getRow(tableName,rowKey,1);
		if(null != row){
			return 	HbaseOperation.transResult2Map(tableName,row);
		}
		return null;
	}
	public Map<String,String> transResult2Map(String tableName,Result row){
		return 	HbaseOperation.transResult2Map(tableName,row);
	}
	public Result getRow(String tableName,String rowkey){
		return HbaseOperation.getRow(tableName,rowkey,1);
	}
	@Override
	public  void deleteRow(String tableName, String rowKey){
		HbaseOperation.deleteRow(tableName,rowKey);
	}
	
	public void putOne(String tableName, String rowKey, Map<String, String> map){
		this.putOne(tableName, Constants.HBASE_TABLES_FAMILY, rowKey, map, 1);
	}
	@Override
	public void putOne(String tableName, String familyName, String rowKey, Map<String, String> map, int size){
		 HbaseOperation.putOne(tableName,familyName,rowKey,map,size);

	}
	@Override
	public List<Map<String, String>> scanDataByFilter(String tableName, String priRowkey, int size, FilterList list) {
		List<Map<String, String>> resultMap = new ArrayList<>();
		List<Result> results = HbaseOperation.scanDataByFilter(tableName, priRowkey, 3, list);
		if (results!=null&&results.size()>0) {
			results.forEach(result -> {
				Map<String, String> map = HbaseOperation.transResult2Map(tableName,result);
				map.put(ROW_KEY_NAME, new String(result.getRow()));
				resultMap.add(map);
			});
		}
		return resultMap;
	}

	@Override
	public boolean checkAndUpdate(String tableName, String rowKey, String gatherColumn, long checkValue, long longValue) {
		Map<String,Long> data= new HashMap<>();
		data.put(gatherColumn,longValue);
		return HbaseOperation.checkAndIncreament(tableName, Constants.HBASE_TABLES_FAMILY,
				rowKey, data , gatherColumn, checkValue , CompareOperator.EQUAL,1,null);
	}
	public boolean batchPut(List<Put> dataMapList, String tableName){
		return  HbaseOperation.batchPut(dataMapList,tableName,3);
	}
	public void batchDelete(List<Delete> deleteList, String tableName){
		 HbaseOperation.batchDelete(tableName,deleteList,3);
	}
	public Put addColumn(Put put,String columnName,String columnValue){
		return  HbaseOperation.addColumn(put, Constants.HBASE_TABLES_FAMILY,columnName,columnValue);
	}
	
	/**
	 * 修改一条数据至hbase 用于在库存在该条数据场景
	 * @param tableName hbase表名
	 * @param rowKey 待保存数据的主键
	 * @param familyName hbase表的列族
	 * @param valueMap 带保存数据的字段集合
	 * @param compareColumnName 比较字段名
	 * @param compareColumnValue 比较字段值
	 * @param daoCompareOp 比较符
	 * @param ttl 数据的有效时间
	 * @return 保存结果 true-->保存成功
	 * wz
	 */
	@Override
	public boolean checkAndUpdate(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
								  String compareColumnName, String compareColumnValue, DaoCompareOp daoCompareOp,Long ttl) {
		return HbaseOperation.checkAndPut(tableName,familyName,rowKey, valueMap, compareColumnName,
				compareColumnValue,daoCompareOp.getValue(),3,ttl);
	}
	/**
	 * 计数器(amount为正数则计数器加，为负数则计数器减，为0则获取当前计数器的值)
	 * @param tableName
	 * @param rowKey
	 * @param columnFamily
	 * @param column
	 * @param amount
	 * @param retryTimes
	 * @return
	 */
	public long singleIncreament(String tableName, String rowKey, String columnFamily, String column, long amount,int retryTimes) {
		return HbaseOperation.singleIncreament(tableName, rowKey, columnFamily, column, amount, retryTimes);
	}
	/**
	 * 修改操作
	 * @param tableName
	 * @param rowKey
	 * @param map
	 * @param compareColumnName
	 * @param compareValue
	 * @param operator
	 * @return
	 */
	public boolean checkAndPut4Update(String tableName, String rowKey, Map<String, String> map,
            String compareColumnName, String compareValue,CompareOperator operator){
		return HbaseOperation.checkAndPut4Update(tableName, Constants.HBASE_TABLES_FAMILY, rowKey, map, compareValue, compareColumnName, operator);
	}
	
	public boolean checkAndPut4Insert(String tableName, String rowKey, Map<String, String> map,
	            String compareColumnName){
	    return HbaseOperation.checkAndPut4Insert(tableName, Constants.HBASE_TABLES_FAMILY, rowKey, map, compareColumnName);
	}
	/**
	 * 此方法用于查询删除操作的还在HBASE中没有被清除的数据
	 * 主要用于对外供数
	 * @param tableName
	 * @param rowkey
	 * @return
	 */
	public Result scanDataWithSetRawIsTrue(String tableName, String rowkey){
		return HbaseOperation.scanDataWithSetRawIsTrue(tableName, rowkey, 1);
	}
	public boolean deleteColumn(String tableName,String rowkey,String columnFamilyName,String colName) {
		return HbaseOperation.deleteColumn(tableName, rowkey, columnFamilyName, colName);
	}
	/**
	 * 修改数据 ，比较字段为long类型的数据
	 * @param tableName
	 * @param rowKey
	 * @param map
	 * @param compareColumnName
	 * @param compareColumnValue
	 * @param operator
	 * @return
	 */
	public boolean checkAndPutByLong(String tableName,String rowKey, Map<String, String> map,
            String compareColumnName, long compareColumnValue, CompareOperator operator) {
		return HbaseOperation.checkAndPutByLong(tableName, Constants.HBASE_TABLES_FAMILY, rowKey, map, compareColumnName, compareColumnValue, operator, 1, null);
	}
	
    public Map<String,String> getColumnValue(String tableName,String rowKey,String[] colNames){
    	return HbaseOperation.getColumnValue(tableName, rowKey, colNames, 1);
    }
    public String getColumnValue(String tableName,String rowKey,String colName){
    	return HbaseOperation.getColumnValue(tableName, rowKey, colName, 1);
    }

}
