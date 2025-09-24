package com.fulan.hbase.dao;

import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.filter.FilterList;

import com.fulan.hbase.dao.impl.DaoCompareOp;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 底层的数据库操作 增-删-改-查
 * yhp
 */
public interface IBaseDao extends Serializable{
	/**
	 * 根据主键查询数据返回一个MAP
	 * @param tableName hbase表名
	 * @param rowKey 待查询数据的主键
	 * @return 查询结果
	 * wz
	 */
	Map<String, String> getRowMapByRowkey(String tableName,String rowKey);
	/**
     * 保存数据
     * @param tableName
     * @param rowKey
     * @param map
     * @param compareColumnName
     * @return
     */
    public  boolean checkAndInsert(String tableName,String rowKey,Map<String, String> map,String compareColumnName);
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
	public boolean checkAndInsert(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
								  String compareColumnName,Long ttl);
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
			String compareColumnName, String compareColumnValue, CompareOperator compareOperator);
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
	boolean checkAndUpdate(String tableName, String rowKey, String familyName,Map<String,String> valueMap,
			String compareColumnName, String compareColumnValue,CompareOperator compareOperator,Long ttl);
	/**
	 * 删除1条hbase数据
	 * @param tableName hbase表名
	 * @param rowKey 待保存数据的主键
	 * @param familyName hbase表的列族
	 * @param valueMap 带保存数据的字段集合
	 * @param compareColumnName 比较字段名
	 * @param compareColumnValue 比较字段值
	 * @param compareOperator 比较符
	 * @return 删除结果 true-->删除成功
	 * wz
	 */
	boolean checkAndDelete(String tableName, String familyName, String rowKey
			, Set<String> columnSet, String compareColumnName, String compareColumnValue, CompareOperator compareOperator);
	/**
	 * 判断一条是否数据是否在habse中存在
	 * @param tableName hbase表名
	 * @param rowkey 判断是否存在的hbase数据的主键
	 * @return 判断结果 true-->该数据在hbase库中存在 false-->不存在
	 * wz
	 */
	boolean isExists(String tableName, String rowkey);

	public boolean checkAndDeleteOne(String tableName, String family, String rowkey,String name,String value, CompareOperator equal);

	public boolean checkAndDeleteOneByLong(String tableName, String family, String rowkey, Long value, String name, CompareOperator equal);

	public Map<String, String> getRowMap(String tableName, String rowKey);

	public  void deleteRow(String tableName, String rowKey);

	public void putOne(String tableName, String familyName, String rowKey, Map<String, String> map, int size);
	public void putOne(String tableName, String rowKey, Map<String, String> map);

	public List<Map<String, String>>  scanDataByFilter(String tableName, String rowkey, int size, FilterList list);

	public boolean checkAndUpdate(String tableName, String rowKey, String gatherColumn, long checkValue, long longValue);
	
	public boolean batchPut(List<Put> dataMapList, String tableName);
	
	public void batchDelete(List<Delete> deleteList, String tableName);
	
	public Put addColumn(Put put,String columnName,String columnValue);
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
	public boolean checkAndUpdate(String tableName, String familyName, String rowKey, Map<String, String> valueMap,
								  String compareColumnName, String compareColumnValue, DaoCompareOp daoCompareOp,Long ttl);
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
	public long singleIncreament(String tableName, String rowKey, String columnFamily, String column, long amount,int retryTimes);
	public boolean checkAndDelete(String tableName,String rowKey,String compareColumnName,String compareColumnValue,CompareOperator compareOperator);
	public boolean checkAndPut4Update(String tableName, String rowKey, Map<String, String> map,
            String compareColumnName, String compareValue,CompareOperator operator);
	public boolean checkAndPut4Insert(String tableName, String rowKey, Map<String, String> map,
            String compareColumnName);
	public Result getRow(String tableName,String rowkey);
	public Map<String,String> transResult2Map(String tableName,Result row);
	/**
	 * 此方法用于查询删除操作的还在HBASE中没有被清除的数据
	 * 主要用于对外供数
	 * @param tableName
	 * @param rowkey
	 * @return
	 */
	public Result scanDataWithSetRawIsTrue(String tableName, String rowkey);
	/**
	 * 从HBASE的某一列中删除一个字段
	 * @param tableName
	 * @param rowkey
	 * @param columnFamilyName
	 * @param colName
	 * @return
	 */
	public boolean deleteColumn(String tableName,String rowkey,String columnFamilyName,String colName);
	public boolean checkAndPutByLong(String tableName,String rowKey, Map<String, String> map,
            String compareColumnName, long compareColumnValue, CompareOperator operator);
	public Map<String,String> getColumnValue(String tableName,String rowKey,String[] colNames);
    public String getColumnValue(String tableName,String rowKey,String colName);
}
