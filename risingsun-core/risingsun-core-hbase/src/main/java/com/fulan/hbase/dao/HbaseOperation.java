package com.fulan.hbase.dao;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.hbase.exception.HbaseException;
import com.fulan.hbase.util.ConnectionUtil;
import com.fulan.hbase.util.HbasebytesUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.google.common.collect.Maps;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.CompareFilter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hbase.thirdparty.io.netty.handler.timeout.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class HbaseOperation implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(HbaseOperation.class);
    private static volatile HBaseConnection conn;
    private static final int NUMBER_OF_RETRIES = 3; //保存hbase失败时,如果保存次数小于该值,重新保存,否则抛出异常
    private static final String COMMON_DAO_1016 = "COMMON-DAO-1016"; //访问hbase权限不足异常的异常类型
    private static final String COMMON_1001 = "COMMON-1001"; //hbase表不存在异常的异常类型
    private static final String COMMON_DAO_1003 = "COMMON-DAO-1003"; //保存失败异常的异常类型
    private static final String COMMON_1000 = "COMMON-DAO-1000"; //保存未知失败异常的异常类型
    /**
     * @Author Yunxuan.Fan
     * @Description //Get HBase connection
     * @Date 17:51 2020/8/25
     * @Param []
     * @return org.apache.hadoop.hbase.client.Connection
     **/
    public static Connection getconnection() {
        if(conn == null || conn.isClosed()){
            conn = ConnectionUtil.getConnection();
        }
        return conn;
    }

    public static void deleteRow(String tableName, String rowKey) {
        Table table = null;
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            table.delete(delete);
            PrintLogUtil.println("delete----'" + tableName + "','" + rowKey + "'");
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
        } catch (Exception e) {
            throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, rowKey, BusinessException.getErrorMessage(e)},e);
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

    /**
     * 从hbase中删除1条数据
     *
     * @param tableName          hbase表名
     * @param familyName         hbase表的列族名
     * @param rowKey             待删除hbase数据的主键
     * @param compareColumnName  删除数据的比较字段名字
     * @param compareColumnValue 删除数据时的比较字段值
     * @param operator           删除数据的比较符 大于等于
     * @param retryNum           重试次数
     * @return 保存结果 true -->保存成功
     * wz
     */
    public static boolean checkAndDelete(String tableName, String familyName, String rowKey, Set<String> columnSet,
                                         String compareColumnName, String compareColumnValue, CompareOperator operator, int retryNum) {
        boolean checkAndDelete;
        Table table = null;
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            if(columnSet != null){
                columnSet.forEach(column->{
                    delete.addColumn(Bytes.toBytes(familyName),Bytes.toBytes(column));
                });
            };
            checkAndDelete = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareColumnValue)).thenDelete(delete);
            if(checkAndDelete==false&&isExists(tableName, rowKey, 1)==false){
            	checkAndDelete=true;
            }
            PrintLogUtil.printLog("checkAndDelete============='" + tableName + "','" + rowKey + "' " + ",compareCol:" + compareColumnName + ",value:" + compareColumnValue + ":result=" + checkAndDelete);
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
        } catch (Exception e) {
            if (retryNum <= NUMBER_OF_RETRIES) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e1) {
                    logger.error(e1.getMessage(), e1);
                }
                return checkAndDelete(tableName, familyName, rowKey,columnSet, compareColumnValue, compareColumnName, operator, ++retryNum);
            } else {
                throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, compareColumnName, compareColumnValue, BusinessException.getErrorMessage(e)},e);
            }
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return checkAndDelete;

    }

    /**
     * 从hbase中删除1条数据
     *
     * @param tableName          hbase表名
     * @param familyName         hbase表的列族名
     * @param rowKey             待删除hbase数据的主键
     * @param compareColumnName  删除数据的比较字段名字
     * @param compareColumnValue 删除数据时的比较字段值
     * @param operator           删除数据的比较符 大于等于
     * @param retryNum           重试次数
     * @return 保存结果 true -->保存成功
     * wz
     */
    public static boolean checkAndDeleteByLong(String tableName, String familyName, String rowKey,
                                               String compareColumnName, Long compareColumnValue, CompareOperator operator, int retryNum) {
        boolean checkAndDelete;
        Table table = null;
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            checkAndDelete = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareColumnValue)).thenDelete(delete);
            PrintLogUtil.printLog("checkAndDelete============='" + tableName + "','" + rowKey + "' " + ",compareCol:" + compareColumnName + ",value:" + compareColumnValue + ":result=" + checkAndDelete);
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
        } catch (Exception e) {
            if (retryNum <= NUMBER_OF_RETRIES) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e1) {
                    logger.error(e1.getMessage(), e1);
                }
                return checkAndDeleteByLong(tableName, familyName, rowKey, compareColumnName,compareColumnValue, operator, ++retryNum);
            } else {
                throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, compareColumnName, Long.toString(compareColumnValue), BusinessException.getErrorMessage(e)},e);
            }
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return false;

    }

    /**
     * 保存1条数据到hbase
     *
     * @param tableName          hbase表名
     * @param familyName         hbase的列族名
     * @param rowKey             待保存hbase数据的主键
     * @param map                待保存hbase数据的字段集合
     * @param compareColumnName  待保存hbase数据的比较字段名字
     * @param compareColumnValue 待保存hbase数据的比较字段对应的值
     * @param operator           比较字段的比较符 大于或等于
     * @param retryNum           保存hbase失败后的重试次数
     * @return 保存结果 true -->保存成功
     */
    public static boolean checkAndPut(String tableName, String familyName, String rowKey, Map<String, String> map,
                                      String compareColumnName, String compareColumnValue, CompareOperator operator, int retryNum, Long ttl) {
        if(retryNum>NUMBER_OF_RETRIES){
            return false;
        }
        Table table = null;
        boolean checkAndPut;
        //PrintLogUtil.println_monitor("DAO", "checkAndPut-1-0", tableName+":"+rowKey+":"+"compareCol="+compareColumnName+":value="+compareColumnValue+":requestValue="+map.get(compareColumnName));
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));
            if (ttl != null) {
                put.setTTL(ttl);
            }
            for (String colName : map.keySet()) {
                String colVal = map.get(colName);
                if (StringUtils.isBlank(colVal)) {
                    colVal = Constants.EMPTY_STR;
                }
                //禁止在底层方法对 业务字段 执行 大小写转换,去空格 操作  wz
                addColumn(put, familyName, colName, colVal);
            }
            RowMutations mutations = new RowMutations(Bytes.toBytes(rowKey));
            mutations.add(put);

            checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareColumnValue)).thenMutate(mutations);//..thenPut(put);
            //PrintLogUtil.println_monitor("DAO", "checkAndPut-1-1", tableName+":"+rowKey+":"+"compareCol="+compareColumnName+":value="+compareColumnValue+":requestValue="+map.get(compareColumnName)+":result:"+checkAndPut);
            if(checkAndPut==false){
                checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifNotExists().thenMutate(mutations);//..thenPut(put);
            }
            PrintLogUtil_V2.println_monitor("DAO", "checkAndPut-1-2", ":result="+checkAndPut+" "+tableName+":"+rowKey+" :"+"compareCol="+compareColumnName+" :value="+compareColumnValue+" :operator="+operator.toString()+" :requestValue="+map.get(compareColumnName));
            if(checkAndPut==false){
                Map<String,String> testMap=getRowMap(tableName, rowKey);
                if(testMap==null||testMap.isEmpty()){
                	PrintLogUtil_V2.println_monitor("DAO", "checkAndPut-1-3-dbNotExist", ":result="+checkAndPut+" "+tableName+":"+rowKey+" :"+"compareCol="+compareColumnName+" :value="+compareColumnValue+" :operator="+operator.toString()+" :requestValue="+map.get(compareColumnName));
                    return false;
                }
                else{
                	PrintLogUtil_V2.println_monitor("DAO", "checkAndPut-1-4-ScnChange", ":result="+checkAndPut+" "+tableName+":"+rowKey+" :"+"compareCol="+compareColumnName+" :value="+compareColumnValue+" :requestValue="+map.get(compareColumnName)+" :indbValue="+testMap.get(compareColumnName));
                    if(compareColumnValue.compareTo(testMap.get(compareColumnName))<0){
                        return false;
                    }
                    return checkAndPut(tableName, familyName, rowKey, map, compareColumnName,compareColumnValue, operator, ++retryNum, ttl);
                }
            }
            // 新增
            PrintLogUtil.println("checkAndPut-tableName:"+tableName+",rowKey:"+rowKey+",map:"+map);
            return  checkAndPut;
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            PrintLogUtil.println(BusinessException.getErrorMessage(e));
            if (retryNum <= NUMBER_OF_RETRIES) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e1) {
                    logger.error(e1.getMessage(), e1);
                }
                return checkAndPut(tableName, familyName, rowKey, map, compareColumnName,compareColumnValue, operator, ++retryNum, ttl);
            } else {
                throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, map.toString(), compareColumnName, compareColumnValue, BusinessException.getErrorMessage(e)},e);
            }
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

//----------------------------------
    public static boolean checkAndPutByLong(String tableName, String familyName, String rowKey, Map<String, String> map,
            String compareColumnName, long compareColumnValue, CompareOperator operator, int retryNum, Long ttl) 
    {
    	if(retryNum>NUMBER_OF_RETRIES){
    		return false;
    	}
    	Table table = null;
    	boolean checkAndPut;
    	PrintLogUtil.printLog("checkAndPut============='" + tableName + "','" + rowKey + "' " + ",compareCol:" + compareColumnName + ",value:" + compareColumnValue);
    	try {
    		table = getconnection().getTable(TableName.valueOf(tableName));
    		Put put = new Put(Bytes.toBytes(rowKey));
    		if (ttl != null) {
    			put.setTTL(ttl);
    		}
    		for (String colName : map.keySet()) {
    			String colVal = map.get(colName);
    			if (StringUtils.isBlank(colVal)) {
    				colVal = Constants.EMPTY_STR;
    			}
    			//禁止在底层方法对 业务字段 执行 大小写转换,去空格 操作  wz
    			addColumn(put, familyName, colName, colVal);
    		}
    		RowMutations mutations = new RowMutations(Bytes.toBytes(rowKey));
    		mutations.add(put);

    		checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareColumnValue)).thenMutate(mutations);//..thenPut(put);
    		
    		PrintLogUtil.printLog("checkAndPut============='" + tableName + "','" + rowKey + "' " + ",compareCol:" + compareColumnName + ",value:" + compareColumnValue + ":result=" + checkAndPut);


    		return  checkAndPut;
    	} catch (AccessDeniedException ex) {
    		throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
    	} catch (TableNotFoundException e) {
    		throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
    		//表找不到异常不用重试,直接返回这批失败
    	} catch (Exception e) {
    		PrintLogUtil.println(BusinessException.getErrorMessage(e));
    		if (retryNum <= NUMBER_OF_RETRIES) {
    			try {
    				Thread.sleep(500);
    			} catch (InterruptedException e1) {
    				logger.error(e1.getMessage(), e1);
    			}
    			return checkAndPutByLong(tableName, familyName, rowKey, map, compareColumnName,compareColumnValue, operator, ++retryNum, ttl);
    		} else {
    			throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, map.toString(), compareColumnName, String.valueOf(compareColumnValue), BusinessException.getErrorMessage(e)},e);
    		}
    	} finally {
    		if (table != null) {
    			try {
    				table.close();
    			} catch (Exception e) {
    				logger.error("Close table failed", e);
    			}
    		}
    	}
    }


//----------------------------------
    public static boolean checkAndIncreament(String tableName, String familyName, String rowKey, Map<String, Long> map,
                                             String compareColumnName, Long compareColumnValue, CompareOperator operator, int retryNum, Long ttl) {
        Table table = null;
        boolean checkAndPut;
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));
            if (ttl != null) {
                put.setTTL(ttl);
            }
            for (String colName : map.keySet()) {
                long colVal = map.get(colName);
                addColumn(put, familyName, colName, colVal);
            }
            checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareColumnValue)).thenPut(put);
            PrintLogUtil.printLog("checkAndPut============='" + tableName + "','" + rowKey + "' " + ",compareCol:" + compareColumnName + ",value:" + compareColumnValue + ":result=" + checkAndPut);
            return  checkAndPut;
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (retryNum <= NUMBER_OF_RETRIES) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e1) {
                    logger.error(e1.getMessage(), e1);
                }
                return checkAndIncreament(tableName, familyName, rowKey, map, compareColumnName, compareColumnValue, operator, ++retryNum, ttl);
            } else {
                throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, map.toString(), compareColumnName, compareColumnValue.toString(), BusinessException.getErrorMessage(e)},e);
            }
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //Save a piece of data directly to HBase
     * @Date 17:46 2020/8/25
     * @Param [tableName, familyName, rowKey, map, size]
     * @return void
     **/
    public static void putOne(String tableName, String familyName, String rowKey, Map<String, String> map, int size) {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));
            for (String colName : map.keySet()){
                addColumn(put, familyName, colName, map.get(colName));
            }
            table.put(put);
            logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                    + map.toString() + " Put successfully.");
//            PrintLogUtil.println("putOne:"+"'"+tableName+"'"+","+"'"+rowKey+"'"+",size="+size);
            //新增
            PrintLogUtil.println("putOne:"+"'"+tableName+"'"+","+"'"+rowKey+"'"+",map="+map+"size="+size);
        }
        catch(AccessDeniedException e){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(e)},e);
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= 3){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1002", new String[]{tableName,familyName,rowKey,map.toString(),BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }

            putOne(tableName, familyName, rowKey, map, ++size);
            logger.error("HbaseService get error", e);
            throw new HbaseException(e);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

    /**
     * 新建1条数据到hbase
     *
     * @param tableName          hbase表名
     * @param familyName         hbase的列族名
     * @param rowKey             待保存hbase数据的主键
     * @param map                待保存hbase数据的字段集合
     * @param compareColumnName  待保存hbase数据的比较字段名字
     * @param retryNum           保存hbase失败后的重试次数
     * @return 保存结果 true -->保存成功
     */
    public static boolean checkAndInsert(String tableName, String familyName, String rowKey, Map<String, String> map,
                                         String compareColumnName, int retryNum, Long ttl) {
       
    	Table table = null;
        boolean checkAndInsert;
        try {
            table = getconnection().getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));
            if (ttl != null) {
                put.setTTL(ttl);
            }
            for (String colName : map.keySet()) {
                String colVal = map.get(colName);
                if (StringUtils.isBlank(colVal)) {
                    colVal = Constants.EMPTY_STR;
                }
                // 禁止在底层方法对 业务字段 执行 大小写转换,去空格 操作  wz
                addColumn(put, familyName, colName, colVal);
            }
            checkAndInsert = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifNotExists().thenPut(put);
            PrintLogUtil_V2.println_monitor("DAO", "checkAndInsert", tableName + ":" + rowKey + ":" + ":compareCol=" + compareColumnName+":requestValue="+map.get(compareColumnName)+":result:"+checkAndInsert);
            // 新增
            PrintLogUtil.println("checkAndInsert-tableName:"+tableName+",rowKey:"+rowKey+",map:"+map);
            return  checkAndInsert;
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (retryNum <= NUMBER_OF_RETRIES) {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e1) {
                    logger.error(e1.getMessage(), e1);
                }
                return checkAndInsert(tableName, familyName, rowKey, map,compareColumnName, ++retryNum, ttl);
            } else {
                throw new BusinessException(COMMON_DAO_1003, new String[]{tableName, familyName, rowKey, map.toString(), compareColumnName, BusinessException.getErrorMessage(e)},e);
            }
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }


    public static Put addColumn(Put put, String familyName, String column, String value) {
        if (StringUtils.isNotEmpty(column)) {
            if (column.equals(Constants.ROW_LOCK_LONG)) {
                Long tempValueLong = StringUtil.stringToLong(value);
                put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(tempValueLong));
            }
            else if(column.contains(Constants.SUMMARY_DEMILITER)){
                if(column.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_NAME_END)){
                    put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(value != null ? value.toString() : ""));
                }
                else if(column.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_VALUE_END)){
                    put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(value != null ? value.toString() : ""));
                }
                else{
                    Long tempValueLong = StringUtil.stringToLong(value);
                    put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(tempValueLong));
                }
            }
            else if(column.equals(Constants.FALLBACK_SIGN_COLNAME)){
            	 Long tempValueLong = StringUtil.stringToLong(value);
                 put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(tempValueLong));
            }
            else if(column.startsWith(Constants.OPERTYPE_LOCK_PRI)){
            	Long tempValueLong = StringUtil.stringToLong(value);
                put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(tempValueLong));
            }
            else {
                put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(value != null ? value.toString() : ""));
            }
        }
        return put;
    }

    public static Put addColumn(Put put, String familyName, String column, Long value) {
        if (StringUtils.isNotEmpty(column)) {
            put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column), Bytes.toBytes(value != null ? value : 0));
        }
        return put;
    }

    /**
     * 判断1条数据是否在habse中存在
     *
     * @param tableName hbase表名
     * @param rowkey    数据的主键
     * @param retryNum  失败重试次数
     * @return 判断结果 true-->存在 false-->不存在
     * wz
     */
    public static boolean isExists(String tableName, String rowkey, int retryNum) {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Get get = new Get(Bytes.toBytes(rowkey));
            return table.exists(get);
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }catch (Exception e) {
            if (retryNum >= 3){
                //throw new HbaseException(e);
                throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return isExists(tableName, rowkey, ++retryNum);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

    public static Map<String, String> getRowMap(String tableName,String rowKey)
            throws RuntimeException {
        Result row = getRow(tableName,rowKey,3);
        if(null != row){
            Map<String, String> map=transResult2Map(tableName,row);

            return 	map;
        }
        return null;
    }
    /**
     * 查询多个字段的值
     * @param tableName
     * @param rowKey
     * @param colNames
     * @param size
     * @return
     */
    public static Map<String,String> getColumnValue(String tableName,String rowKey,String[] colNames,int size){
   	 	Connection connection = null;
        Table table = null;
        Result result = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Get get = new Get(Bytes.toBytes(rowKey));
            /**
             * 不使用缓存
             */
            get.setCacheBlocks(false);
            for(String colName:colNames){
            	get.addColumn(Bytes.toBytes(Constants.HBASE_TABLES_FAMILY), Bytes.toBytes(colName));
            }
            
            result = table.get(get);
            Map<String,String> resultMap=transResult2Map(tableName,result);
            return resultMap;
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES) {
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1006", new String[]{tableName, rowKey, BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return getColumnValue(tableName, rowKey, colNames,++size);
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
   }
    /**
     * 查询单个字段的值
     * @param tableName
     * @param rowKey
     * @param colName
     * @param size
     * @return
     */
    public static String getColumnValue(String tableName,String rowKey,String colName,int size){
    	 Connection connection = null;
         Table table = null;
         Result result = null;
         try {
             connection = getconnection();
             table = connection.getTable(TableName.valueOf(tableName));
             Get get = new Get(Bytes.toBytes(rowKey));
             get.addColumn(Bytes.toBytes(Constants.HBASE_TABLES_FAMILY), Bytes.toBytes(colName));
             result = table.get(get);
             Map<String,String> resultMap=transResult2Map(tableName,result);
             if(resultMap==null||resultMap.isEmpty()){
            	 return "";
             }
             String colValue=resultMap.get(colName);
             if(colValue==null){
            	 colValue="";
             }
             return colValue;
         } catch (AccessDeniedException ex) {
             throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
         } catch (TableNotFoundException e) {
             throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
             //表找不到异常不用重试,直接返回这批失败
         } catch (Exception e) {
             if (size >= NUMBER_OF_RETRIES) {
                 //throw new HbaseException(e);
                 throw new BusinessException("COMMON-DAO-1006", new String[]{tableName, rowKey, BusinessException.getErrorMessage(e)},e);
             }
             try {
                 Thread.sleep(500);
             } catch (InterruptedException e1) {
                 logger.error(e1.getMessage(), e1);
             }
             return getColumnValue(tableName, rowKey, colName,++size);
         } finally {
             if (table != null) {
                 try {
                     table.close();
                 } catch (Exception e) {
                     logger.error("Close table failed", e);
                 }
             }
         }
    }
    public static Result getRow(String tableName, String rowKey, int size) {
        Connection connection = null;
        Table table = null;
        Result result = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Get get = new Get(Bytes.toBytes(rowKey));
            result = table.get(get);
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowKey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES) {
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1006", new String[]{tableName, rowKey, BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return getRow(tableName, rowKey, ++size);
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return result;
    }

    public static Map<String, String> transResult2Map(String tableName,Result result){
        Map<String, String> map = Maps.newLinkedHashMap();
        for (Cell cell : result.rawCells()) {
            if (Bytes.toString(CellUtil.cloneQualifier(cell)).equals(Constants.ROW_LOCK_LONG)) {
                long rowlock = HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), String.valueOf(rowlock));
            } else {
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), Bytes.toString(CellUtil.cloneValue(cell)));
            }
        }
        for (Cell cell : result.rawCells()) {
            String colName=Bytes.toString(CellUtil.cloneQualifier(cell));
            colName=colName.toLowerCase();
            boolean islong=false;
            //是否除以10000
            boolean isdivision = true;
            if(tableName.toLowerCase().contains("_dws_")){
                if(colName.endsWith(Constants.WITH_NUM)){
                    islong=true;
                }
            }
            if(tableName.toLowerCase().contains("claim_dws_approved_clm_cashsum")){
                if(colName.equals("sumpaid")){
                    islong=true;
                }
            }
            if(tableName.toLowerCase().contains("claim_dwd_rp_clm_cashsum")){
                if(colName.equals("sumclaim")){
                    islong=false;
                    isdivision = false;
                }
            }
            if(tableName.toLowerCase().contains("claim_dws_user_rp_waiting_num")){
                if(colName.equals("checknum")){
                    islong=true;
                }
            }
            if(tableName.toLowerCase().contains("exception")){
            	if(colName.equals("ct_num")){
                    islong=true;
                }
            }
            if(tableName.toLowerCase().contains("claim_dws_cc_duty_area")
                    ||tableName.toLowerCase().contains("claim_dws_cc_sign_area")){
                islong=false;
                isdivision = false;
            }
            /**
             * 将汇总标记设置为long类型，进行数据转换
             */
            boolean isSign=false;
            if(tableName.toLowerCase().contains("_dwd_")){
                if(colName.contains(Constants.SUMMARY_DEMILITER)){
                    isSign=true;
                    if(colName.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_NAME_END)){
                        isSign=false;
                    }
                    if(colName.endsWith(Constants.SUMMARY_DEMILITER + Constants.SUMMARY_VALUE_END)){
                        isSign=false;
                    }
                }
            }
            if(colName.equals(Constants.FALLBACK_SIGN_COLNAME)
            		||colName.startsWith(Constants.OPERTYPE_LOCK_PRI)){
            	isSign=true;
            }
            if(isSign){
                long value = HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                BigDecimal resultValue = new BigDecimal(value).divide(new BigDecimal(1));
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)),resultValue.stripTrailingZeros().toPlainString());
            }
            if(islong==true){
                long value = HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                BigDecimal resultValue = new BigDecimal(value);
                if(isdivision){
                    resultValue = resultValue.divide(new BigDecimal(10000));
                }
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)),resultValue.stripTrailingZeros().toPlainString());
            }

        }
        return map;
    }
    @Deprecated
    public static Map<String, String> transResult2Map_old(Result result) {
        Map<String, String> map = Maps.newLinkedHashMap();
        for (Cell cell : result.rawCells()) {
            if (Bytes.toString(CellUtil.cloneQualifier(cell)).equals(Constants.ROW_LOCK_LONG)) {
                long rowlock = HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), String.valueOf(rowlock));
            } else if (Bytes.toString(CellUtil.cloneQualifier(cell)).endsWith(Constants.WITH_NUM)){
                long rowlock = HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), String.valueOf(rowlock));
            } else {
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), Bytes.toString(CellUtil.cloneValue(cell)));
            }
        }
        return map;
    }

    public static String columnValueIncreament(String tableName, String rowkey, String columnName, Long value) {
        Connection connection = null;
        Table table = null;
        String resultValue = "";
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Increment increment = new Increment(Bytes.toBytes(rowkey));
            increment.addColumn(Bytes.toBytes(Constants.HBASE_TABLES_FAMILY), Bytes.toBytes(columnName), value);

            Result result = table.increment(increment);
            resultValue = transResult2Map(tableName,result).get(columnName);
            PrintLogUtil.printLog("columnValueIncreament============='" + tableName + "','" + rowkey + "' ,increamentCol:" + "signature_premium" + ":value=" + value);
        } catch (AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowkey, BusinessException.getErrorMessage(ex)},ex);
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            throw new BusinessException(COMMON_1000, new String[]{tableName, BusinessException.getErrorMessage(e)},e);
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }
        return resultValue;
    }


    public static boolean batchPut(List<Put> puts, String tableName, int size) throws HbaseException {

        Connection connection = null;
        Table table = null;
        try {
            if(puts == null){
                return false;
            }
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            table.put(puts);
            //PrintLogUtil.println(tableName+":batch put:" + puts.toString() + " Put successfully.");
            //logger.debug("batch put:" + puts.toString() + " Put successfully.");
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)},ex);
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch(Exception e){
            if (size >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1001", new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
            }
            return batchPut(puts, tableName, ++size);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return true;
    }

    public static void batchDelete(String tableName, List<Delete> list, int size) {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            table.delete(list);
            //PrintLogUtil.println("---------->>>>"+tableName+":batch delete:"+ " delete successfully.");
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)},ex);
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName},e);
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e) {
            if (size >= 3){
                throw new BusinessException("COMMON-DAO-1009", new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            batchDelete(tableName, list, ++size);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
    }

    public static List<Result> scanDate_Limit_1(String tableName){
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = new ArrayList<Result>();
        try{
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Scan scan = new Scan();
            scan.setStartRow(("000000|").getBytes());
            scan.setStopRow(("fffff8|").getBytes());
            scan.setCaching(1000);
            scan.setLimit(1);
            rScanner = table.getScanner(scan);
            int i = 0;
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                resultList.add(r);
            }
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)},ex);
        }
        catch (TableNotFoundException e)
        {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e)
        {
            e.printStackTrace();
        }
        finally {
            if (rScanner != null) {
                // Close the scanner object.
                rScanner.close();
            }
            if (table != null) {
                try {
                    // Close the HTable object.
                    table.close();
//					connection.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }

        return resultList;
    }
    /**
     * 根据filter来
     * @param tableName
     * @param rowkey
     * @param size
     * @param list
     * @return
     * @throws RuntimeException
     */
    public static List<Result> scanDataByFilter(String tableName, String rowkey, int size, FilterList list) {
        logger.debug("Entering testScanData.");
        Connection connection = null;
        Table table = null;
        // Instantiate a ResultScanner object.
        ResultScanner rScanner = null;

        List<Result> resultList = null;
        try
        {
            connection = getconnection();
            // Create the Configuration instance.
            table = connection.getTable(TableName.valueOf(tableName));
            // Instantiate a Get object.
            Scan scan = new Scan();
            scan.setStartRow((rowkey+"|").getBytes());
            if(list != null && list.getFilters()!= null && !list.getFilters().isEmpty()) {
                scan.setFilter(list);
            }
            char lastChar = rowkey.charAt(rowkey.length()-1);
            lastChar++;
            String nextKey = rowkey.substring(0,rowkey.length()-1)+lastChar+"|";
            scan.setStopRow(nextKey.getBytes());
            // 根据主键匹配数据
//			Filter filter = new RowFilter(CompareOp.EQUAL, new RegexStringComparator(rowkey));
//			scan.setFilter(filter);
            // Set the cache size.
            scan.setCaching(1000);
            // Submit a scan request.
            rScanner = table.getScanner(scan);

            // query results.
            resultList = new ArrayList<Result>();
            int i = 0;
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                if(++i > 500){//最多100条
                    throw new BusinessException("COMMON-DAO-1010", new String[]{tableName,rowkey,"scan超过500条,数据量为:"+String.valueOf(i)});
                }
                resultList.add(r);
            }
            if(!resultList.isEmpty()) {
                logger.debug("Scan data successfully.");
            }
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)},ex);
        }
        catch (TableNotFoundException e)
        {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e)
        {
            if (size >= NUMBER_OF_RETRIES){
                if(e instanceof TimeoutException){
                    throw new BusinessException("COMMON-DAO-1014",new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)},e);
                }
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return scanDataByFilter(tableName, rowkey, ++size,list);
        }
        finally {
            if (rScanner != null) {
                // Close the scanner object.
                rScanner.close();
            }
            if (table != null) {
                try {
                    // Close the HTable object.
                    table.close();
//					connection.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }

        return resultList;
    }

    /**
     * 计数器(amount为正数则计数器加，为负数则计数器减，为0则获取当前计数器的值)
     *
     * @throws HbaseException
     */
    public static long singleIncreament(String tableName, String rowKey, String columnFamily, String column, long amount,int retryTimes) {
        Connection connection = null;
        Table table = null;
        long increment = 0;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            // 进行已经存在的计数器的增加
            increment = table.incrementColumnValue(Bytes.toBytes(rowKey), Bytes.toBytes(columnFamily),
                    Bytes.toBytes(column), amount);
            PrintLogUtil_V2.println_monitor("DAO", "singleIncreament", tableName + "','" + rowKey + "' ,increamentCol:" + column +" :amount="+amount+ ":value=" + increment);
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,ex.getMessage()},ex);
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName},e);
            //表找不到异常不用重试,直接返回这批失败
        } catch (IOException e) {
            logger.error("incrementColumnValue data failed ", e);
            if (retryTimes >= 3) {
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,columnFamily,rowKey,column,amount+"",BusinessException.getErrorMessage(e)},e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                throw new HbaseException(e);
            }
            return singleIncreament(tableName, rowKey, columnFamily, column, amount, ++retryTimes);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
//					connection.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }
        return increment;
    }


    /**
     * 判断表是否存在
     * @param tableName 表名
     * @return
     */
    public static boolean tableIsExists(String tableName){
        Connection connection = null;
        try {
            connection = getconnection();
            boolean flg=connection.getAdmin().tableExists(TableName.valueOf(tableName));
            return flg;
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,BusinessException.getErrorMessage(ex)});
        }
        catch (Exception e) {
            throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,BusinessException.getErrorMessage(e)});
        }
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:24 2020/8/17
     * @Param [tableName, familyName, rowKey, map, compareValue, compareColumnName, cc]
     * @return boolean
     **/
    public static boolean checkAndPut4Update(String tableName, String familyName, String rowKey, Map<String, String> map,
                                             String compareValue, String compareColumnName, CompareOperator operator){
        return checkAndPut4Update(tableName, familyName, rowKey, map, compareValue, compareColumnName, operator, 1);
    }

    private static boolean checkAndPut4Update(String tableName, String familyName, String rowKey,
                                              Map<String, String> map, String compareValue, String compareColumnName, CompareOperator operator, int retryNum) {

        Connection connection = null;
        Table table = null;
        boolean checkAndPut = false;
        try {

            connection = getconnection();

            table = connection.getTable(TableName.valueOf(tableName));

            Put put = new Put(Bytes.toBytes(rowKey));

            for (String column : map.keySet()) {
                String colVal = map.get(column);
                if(StringHelper.isBlank(colVal)){
                    colVal = Constants.EMPTY_STR;
                }
                addColumn(put, familyName, column.toLowerCase(), colVal.trim());
            }
            if (operator != null){
                checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifMatches(operator, Bytes.toBytes(compareValue)).thenPut(put);
                //checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName), Bytes.toBytes(compareColumnName), cc, compareValue==null?null:Bytes.toBytes(compareValue), put);
                PrintLogUtil.printLog("checkAndPut4Update============='"+tableName+"','"+rowKey+"' "+",compareCol:"+compareColumnName+",value:"+compareValue+":result="+checkAndPut);
            }
            else {
                PrintLogUtil.printLog("checkAndPut4Update============='"+tableName+"','"+rowKey+"' "+",compareCol:"+compareColumnName+",value:"+compareValue+":result="+"false");
                return false;
            }
            logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                    + map.toString() + " Put successfully.");
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }catch (Exception e) {
            if (retryNum >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,familyName,rowKey,map.toString(),compareColumnName,compareValue,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return checkAndPut4Update(tableName, familyName, rowKey, map, compareValue, compareColumnName, operator, ++retryNum);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return checkAndPut;
    }


    public static boolean checkAndPut4Insert(String tableName, String familyName, String rowKey, Map<String, String> map,
                                             String compareColumnName){
        return checkAndPut4Insert(tableName,familyName,rowKey,map,compareColumnName,1);
    }
    private static boolean checkAndPut4Insert(String tableName, String familyName, String rowKey, Map<String, String> map,
                                              String compareColumnName,int retryNum){

        Connection connection = null;
        Table table = null;
        boolean checkAndPut = false;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));

            /**
             * 循环字段添加到hbase中
             */
            for (String column : map.keySet()) {
                String colVal = map.get(column);
                /**
                 * 如果值为空，附一个kong字符串
                 */
                if(StringHelper.isBlank(colVal)){
                    colVal = Constants.EMPTY_STR;
                }
                /**
                 * 向Put添加字段信息
                 */
                addColumn(put, familyName, column.toLowerCase(), colVal.trim());
            }
            checkAndPut = table.checkAndMutate(Bytes.toBytes(rowKey), Bytes.toBytes(familyName)).qualifier(Bytes.toBytes(compareColumnName)).ifNotExists().thenPut(put);
            PrintLogUtil.printLog("checkAndPut:"+checkAndPut);
            logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                    + map.toString() + " Put successfully.");
            PrintLogUtil.printLog("checkAndPut4Insert============='"+tableName+"','"+rowKey+"' ,compareCol:"+compareColumnName+":result="+checkAndPut);
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            logger.error(e.getMessage(), e);
            PrintLogUtil.println(e.getMessage());
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }catch (Exception e) {
            logger.error(e.getMessage(), e);
            PrintLogUtil.println(e.getMessage());
            if (retryNum >= NUMBER_OF_RETRIES){
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,familyName,rowKey,map.toString(),compareColumnName,"",BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }

            return checkAndPut4Insert(tableName, familyName, rowKey, map, compareColumnName, ++retryNum);
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
                }
            }
        }
        return checkAndPut;
    }
    /**
	 * 通过setRaw（true）scan在库数据的历史操作记录，只取100条
	 * @param tableName
	 * @param rowkey
	 * @param size
	 * @return
	 */
	public static Result scanDataWithSetRawIsTrue(String tableName, String rowkey, int size) {
		Connection connection = null;
		Table table = null;
		ResultScanner rScanner = null;
		try {
			connection = getconnection();
			table = connection.getTable(TableName.valueOf(tableName));
			Scan scan = new Scan();
			scan.withStartRow(Bytes.toBytes(rowkey));
			scan.withStopRow(Bytes.toBytes(rowkey));
			scan.setRaw(true);
			scan.setBatch(100);
			rScanner = table.getScanner(scan);
			Result r = rScanner.next();

			return r;
		} catch (AccessDeniedException ex) {
			throw new BusinessException(COMMON_DAO_1016, new String[]{tableName, rowkey, BusinessException.getErrorMessage(ex)});
		} catch (TableNotFoundException e) {
			throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
			//表找不到异常不用重试,直接返回这批失败
		} catch (Exception e) {
			if (size >= NUMBER_OF_RETRIES) {
				throw new BusinessException("COMMON-DAO-1012", new String[]{tableName, rowkey, BusinessException.getErrorMessage(e)});
			}
			try {
				Thread.sleep(500);
			} catch (InterruptedException e1) {
				logger.error(e1.getMessage(), e1);
			}
			return scanDataWithSetRawIsTrue(tableName, rowkey, ++size);
		} 
		finally {
			if (rScanner != null) {
				rScanner.close();
			}
			if (table != null) {
				try {
					table.close();
				} catch (IOException e) {
					logger.error("Close table failed ", e);
				}
			}
		}
	}
	/**
	 * 从HBASE的某一列中删除一个字段
	 * @param tableName
	 * @param rowkey
	 * @param columnFamilyName
	 * @param colName
	 * @return
	 */
	public static boolean deleteColumn(String tableName,String rowkey,String columnFamilyName,String colName) {
	    Connection connection = null;
	    Table table = null;
	    try {
	        connection = getconnection();
	        table = connection.getTable(TableName.valueOf(tableName));
	        Delete delete = new Delete(rowkey.getBytes());
	        delete.addColumns(columnFamilyName.getBytes(), colName.getBytes());
	        table.delete(delete);
	        return true;
	    } catch (Exception e) {
	        e.printStackTrace();
	        return false;
	    }
	}
}
