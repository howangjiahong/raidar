package com.fulan.hbase.dao;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.exception.HbaseException;
import com.fulan.hbase.util.ConnectionUtil;
import com.fulan.hbase.util.HbasebytesUtil;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.filter.CompareFilter;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.PageFilter;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hbase.thirdparty.io.netty.handler.timeout.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.IOException;
import java.io.Serializable;
import java.util.*;

/**
 * @CLASSNAME HbaseOperation
 * @DESCRIPTION 连接hbase
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/8/17 17:09
 * @VSERSION 1.0
 **/
@Deprecated
public class RealHbaseOperation implements Serializable {
    private static final long serialVersionUID =1L;
    private static Logger logger = LoggerFactory.getLogger(RealHbaseOperation.class);
    private static volatile HBaseConnection conn;
    private static final int NUMBER_OF_RETRIES = 3;
    private static final String COMMON_DAO_1016 = "COMMON-DAO-1016";
    private static final String COMMON_1001 = "COMMON-1001";
    /**
     * @Author Yunxuan.Fan
     * @Description //连接hbase
     * @Date 17:12 2020/8/17
     * @Param []
     * @return org.apache.hadoop.hbase.client.Connection
     **/
    public static Connection getconnection(){
        if(conn == null || conn.isClosed()){
            conn = ConnectionUtil.getConnection();
        }
        return conn;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //关闭连接
     * @Date 17:13 2020/8/17
     * @Param []
     * @return void
     **/
    public void closeConn() throws IOException {
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }
    /**
     * 保存一条数据
     * @author gongjian 2017年8月23日
     * @param tableName
     * @param rowKey
     * @param map
     * @return boolean
     * @throws HbaseException
     */
    public static boolean putOne(String tableName, String familyName, String rowKey, Map<String, String> map){
        putOne(tableName, familyName, rowKey, map, 1);
        return true;
    }
    private static void putOne(String tableName, String familyName, String rowKey, Map<String, String> map, int size) {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Put put = new Put(Bytes.toBytes(rowKey));
            for (String column : map.keySet()){
                addColumn(put, familyName, column.toLowerCase(), StringHelper.nullToEmpty(map.get(column)).trim());
            }
            table.put(put);
            logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                    + map.toString() + " Put successfully.");
            PrintLogUtil.println("putOne:"+"'"+tableName+"'"+","+"'"+rowKey+"'");
        }
        catch(AccessDeniedException e){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(e)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                throw new BusinessException("COMMON-DAO-1002", new String[]{tableName,familyName,rowKey,map.toString(),BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            putOne(tableName, familyName, rowKey, map, ++size);
            logger.error("HbaseService get error", e);
            throw new HbaseException(e);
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
     * @Description //批量查询数据
     * @Date 17:20 2020/8/17
     * @Param [tableName, getMap, size]
     * @return java.util.Map<java.lang.String,org.apache.hadoop.hbase.client.Result>
     **/
    public static Map<String,Result> batchGetResult(String tableName, Set<String> getMap)
            throws RuntimeException {
        return batchGetResult(tableName, getMap, 1);
    }
    private static Map<String, Result> batchGetResult(String tableName, Set<String> getMap, int size) {
        Connection connection = null;
        Table table = null;
        Map<String, Result> resultMap = new HashMap<String,Result>();
        try {
            connection = getconnection();
            List<Get> getList = new ArrayList<Get>();
            for (String key : getMap) {
                Get get = new Get(key.getBytes());
                getList.add(get);
            }
            table = connection.getTable(TableName.valueOf(tableName));
            Result[] resultArr = table.get(getList);
            for (Result result : resultArr) {
                if (result != null && !result.isEmpty()) {
                    resultMap.put(new String(result.getRow()), result);
                }
            }

        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1007", new String[]{tableName,getMap.toString(),BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return batchGetResult(tableName, getMap, ++size);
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
        return resultMap;
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //批量保存数据
     * @Date 17:21 2020/8/17
     * @Param [tableName, puts]
     * @return boolean
     **/
    public static boolean batchPut(String tableName, List<Put> puts)  {
        return batchPut(puts, tableName, 1);

    }
    private static boolean batchPut(List<Put> puts, String tableName, int size) throws HbaseException {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            table.put(puts);
            //PrintLogUtil.println(tableName+":batch put:" + puts.toString() + " Put successfully.");
            //logger.debug("batch put:" + puts.toString() + " Put successfully.");
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        } catch(Exception e){
            if (size >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1001", new String[]{tableName,BusinessException.getErrorMessage(e)});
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
    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:22 2020/8/17
     * @Param [tableName, familyName, rowKey, map, compareValue, compareColumnName, cc]
     * @return boolean
     **/
    public static boolean checkAndPutOne(String tableName, String familyName, String rowKey, Map<String, String> map,
                                         String compareValue, String compareColumnName, CompareFilter.CompareOp cc) {
        return checkAndPutOne(tableName, familyName, rowKey, map, compareValue, compareColumnName, cc, 1);
    }

    private static boolean checkAndPutOne(String tableName, String familyName, String rowKey, Map<String, String> map,
                                          String compareValue, String compareColumnName, CompareFilter.CompareOp cc, int retryNum) {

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
            Get get = new Get(Bytes.toBytes(rowKey));
            //判断比较字段是否为空，而不是是否存在
            if(StringHelper.isNotBlank(compareColumnName)){
                get.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(compareColumnName));
            }
            if (!table.exists(get)) {
                checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName),
                        Bytes.toBytes(compareColumnName), null, put);
            } else {
                if (cc != null) {
                    checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName),
                            Bytes.toBytes(compareColumnName), cc, Bytes.toBytes(compareValue), put);
                }
                else {
                    return false;
                }
            }
            logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                    + map.toString() + " Put successfully.");
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e)
        {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }catch (Exception e) {
            if (retryNum >= NUMBER_OF_RETRIES){
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,familyName,rowKey,map.toString(),compareColumnName,compareValue,BusinessException.getErrorMessage(e)});

            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return checkAndPutOne(tableName, familyName, rowKey, map, compareValue, compareColumnName, cc, ++retryNum);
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
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:24 2020/8/17
     * @Param [tableName, familyName, rowKey, map, compareValue, compareColumnName, cc]
     * @return boolean
     **/
    public static boolean checkAndPut4Update(String tableName, String familyName, String rowKey, Map<String, String> map,
                                             String compareValue, String compareColumnName, CompareFilter.CompareOp cc){
        return checkAndPut4Update(tableName, familyName, rowKey, map, compareValue, compareColumnName, cc, 1);
    }

    private static boolean checkAndPut4Update(String tableName, String familyName, String rowKey,
                                              Map<String, String> map, String compareValue, String compareColumnName, CompareFilter.CompareOp cc, int retryNum) {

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
            if (cc != null){
                checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName), Bytes.toBytes(compareColumnName), cc, compareValue==null?null:Bytes.toBytes(compareValue), put);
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
            return checkAndPut4Update(tableName, familyName, rowKey, map, compareValue, compareColumnName, cc, ++retryNum);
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
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:25 2020/8/17
     * @Param [tableName, familyName, rowKey, map, compareColumnName]
     * @return boolean
     **/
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
            checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName),Bytes.toBytes(compareColumnName), null, put);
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
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:25 2020/8/17
     * @Param [tableName, rowkey]
     * @return boolean
     **/
    public static boolean isExists(String tableName,String rowkey){
        return isExists(tableName,rowkey,1);
    }

    private static boolean isExists(String tableName,String rowkey,int retryNum){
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
            if (retryNum >= NUMBER_OF_RETRIES){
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
    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:27 2020/8/17
     * @Param [tableName, familyName, rowKey, compareValue, compareColumnName, cc]
     * @return boolean
     **/
    public static boolean checkAndDeleteOne(String tableName, String familyName, String rowKey, String compareValue,
                                            String compareColumnName, CompareFilter.CompareOp cc) {
        return checkAndDeleteOne(tableName, familyName, rowKey, compareValue, compareColumnName, cc, 1);
    }

    private static boolean checkAndDeleteOne(String tableName, String familyName, String rowKey, String compareValue,
                                             String compareColumnName, CompareFilter.CompareOp cc, int retryNum) {

        Connection connection = null;
        Table table = null;
        boolean deleteResult = false;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            /**
             * 判断数据是否存在，如果存在执行删除操作，否则直接返回true
             * yuhaipeng 0504
             */
            Get get = new Get(Bytes.toBytes(rowKey));
            get.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(compareColumnName));
            if (table.exists(get)){
                Delete delete = new Delete(Bytes.toBytes(rowKey));
                deleteResult = table.checkAndDelete(Bytes.toBytes(rowKey), Bytes.toBytes(familyName),
                        Bytes.toBytes(compareColumnName), cc, Bytes.toBytes(compareValue), delete);
                PrintLogUtil.printLog("checkAndDeleteOne============='"+tableName+"','"+rowKey+"' ,compareCol:"+compareColumnName+" deleteResult:"+deleteResult);
            }
            else{
                return true;
            }
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch(StackOverflowError e){
            throw new BusinessException("COMMON-DAO-1018", new String[]{tableName,rowKey,
                    compareValue,compareColumnName,cc.name(),BusinessException.getStackTrace(e)});
        }
        catch (Exception e) {
            if (retryNum >= NUMBER_OF_RETRIES){
                throw new BusinessException("COMMON-DAO-1004", new String[]{tableName,familyName,rowKey,compareColumnName,compareValue,BusinessException.getErrorMessage(e)});

            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return checkAndDeleteOne(tableName, familyName, rowKey, compareValue, compareColumnName, cc, ++retryNum);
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
        return deleteResult;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:27 2020/8/17
     * @Param [tableName, familyName, rowKey, map]
     * @return boolean
     **/
    public static  boolean checkRowkeyAndPutOne(String tableName, String familyName, String rowKey, Map<String, String> map){
        return checkRowkeyAndPutOne(tableName, familyName, rowKey, map, 1);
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
    private static List<Result> scanDataByFilter(String tableName, String rowkey, int size,FilterList list) {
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
                if(++i > 2000){//最多2千条
                    throw new BusinessException("COMMON-DAO-1010", new String[]{tableName,rowkey,"scan超过2000条,数据量为:"+String.valueOf(i)});
                }
                resultList.add(r);
            }
            if(!resultList.isEmpty()) {
                logger.debug("Scan data successfully.");
            }
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e)
        {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e)
        {
            if (size >= NUMBER_OF_RETRIES){
                if(e instanceof TimeoutException){
                    throw new BusinessException("COMMON-DAO-1014",new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
                }
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1010", new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return scanDataByFilter(tableName, rowkey, ++size,list);
        }
//		catch (Exception e)
//		{
//			throw new BusinessException("COMMON-DAO-1010", new String[]{tableName,rowkey,e.getMessage()});
//		}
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
     * @return
     * @throws RuntimeException
     */
    public static List<Result> scanDataByFilter(String tableName, String rowkey, FilterList filterList) {
        return scanDataByFilter(tableName, rowkey, 1,filterList);
    }



    @SuppressWarnings("resource")
    public static  boolean checkRowkeyAndPutOne(String tableName, String familyName, String rowKey, Map<String, String> map,int retryNum) {
        Connection connection = null;
        Table table = null;
        boolean putResult = false;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            /**
             * 判断数据是否存在，如果不存在执行插入操作，否则直接返回false
             */
            Get get = new Get(Bytes.toBytes(rowKey));
            if (!table.exists(get)){
                table = connection.getTable(TableName.valueOf(tableName));
                Put put = new Put(Bytes.toBytes(rowKey));
                for (String column : map.keySet()){
                    addColumn(put, familyName, column.toLowerCase(), StringHelper.nullToEmpty(map.get(column)).trim());
                }
                table.put(put);
                putResult = true;
                logger.debug("tableName.familyName.rowkey.map:" + tableName + "." + familyName + "." + rowKey + "."
                        + map.toString() + " Put successfully.");
            }else {
                return false;
            }
        }
        catch (Exception e)
        {
            if (retryNum >= NUMBER_OF_RETRIES){
                logger.error("sigh insertinto  hbase failed", e);
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return checkRowkeyAndPutOne(tableName, familyName, rowKey, map, ++retryNum);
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
        return putResult;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:28 2020/8/17
     * @Param [tableName, familyName, map]
     * @return boolean
     **/
    public static boolean putList(String tableName, String familyName, Map<String, Map<String, String>> map)
            throws RuntimeException {
        try {
            putList(tableName, familyName, map, 1);
        } catch (Exception e) {
            throw e;
        }
        return true;
    }
    private static void putList(String tableName, String familyName, Map<String, Map<String, String>> map, int size) {
        Connection connection = null;
        Table table = null;
        Map.Entry<String, Map<String, String>> entry = null;
        Map<String, String> dataMap = new HashMap<String, String>();
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            LinkedList<Put> putList = Lists.newLinkedList();

            for (Iterator<Map.Entry<String, Map<String, String>>> iterator = map.entrySet().iterator(); iterator
                    .hasNext();) {
                entry = (Map.Entry<String, Map<String, String>>) iterator.next();
                Put put = new Put(Bytes.toBytes(entry.getKey()));
                dataMap = entry.getValue();
                for (String column : dataMap.keySet()) {
                    addColumn(put, familyName, column.toLowerCase(), dataMap.get(column));
                }
                putList.add(put);
                logger.debug("tableName.familyName:" + tableName + "." + familyName + " Put successfully.");
            }
            table.put(putList);
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES) {
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1005", new String[]{tableName,familyName,map.toString(),BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            putList(tableName, familyName, map, ++size);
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
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:29 2020/8/17
     * @Param [tableName, rowKey]
     * @return org.apache.hadoop.hbase.client.Result
     **/
    public static Result getRow(String tableName, String rowKey) {
        return getRow(tableName, rowKey, 1);
    }

    private static Result getRow(String tableName, String rowKey, int size) {
        Connection connection = null;
        Table table = null;
        Result result = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Get get = new Get(Bytes.toBytes(rowKey));
            result = table.get(get);
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1006", new String[]{tableName,rowKey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return getRow(tableName, rowKey, ++size);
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
        return result;
    }

    public static Map<String, String> getRowMap(String tableName, String rowKey)
            throws RuntimeException {
        Result row = getRow(tableName,rowKey);
        if(null != row){
            return 	transResult2Map(row);
        }
        return null;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //
     * @Date 17:29 2020/8/17
     * @Param [tableName, getMap]
     * @return java.util.Map<java.lang.String,java.util.Map<java.lang.String,java.lang.String>>
     **/
    public static Map<String, Map<String, String>> batchGetRow(String tableName, Set<String> getMap)
            throws RuntimeException {
        return batchGetRow(tableName, getMap, 1);
    }

    private static Map<String, Map<String, String>> batchGetRow(String tableName, Set<String> getMap, int size) {
        Connection connection = null;
        Table table = null;
        Map<String, Map<String, String>> resultMap = new HashMap<String, Map<String, String>>();
        try {
            connection = getconnection();
            List<Get> getList = new ArrayList<Get>();
            for (String key : getMap) {
                Get get = new Get(key.getBytes());
                getList.add(get);
            }
            table = connection.getTable(TableName.valueOf(tableName));
            Result[] resultArr = table.get(getList);
            for (Result result : resultArr) {
                if (result != null && !result.isEmpty()) {
                    resultMap.put(new String(result.getRow()), transResult2Map(result));
                }
            }

        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                throw new BusinessException("COMMON-DAO-1007", new String[]{tableName,getMap.toString(),BusinessException.getErrorMessage(e)});

            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return batchGetRow(tableName, getMap, ++size);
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
        return resultMap;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //scanner a row of data
     * @Date 17:43 2020/8/17
     * @Param [tableName, rowkey, row]
     * @return java.util.List<org.apache.hadoop.hbase.client.Result>
     **/
    public static List<Result> filterScanDataOfRow(String tableName, String rowkey,int row){
        return  filterScanDataOfRow(tableName,rowkey,1,row);
    }

    public static List<Result> filterScanDataOfRow(String tableName, String rowkey, int size, int row) {
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Scan scan = new Scan();
            scan.withStartRow((rowkey+"|").getBytes());
            char lastChar = rowkey.charAt(rowkey.length()-1);
            lastChar++;
            String nextKey = rowkey.substring(0,rowkey.length()-1)+lastChar+"|";
            scan.withStopRow(nextKey.getBytes());
            scan.setCaching(1000);
            rScanner = table.getScanner(scan);

            resultList = new ArrayList<Result>();
            int i = 0;
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                if(row > 0 && ++i > row){
                    break;
                }
                resultList.add(r);
            }
            if(!resultList.isEmpty())  {
                logger.debug("Scan data successfully.");
            }
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
        }
        catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                if(e instanceof DoNotRetryIOException){
                    throw new BusinessException("COMMON-DAO-1014",new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
                }
                throw new BusinessException("COMMON-DAO-1011", new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return filterScanData(tableName, rowkey, ++size);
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
        return resultList;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //scanner data
     * @Date 17:41 2020/8/17
     * @Param [tableName, rowkey, size]
     * @return java.util.List<org.apache.hadoop.hbase.client.Result>
     **/
    private static List<Result> filterScanData(String tableName, String rowkey, int size) {
        logger.debug("Entering testScanData.");
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = null;
        try {
            connection = getconnection();
            // Create the Configuration instance.
            table = connection.getTable(TableName.valueOf(tableName));
            // Instantiate a Get object.
            Scan scan = new Scan();
            scan.setStartRow((rowkey+"|").getBytes());
            char lastChar = rowkey.charAt(rowkey.length()-1);
            lastChar++;
            String nextKey = rowkey.substring(0,rowkey.length()-1)+lastChar+"|";
            scan.withStopRow(nextKey.getBytes());
            scan.setCaching(1000);
            rScanner = table.getScanner(scan);
            resultList = new ArrayList<Result>();
            int i = 0;
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                if(++i > 10000){//最多2千条
                    throw new BusinessException("PHYSICAL-1007",
                            new String[]{tableName,rowkey});
                }
                resultList.add(r);
            }
            if(!resultList.isEmpty()) {
                logger.debug("Scan data successfully.");
            }
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                if(e instanceof DoNotRetryIOException){
                    throw new BusinessException("COMMON-DAO-1014",new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
                }
                throw new BusinessException("COMMON-DAO-1011", new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return filterScanData(tableName, rowkey, ++size);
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
        return resultList;
    }
    /**
     * @Author Yunxuan.Fan
     * @Description //scanner data by page
     * @Date 17:42 2020/8/17
     * @Param [tableName, startRowKey, endRowKey, row]
     * @return java.util.List<org.apache.hadoop.hbase.client.Result>
     **/
    public static List<Result> filterScanDataByPage(String tableName, String startRowKey, String endRowKey ,int row) {
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Scan scan = new Scan();
            scan.withStartRow(Bytes.toBytes(startRowKey));
            scan.withStopRow(Bytes.toBytes(endRowKey));
            scan.setCaching(1000);
            Filter filter = new PageFilter(row);
            scan.setFilter(filter);
            rScanner = table.getScanner(scan);
            resultList = new ArrayList<Result>();
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                resultList.add(r);
            }
            if(!resultList.isEmpty()) {
                logger.debug("Scan data successfully.");
            }
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,startRowKey+"---"+endRowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
        }
        catch (Exception e) {
            throw new BusinessException("COMMON-DAO-1011", new String[]{tableName,startRowKey,BusinessException.getErrorMessage(e)});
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
        return resultList;
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //scanner a result of the row data
     * @Date 17:45 2020/8/17
     * @Param [tableName, rowkey]
     * @return org.apache.hadoop.hbase.client.Result
     **/
    public static Result filterScanOneData(String tableName, String rowkey) {
        return filterScanOneData(tableName, rowkey, 1);
    }

    private static Result filterScanOneData(String tableName, String rowkey, int size) {
        logger.debug("Entering testScanData.");
        Connection connection = null;
        Table table = null;
        // Instantiate a ResultScanner object.
        ResultScanner rScanner = null;
        try {
            connection = getconnection();
            // Create the Configuration instance.
            table = connection.getTable(TableName.valueOf(tableName));
            // Instantiate a Get object.
            Scan scan = new Scan();
            scan.withStartRow((rowkey+"|").getBytes());
            char lastChar = rowkey.charAt(rowkey.length()-1);
            lastChar++;
            String nextKey = rowkey.substring(0,rowkey.length()-1)+lastChar+"|";
            scan.setStopRow(nextKey.getBytes());
            // 根据主键匹配数据
            scan.setCaching(1000);
            // Submit a scan request.
            rScanner = table.getScanner(scan);
            Result r = rScanner.next();
            return r;
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        } catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                if(e instanceof DoNotRetryIOException){
                    throw new BusinessException("COMMON-DAO-1014",new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
                }
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1012", new String[]{tableName,rowkey,BusinessException.getErrorMessage(e)});
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return filterScanOneData(tableName, rowkey, ++size);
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
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //将数据集合组合为hbase待保存对象
     * @Date 17:14 2020/8/17
     * @Param [put, familyName, column, value]
     * @return org.apache.hadoop.hbase.client.Put
     **/
    public static Put addColumn(Put put, String familyName, String column, String value) {
        if (StringUtils.isNotEmpty(column)){
            if(column.equals(Constants.ROW_LOCK_LONG)){
                Long tempValueLong= StringUtil.stringToLong(value);
                put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column),Bytes.toBytes(tempValueLong));
            }
            else{
                put.addColumn(Bytes.toBytes(familyName), Bytes.toBytes(column),Bytes.toBytes(value != null ? value.toString() : ""));
            }
        }
        return put;
    }

    /**
     * @Author Yunxuan.Fan
     * @Description //将查询的hbase进行转换封装
     * @Date 17:17 2020/8/17
     * @Param [result]
     * @return java.util.Map<java.lang.String,java.lang.String>
     **/
    public static Map<String, String> transResult2Map(Result result) {
        Map<String, String> map = Maps.newHashMap();
        for (Cell cell : result.rawCells()) {
            if(Bytes.toString(CellUtil.cloneQualifier(cell)).equals(Constants.ROW_LOCK_LONG)){
                long rowlock= HbasebytesUtil.bytesToLong(CellUtil.cloneValue(cell), 0, false);
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)),String.valueOf(rowlock));
            }
            else{
                map.put(Bytes.toString(CellUtil.cloneQualifier(cell)), Bytes.toString(CellUtil.cloneValue(cell)));
            }
        }
        return map;
    }
    /**
     * 删除一行数据
     *
     * @param tableName
     * @param rowKey
     * @return String
     * @throws HbaseException
     */
    public static void deleteRow(String tableName, String rowKey) {
        deleteRow(tableName, rowKey, 1);
    }

    private static void deleteRow(String tableName, String rowKey, int size) {
        Connection connection = null;
        Table table = null;
        try {
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            table.delete(delete);
            PrintLogUtil.println("delete----'"+tableName+"','"+rowKey+"'");
        }
        catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        }
        catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e) {
            if (size >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1008", new String[]{tableName,rowKey,BusinessException.getErrorMessage(e)});

            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            deleteRow(tableName, rowKey, ++size);
        }
//		catch (Exception e) {
//			throw new BusinessException("COMMON-DAO-1008", new String[]{tableName,rowKey,e.getMessage()});
//		}
        finally {
            if (table != null) {
                try {
                    table.close();
//					connection.close();
                } catch (Exception e) {
                    logger.error("Close table failed", e);
//					throw new HbaseException(e);
                }
            }
        }
    }



    public static boolean checkAndInsert(String tableName, String familyName, String rowKey, Put put, String compareColumnName, int retryNum){
        Connection connection = null;
        Table table = null;
        boolean checkAndPut = false;
        try{
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));

            checkAndPut = table.checkAndPut(Bytes.toBytes(rowKey), Bytes.toBytes(familyName), Bytes.toBytes(compareColumnName), null, put);
            PrintLogUtil.printLog("checkAndInsert============='"+tableName+"','"+rowKey+"' ,compareCol:"+compareColumnName+":result="+checkAndPut);
        } catch(AccessDeniedException ex){
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowKey,BusinessException.getErrorMessage(ex)});
        } catch (TableNotFoundException e) {
            logger.error(e.getMessage(), e);
            PrintLogUtil.println(e.getMessage());
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
            PrintLogUtil.println(e.getMessage());
            if (retryNum >= NUMBER_OF_RETRIES){
                //throw new HbaseException(e);
                throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,familyName,rowKey,put.toString(),compareColumnName,"",BusinessException.getErrorMessage(e)});

            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e1) {
                logger.error(e1.getMessage(), e1);
            }
            return checkAndInsert(tableName, familyName, rowKey, put, compareColumnName, ++retryNum);
        }
//		catch (Exception e) {
//			logger.error(e.getMessage(), e);
//			PrintLogUtil.println(e.getMessage());
//			throw new BusinessException("COMMON-DAO-1003", new String[]{tableName,familyName,rowKey,put.toString(),compareColumnName,"",e.getMessage()});
//		}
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

    public static void rowlockIncreament(String tableName, String rowkey){
        rowlockIncreament(tableName, rowkey, 1);
    }
    private static void rowlockIncreament(String tableName, String rowkey, int retyrTimes){
        Connection connection = null;
        Table table = null;
        try{
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Increment increment = new Increment(Bytes.toBytes(rowkey));
            increment.addColumn(Bytes.toBytes(Constants.HBASE_TABLES_FAMILY), Bytes.toBytes(Constants.ROW_LOCK_LONG), 1L);
            table.increment(increment);
        } catch(AccessDeniedException ex) {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,rowkey,BusinessException.getErrorMessage(ex)});
        } catch (TableNotFoundException e) {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)});
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e) {
        }
        finally {
            if (table != null) {
                try {
                    table.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }
    }

}
