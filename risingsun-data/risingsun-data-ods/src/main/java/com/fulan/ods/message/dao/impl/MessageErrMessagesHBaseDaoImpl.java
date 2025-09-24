package com.fulan.ods.message.dao.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.dao.MessageErrMessagesDao;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.model.OriginalMessage;

import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/19 11:24
 * @Description:
 * @Version: 1.0
 */
public class MessageErrMessagesHBaseDaoImpl extends BaseHBaseDaoImpl implements MessageErrMessagesDao {
    public static final String TABLE_NAME = Constants.MESSAGE_EXCEPTION_TABLE;
    
    @Override
    public void saveErrMessage(OriginalMessage originalMessage) {
        Map<String, String> map = new HashMap<>();
        {
            String rowKey = originalMessage.getExceptionRowkey();//Md5Utils.md5(json).substring(0, 6)+Constants.ROWKEY_DEMILITER+Md5Utils.md5(json);
            String familyName = Constants.HBASE_TABLES_FAMILY;
            //message rowkey
            map.put("message_rowkey", originalMessage.getRowkey());

            //添加系统号 yuhaipeng
            map.put(Constants.SYSCODE, originalMessage.getSourceSystem());
            //添加表名 yuhaipeng
            map.put(Constants.TABLENAME, originalMessage.getTableName());
            //opts时间
            map.put("opTs", originalMessage.getOpTs());
            //错误编码
            map.put("err_code", ErrorMessageUtil.getLastErrorCode(originalMessage.getMessageErrMap()));
            //错误信息
            map.put("err_msg", ErrorMessageUtil.getLastErrorMessage(originalMessage.getMessageErrMap()));
            ;

            //获取创建的yyyyMMdd
            map.put("etl_crt_time", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));

            map.put("json", originalMessage.getOriMessageJson());
            putOne(TABLE_NAME, familyName, rowKey, map,3);
            
        }
    }

    @Override
    public void batchSaveErrMessage(List<OriginalMessage> originalMessageList) {
        if (originalMessageList == null) {
            return;
        }
        //转换为List<Put>
        List<Put> oriMessagePutList = new ArrayList<Put>();
        originalMessageList.forEach(originalMessage -> {
            String rowKey = originalMessage.getExceptionRowkey();
            Map<String, String> map = new HashMap<>();
            map.put("key",rowKey);
            //message rowkey
            map.put("message_rowkey", originalMessage.getRowkey());
            //添加系统号 yuhaipeng
            map.put(Constants.SYSCODE, originalMessage.getSourceSystem());
            //添加表名 yuhaipeng
            map.put(Constants.TABLENAME, originalMessage.getTableName());
            //opts时间
            map.put("opTs", originalMessage.getOpTs());
            //错误编码
            map.put("err_code", ErrorMessageUtil.getLastErrorCode(originalMessage.getMessageErrMap()));
            //错误信息
            map.put("err_msg", ErrorMessageUtil.getLastErrorMessage(originalMessage.getMessageErrMap()));
            ;
            //获取创建的yyyyMMdd
            map.put("etl_crt_time", DateUtil.getCurrentDateTime(DateUtil.DEFAULT_DATE_FORMAT));

            map.put("json", originalMessage.getOriMessageJson());
            Put put = new Put(Bytes.toBytes(rowKey));
            map.entrySet().forEach(entry->{
                String columnName = entry.getKey();
                String value = entry.getValue();
                addColumn(put,columnName,value);
            });
            oriMessagePutList.add(put);
        });
        //一个表的错误获取后进行保存
        boolean b = batchPut(oriMessagePutList, TABLE_NAME);
        PrintLogUtil.printLog("====> MessageException: "+oriMessagePutList.size()+"条message异常数据,保存异常表: "+TABLE_NAME+" 的结果:"+b);
        for (OriginalMessage originalMessage : originalMessageList) {
            PrintLogUtil.printLog("====> MessageException : rowkey is "+originalMessage.getExceptionRowkey()+" ,error code is "+ ErrorMessageUtil.getLastErrorCode(originalMessage.getMessageErrMap())+" ,error message is "+ErrorMessageUtil.getLastErrorMessage(originalMessage.getMessageErrMap())+":json:"+originalMessage.getOriMessageJson());
        }
    }

	 
}
