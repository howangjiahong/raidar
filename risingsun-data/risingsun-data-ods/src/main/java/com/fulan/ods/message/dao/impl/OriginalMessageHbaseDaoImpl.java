package com.fulan.ods.message.dao.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.hbase.dao.impl.DaoCompareOp;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.dao.IOriginalMessageDao;
import com.fulan.ods.exception.MessageErrorUtil;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.OriginalMessage;

import org.apache.commons.lang.StringUtils;
import scala.collection.immutable.Stream;

import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Index表入库
 */
public class OriginalMessageHbaseDaoImpl extends BaseHBaseDaoImpl implements IOriginalMessageDao {
    
    @Override
    public boolean saveMessageList(List<OriginalMessage> OriginalMessage) {
        boolean flag = true;
        if(OriginalMessage == null){
            flag = false;
            return flag;
        }
        OriginalMessage.stream().forEach(originalMessage -> {
            saveMessage(originalMessage);
        });
        return flag;
    }

    @Override
    public boolean saveMessage(OriginalMessage originalMessage) {
        boolean flag=true;
        try {
            String rowkey = originalMessage.getRowkey();
            String sourcekey = originalMessage.getIndexMRowkey();//.getRowkey();//.getIndexMRowkey();
            String putTableName =originalMessage.getIndexMTableName();//Constants.INDEX_PARTION+ originalMessage.getSourceSystem().toUpperCase() + "_"+originalMessage.getTableName()+"_INDEX_M";
            String familyName = Constants.HBASE_TABLES_FAMILY;

            Map<String,String> map = new HashMap<String,String>();
            map.put(Constants.MESSAGEKEY,rowkey);
            map.put(Constants.OP_TYPE_DSG,originalMessage.getOperationType().getValue());
            map.put(Constants.OP_TS, originalMessage.getOpTs());
            map.put(Constants.LOADERTIME, originalMessage.getLoaderTime());
            map.put(Constants.PRIORITY,originalMessage.getPriority());
            map.put(Constants.SCN, String.valueOf(originalMessage.getScn()));
            map.put(Constants.ROWID, originalMessage.getRowId());
            map.put(Constants.ORI_SEQ_ID,originalMessage.getSeqId());
            map.put(KafkaEnvConstant.OFFSET, originalMessage.getOffset());
            map.put(KafkaEnvConstant.TOPIC, originalMessage.getTopic());
            map.put(KafkaEnvConstant.GROUPID, originalMessage.getGroupId());
            map.put(KafkaEnvConstant.PARTITION, originalMessage.getPartitionId());
            map.put(Constants.PRIMARYKEY,sourcekey.substring(7,sourcekey.length()));
            map.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
            map.put(Constants.ORI_MESSAGE_JSON,originalMessage.getOriMessageJson());

            /**
             * 重点注意:此处不能使用+scn后的key执行保存逻辑
             * 原因:key包含scn后,com/fulan/ods/message/dao/impl/OriginalMessageHbaseDaoImpl.java:82此处执行不到,会导致acn小的(过期)的message数据保存source成功
             */
            flag = checkAndUpdate(putTableName, familyName,sourcekey, map,Constants.SCN,originalMessage.getScn(), DaoCompareOp.GREATER_OR_EQUAL,null);
            
            /**
             * yhp 2020-10-22 00:54 
             */
            if(flag == false){
            	flag = checkAndInsert(putTableName, familyName, sourcekey, map, Constants.SCN,null);
            }
            
            /**
             * message保存失败时,判断在库scn是否大于当前scn,是-->保存成功且不往后流转,否-->保存失败且不往后流转
             * wz
             */
            if (!flag) {
                Map<String, String> rowMapInHbase = getRowMapByRowkey(putTableName, sourcekey);
                String scnInHbase = rowMapInHbase.get(Constants.SCN);
                if (StringUtils.isNotBlank(scnInHbase)) {
                    int compareResult = scnInHbase.compareTo(originalMessage.getScn());
                    if (compareResult>0) {
                        originalMessage.setExpire(true);//.setExpire(true);
                        PrintLogUtil.println(originalMessage.getTableInfo()+"-ODS-saveMessage-result is "+flag);
                        return true;
                    }else {
                        originalMessage.setStop(true);//.setExpire(true);
                        String[] arr=new String[]{
                                originalMessage.getSourceSystem(),
                                originalMessage.getTableName(),
                                originalMessage.getRowkey()};
                        /**
                         * 这里执行异常重投
                         */
                        SourceErrorUtil.setSourceErrorCode_Stop(originalMessage,"batchSaveOriMessage",
                                "MESSAGE-ERROR-1009",arr,null,"");
                        PrintLogUtil.println(originalMessage.getTableInfo()+"-ODS-saveMessage-result is "+flag);
                        return false;
                    }
                }
            }
            return flag;
        } catch (Exception e) {
        	originalMessage.setStop(true);
            String[] arr=new String[]{
                    originalMessage.getSourceSystem(),
                    originalMessage.getTableName(),
                    originalMessage.getRowkey(),
                    BusinessException.getErrorMessage(e)};
            MessageErrorUtil.setMessageErrorCode_Stop(originalMessage,"batchSaveOriMessage",
                    "MESSAGE-ERROR-1008",arr,e,"");
            return false;
        }
    }


    public void bakjson(OriginalMessage originalMessage) {
        /**
         * 待保存json的主键,表名,列簇名
         */
        String index2mKey = originalMessage.getIndexMRowkey()+Constants.ROWKEY_DEMILITER+originalMessage.getScn();
        String putTableName =originalMessage.getIndex2MTableName();
        String familyName = Constants.HBASE_TABLES_FAMILY;
        /**
         * 待保存的字段集合
         */
        Map<String,String> map = new HashMap<>();
        map.put("type","normal");
        map.put(Constants.SYSCODE,originalMessage.getSourceSystem());
        map.put(Constants.TABLENAME,originalMessage.getTableName());
        map.put(Constants.MESSAGEKEY,originalMessage.getRowkey());
        map.put(Constants.OP_TYPE_DSG,originalMessage.getOperationType().getValue());
        map.put(Constants.OP_TS, originalMessage.getOpTs());
        map.put(Constants.LOADERTIME, originalMessage.getLoaderTime());
        map.put(Constants.PRIORITY,originalMessage.getPriority());
        map.put(Constants.SCN, String.valueOf(originalMessage.getScn()));
        map.put(Constants.ROWID, originalMessage.getRowId());
        map.put(Constants.ORI_SEQ_ID,originalMessage.getSeqId());
        map.put(KafkaEnvConstant.OFFSET, originalMessage.getOffset());
        map.put(KafkaEnvConstant.TOPIC, originalMessage.getTopic());
        map.put(KafkaEnvConstant.GROUPID, originalMessage.getGroupId());
        map.put(KafkaEnvConstant.PARTITION, originalMessage.getPartitionId());
        map.put(Constants.PRIMARYKEY,index2mKey.substring(7,index2mKey.length()));
        map.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
        map.put(Constants.ORI_MESSAGE_JSON,originalMessage.getOriMessageJson());
        /**
         * 直接put
         */
        putOne(putTableName, familyName,index2mKey, map,3);
    }

    public void bakExceptionJson(OriginalMessage originalMessage) {
        /**
         * 待保存json的主键,表名,列簇名
         */
        String currentTime = DateUtil.getCurrentDate(DateUtil.DATETIME_FORMAT);
        String substring = Md5Utils.md5(currentTime).substring(0, 6);
        String exceptionJsonKey = substring+Constants.ROWKEY_DEMILITER+currentTime;
        String exceptionJosnTableName = Constants.BAKJSON_EXCEPTION_TABLE;
        String familyName = Constants.HBASE_TABLES_FAMILY;
        /**
         * 待保存的字段集合
         */
        Map<String,String> map = new HashMap<>();
        map.put("type","exception");
        map.put(Constants.SYSCODE,originalMessage.getSourceSystem());
        map.put(Constants.TABLENAME,originalMessage.getTableName());
        map.put(Constants.MESSAGEKEY,originalMessage.getRowkey());
        map.put(Constants.OP_TYPE_DSG,originalMessage.getOperationType().getValue());
        map.put(Constants.OP_TS, originalMessage.getOpTs());
        map.put(Constants.LOADERTIME, originalMessage.getLoaderTime());
        map.put(Constants.PRIORITY,originalMessage.getPriority());
        map.put(Constants.SCN, String.valueOf(originalMessage.getScn()));
        map.put(Constants.ROWID, originalMessage.getRowId());
        map.put(Constants.ORI_SEQ_ID,originalMessage.getSeqId());
        map.put(KafkaEnvConstant.OFFSET, originalMessage.getOffset());
        map.put(KafkaEnvConstant.TOPIC, originalMessage.getTopic());
        map.put(KafkaEnvConstant.GROUPID, originalMessage.getGroupId());
        map.put(KafkaEnvConstant.PARTITION, originalMessage.getPartitionId());
        map.put(Constants.PRIMARYKEY,exceptionJsonKey.substring(7,exceptionJsonKey.length()));
        map.put(Constants.ETL_CRT_TM, DateUtil.getCurrentDateTime(""));
        map.put(Constants.ORI_MESSAGE_JSON,originalMessage.getOriMessageJson());

        /**
         * 直接put
         */
        putOne(exceptionJosnTableName, familyName,exceptionJsonKey, map,3);
    }



     
}
