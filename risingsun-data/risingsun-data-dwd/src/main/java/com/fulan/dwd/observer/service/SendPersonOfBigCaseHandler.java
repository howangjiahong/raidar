package com.fulan.dwd.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.relation.ExtractRelationalData;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.constants.TopicConfig;
import com.fulan.kafka.producer.SendKafkaSubInfo;
import com.fulan.kafka.service.ISendKafkaService;
import com.fulan.kafka.service.impl.SendKafkaServiceImpl;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.util.CreateRowkey;
import com.fulan.ods.util.SourceTableNameUtil;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SendPersonOfBigCaseHandler extends AbstractChainHandler {
    private static final String physical_table_name="CLAIM_DWD_RP_DETAIL_INFO";
    protected ExtractRelationalData extractRelationalData=new ExtractRelationalData();
    protected ISendKafkaService iSendKafkaService=new SendKafkaServiceImpl();
    protected IPhysicalService physicalService=new PhysicalServiceImpl();

    @Override
    protected void handler(Map<String, Object> context, Map<String, Object> result) {
        List<SavePhysicalRecordVO> physicalRecordList=(List<SavePhysicalRecordVO>) context.get("physicalRecordList");
        if(physicalRecordList==null||physicalRecordList.isEmpty()){
            return;
        }
        for(SavePhysicalRecordVO savePhysicalRecordVO:physicalRecordList){
            /**
             * 1.过滤不需要处理的物理表数据
             */
            if (filterData(savePhysicalRecordVO)) {
                continue;
            }
            /**
             * 2.获取待重投的person的json
             */
            Map<String, String> personJsonMapOfSend = getPersonJsonOfSend(savePhysicalRecordVO);
            /**
             * 3.重投person的json到异常补数的topic
             */
            sendPersonJsonToEXBS(personJsonMapOfSend);

        }


    }


    boolean filterData(SavePhysicalRecordVO savePhysicalRecordVO){
        if(savePhysicalRecordVO==null){
            return true;
        }
        PhysicalRecord physicalRecord=savePhysicalRecordVO.getReqeustRecord();
        if(physicalRecord==null){
            return true;
        }
        if(!physicalRecord.getTableName().equals(physical_table_name)){
            return true;
        }
        return false;
    }

    Map<String,String> getPersonJsonOfSend(SavePhysicalRecordVO savePhysicalRecordVO){
        Map<String,String> personJsonMap = new HashMap<>();
        if (savePhysicalRecordVO==null) {
            return personJsonMap;
        }
        PhysicalRecord reqeustRecord = savePhysicalRecordVO.getReqeustRecord();
        if (reqeustRecord==null) {
            return personJsonMap;
        }
        PersistPhysicalRecord persistPhysicalRecord = physicalService.queryPhysical(reqeustRecord.getTableName(), reqeustRecord.getRowkey());

        if (persistPhysicalRecord==null) {
            return personJsonMap;
        }
        Map<String, String> columnMap = persistPhysicalRecord.getColumnMap();
        if (columnMap==null||columnMap.isEmpty()) {
            return personJsonMap;
        }

        if (columnMap.containsKey("is_com_3_case")) {
            return personJsonMap;
        }
        if (!columnMap.containsKey("operationType")) {
            return personJsonMap;
        }
        String operationType = columnMap.get("operationType");
        if (operationType.equals("D")) {
            return personJsonMap;
        }
        String registno = persistPhysicalRecord.getColumnValue("registno");
        if (StringUtils.isBlank(registno)) {
            return personJsonMap;
        }
        List<PersistSourceRecord> prplclaimlossitems = find_PRPLCLAIMLOSSITEMS(registno);
        personJsonMap = find_personJson(prplclaimlossitems);
        return personJsonMap;
    }

    private List<PersistSourceRecord> find_PRPLCLAIMLOSSITEMS(String registno){
        List<PersistSourceRecord> resultList=new ArrayList<>();
        /**
         * 提取从表的关联字段
         */
        String[] slaveColumns ={"registno"};
        /**
         * 找到对应的索引名
         */
        SourceTableConfig slaveSourceTableConfig= SourceTableConfigCache.getSourceTableConfig("CLMBUSI","PRPLCLAIMLOSSITEMS");
        String indexAlias = slaveSourceTableConfig.getIndexAlias(slaveColumns);
        String[] srcColVals={registno};
        for(String temp:srcColVals){
            if (StringUtils.isBlank(temp)){
                return resultList;
            }
        }
        String rowkey = CreateRowkey.getIndexRowkey("CLMBUSI",
                "PRPLCLAIMLOSSITEMS", indexAlias, slaveColumns,
                srcColVals);
        if(StringUtil.isEmpty(rowkey)){
            return resultList;
        }
        /**
         * rowkey的前缀进行数据查询
         */
        resultList = extractRelationalData.findPersitSourceRecordByIndex("CLMBUSI", "PRPLCLAIMLOSSITEMS", indexAlias, rowkey);
        PersistSourceRecord lossItem=null;
        List<PersistSourceRecord> persistSourceRecordList_PRPLCLAIMLOSSITEMS = new ArrayList<>();
        for(PersistSourceRecord persistSourceRecord_PRPLCLAIMLOSSITEMS:resultList){
            if (persistSourceRecord_PRPLCLAIMLOSSITEMS!=null) {
                persistSourceRecordList_PRPLCLAIMLOSSITEMS.add(persistSourceRecord_PRPLCLAIMLOSSITEMS);
            }
        }
        return persistSourceRecordList_PRPLCLAIMLOSSITEMS;
    }

     Map<String,String> find_personJson(List<PersistSourceRecord>  persistSourceRecordList_PRPLCLAIMLOSSITEMS){
         Map<String,String> personJsonMap = new HashMap<>();
         if (persistSourceRecordList_PRPLCLAIMLOSSITEMS==null||persistSourceRecordList_PRPLCLAIMLOSSITEMS.isEmpty()) {
             return personJsonMap;
         }
         for (PersistSourceRecord persistSourceRecord_PRPLCLAIMLOSSITEMS : persistSourceRecordList_PRPLCLAIMLOSSITEMS) {
             if (persistSourceRecord_PRPLCLAIMLOSSITEMS==null) {
                 continue;
             }
             String itemid = persistSourceRecord_PRPLCLAIMLOSSITEMS.getColVal("itemid");
             if (StringUtils.isBlank(itemid)) {
                 continue;
             }
             String md5 = Md5Utils.md5(itemid).substring(0, 6);
             String rowkey = md5 + Constants.ROWKEY_DEMILITER + itemid;
             String indexMTableName = SourceTableNameUtil.getIndexMTableName("CLMBUSI", "PRPLPERSON");
             Map<String, String> rowMap = HbaseOperation.getRowMap(indexMTableName, rowkey);
             if (rowMap==null||rowMap.isEmpty()) {
                 continue;
             }
             String ori_message_json = rowMap.get("ori_message_json");
             if (StringUtils.isBlank(ori_message_json)) {
                 continue;
             }else {
                 personJsonMap.put(rowkey,ori_message_json);
             }
         }
         return personJsonMap;
     }

     void sendPersonJsonToEXBS( Map<String, String> personJsonMapOfSend ){
         int batchSize = 100;

         List<SendKafkaSubInfo> sendKafkaSubInfoList = new ArrayList<SendKafkaSubInfo>();

         if (personJsonMapOfSend==null||personJsonMapOfSend.isEmpty()) {
             return;
         }
         for (String key : personJsonMapOfSend.keySet()) {
             if (StringUtils.isEmpty(key)) {
                 continue;
             }
             String json = personJsonMapOfSend.get(key);
             SendKafkaSubInfo sendKafkaSubInfo = new SendKafkaSubInfo();
             sendKafkaSubInfo.setRowkey(key);
             sendKafkaSubInfo.setJson(json);
             String exbsTopic = TopicConfig.getInstance().getTopic(Constants.EXCEPTION_TOPIC_NAME);
             sendKafkaSubInfo.setTarTopic(exbsTopic);
             sendKafkaSubInfoList.add(sendKafkaSubInfo);
             if(sendKafkaSubInfoList.size() % batchSize == 0){
                 iSendKafkaService.batchSendKafka(sendKafkaSubInfoList);
                 sendKafkaSubInfoList.clear();
             }
         }
         if(sendKafkaSubInfoList.isEmpty() == false){
             iSendKafkaService.batchSendKafka(sendKafkaSubInfoList);
//             for (SendKafkaSubInfo sendKafkaSubInfo : sendKafkaSubInfoList) {
//                 PrintLogUtil.printLog(sendKafkaSubInfo.getTarTopic() +" send kafka  is "+sendKafkaSubInfo.isSendResult()+"\n"+sendKafkaSubInfo.getJson());
//             }
             sendKafkaSubInfoList.clear();
         }



     }

}
