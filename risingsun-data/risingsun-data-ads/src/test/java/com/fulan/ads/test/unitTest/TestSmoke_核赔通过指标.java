package com.fulan.ads.test.unitTest;

import com.alibaba.fastjson.JSONObject;
import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.enumeration.DataTypeEnum;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

 


import org.apache.commons.lang.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import scala.Tuple2;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_核赔通过案件数
 * @DESCRIPTION
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/10 15:06
 * @VSERSION 1.0
 **/
public class TestSmoke_核赔通过指标 extends OdsTestBase {
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
    IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();

    @Test
    public void test_核赔通过_金额及案件量(){
        /**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "CLMBUSI_核赔通过案件数.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");

        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","805f74|2000000");
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","3d6c5c|2000001");
        iBaseDao.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_CASHSUM","96e792|111111|2020-07-10");
        iBaseDao.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_ACNUM","96e792|111111|2020-07-10");
        iBaseDao.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_ACNUM","96e792|111111|2020-08-15");
        iBaseDao.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_CASHSUM","96e792|111111|2020-07-10");
        iBaseDao.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_CASHSUM","96e792|111111|2020-08-15");
        iBaseDao.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","5e5c1b|44336995555");
        iBaseDao.deleteRow("CB_ZJC:CLMBUSI_PRPLCOMPENSATE","3d6c5c|2000001");
        iBaseDao.deleteRow("CB_ZJC:CLMBUSI_PRPLCOMPENSATE","805f74|2000000");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
 //       iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
//        /*
//         *对数据进行校验
//         */
        Map<String,SourceRecord> prplcompensateList = new HashMap<>();
        dependOriginalMessageList.forEach(json ->{
            OriginalMessage originalMessage = new OriginalMessage(sysCode,json);
            SourceRecord sourceRecord = new SourceRecord(originalMessage);
            /**
             * 原始json数据
             */
            JSONObject jsonObject = JSONObject.parseObject(json);
            JSONObject columnList = jsonObject.getJSONArray("afterColumnList").getJSONObject(0);
            String oriScn = jsonObject.getString("scn");
            String oriSeqid = jsonObject.getString("seqid");
            String oriPriority = jsonObject.getString("PRIORITY");

            String exceptScn = scnGenerateService.createScn_general(oriScn, oriSeqid, oriPriority)._2;

            /**
             *  message数据的校验
             */
            String rowKey = originalMessage.getRowkey().replace("|A000015974621688490000000000","");
            String tableName = Constants.INDEX_PARTION +Constants.INDEX_TABLENAME_PROFIX+ originalMessage.getSourceSystem()+"_"+originalMessage.getTableName()+"_INDEX_M";
            Map<String,String> resultMap = iBaseDao.getRowMap(tableName,rowKey);
            Assert.assertEquals(json,resultMap.get("ori_message_json"));
            Assert.assertEquals(exceptScn,resultMap.get("scn"));
            Assert.assertEquals(oriPriority,resultMap.get("priority"));

            /**
             *  source表数据校验
             *
             */
            String sourceTableName = Constants.SOURCE_PARTION +sourceRecord.getSourceSystem()+"_"+ sourceRecord.getTableName();
            Map<String,String> sourceResultMap = iBaseDao.getRowMap(sourceTableName,sourceRecord.getRowkey());
            PrintLogUtil.println("Map<String,String>"+sourceRecord.getTableName()+"_map = iBaseDao.getRowMap(\""+sourceTableName+"\",\""+sourceRecord.getRowkey()+"\");");
            columnList.entrySet().forEach(entry -> {
                String key = entry.getKey();
                String value = entry.getValue().toString();
                Assert.assertEquals(value,sourceResultMap.get(key));
                PrintLogUtil.println("Assert.assertEquals(\""+value+"\","+sourceRecord.getTableName()+"_map.get(\""+key+"\"));");
            });
            Assert.assertEquals(exceptScn,sourceResultMap.get("scn"));

            sourceRecord.getIndexMap().entrySet().forEach(entry->{
                PersistSourceRecord sourceRecord1 = entry.getValue();
                String indexTableName = sourceRecord1.getIndexHBaseTableName();
                PrintLogUtil.println("Map<String,String>"+sourceRecord1.getTableName()+"_map = iBaseDao.getRowMap(\""+indexTableName+"\",\""+sourceRecord1.getRowkey()+"\");");
                Map<String,String> sourceIndexResultMap = iBaseDao.getRowMap(indexTableName,sourceRecord1.getRowkey());
                PrintLogUtil.println("Map<String,String>"+sourceRecord1.getTableName()+"_map = iBaseDao.getRowMap(\""+indexTableName+"\",\""+sourceRecord1.getRowkey()+"\");");
                sourceIndexResultMap.entrySet().forEach(entry1 -> {
                    String key = entry1.getKey();
                    String value = entry1.getValue().toString();
//                    PrintLogUtil.println("Assert.assertEquals(\""+value+"\","+sourceRecord.getTableName()+"_map.get(\""+key+"\"));");
                });
            });
        });

        String CLMBUSI_PRPLREGIST = this.getSourceHBaseTableName(sysCode,"PRPLREGIST");
        Map<String,String>PRPLREGIST_map = iBaseDao.getRowMap(CLMBUSI_PRPLREGIST,"5e5c1b|44336995555");
        Assert.assertEquals("1",PRPLREGIST_map.get("casetp"));
        Assert.assertEquals("2",PRPLREGIST_map.get("policytype"));
        Assert.assertEquals("2020-08-15 11:29:28.849",PRPLREGIST_map.get("allverifytime"));
        Assert.assertEquals("44336995555",PRPLREGIST_map.get("registno"));
        Assert.assertEquals("111111",PRPLREGIST_map.get("comcode"));
        /*
         * *
         * prplcompensate.underwriteflag in ('1', '3') -- 1：核赔通过 2：核赔不通过 3：核赔自动通过
         * and prplcompensate.validstatus is null   --有效标志(增删改)
         * and prplcompensate.endcompensateflag = '1' --是否案终计算书
         * and prplcompensate.compensatemode not in ('7', '14')  --计算书发起方式
         * and prplcompensate.recancelflag is null   --注销拒赔恢复标示
         * and to_date(prplcompensate.underwriteenddate) ='2020-09-29'
         */
        String PRPLCOMPENSATE = this.getSourceHBaseTableName(sysCode,"PRPLCOMPENSATE");
        Map<String,String>PRPLCOMPENSATE_map = iBaseDao.getRowMap(PRPLCOMPENSATE,"805f74|2000000");
        Assert.assertEquals("36666995555",PRPLCOMPENSATE_map.get("claimno"));
        Assert.assertEquals("1",PRPLCOMPENSATE_map.get("underwriteflag"));
        Assert.assertEquals("1",PRPLCOMPENSATE_map.get("compensatemode"));
        Assert.assertEquals("2000000",PRPLCOMPENSATE_map.get("compensateno"));
        Assert.assertEquals("",PRPLCOMPENSATE_map.get("recancelflag"));
        Assert.assertEquals("1",PRPLCOMPENSATE_map.get("endcompensateflag"));
        Assert.assertEquals("44336995555",PRPLCOMPENSATE_map.get("registno"));
        Assert.assertEquals("",PRPLCOMPENSATE_map.get("validstatus"));
        Assert.assertEquals("123",PRPLCOMPENSATE_map.get("sumpaid"));
        Assert.assertEquals("2020-08-15 11:29:28.849",PRPLCOMPENSATE_map.get("underwriteenddate"));
        Assert.assertEquals("A000015974621688490000000000",PRPLCOMPENSATE_map.get("scn"));

        Map<String,String>PRPLCOMPENSATE2_map = iBaseDao.getRowMap(PRPLCOMPENSATE,"3d6c5c|2000001");
        Assert.assertEquals("36666994444",PRPLCOMPENSATE2_map.get("claimno"));
        Assert.assertEquals("1",PRPLCOMPENSATE2_map.get("underwriteflag"));
        Assert.assertEquals("1",PRPLCOMPENSATE2_map.get("compensatemode"));
        Assert.assertEquals("2000001",PRPLCOMPENSATE2_map.get("compensateno"));
        Assert.assertEquals("",PRPLCOMPENSATE2_map.get("recancelflag"));
        Assert.assertEquals("1",PRPLCOMPENSATE2_map.get("endcompensateflag"));
        Assert.assertEquals("44336995555",PRPLCOMPENSATE2_map.get("registno"));
        Assert.assertEquals("",PRPLCOMPENSATE2_map.get("validstatus"));
        Assert.assertEquals("456",PRPLCOMPENSATE2_map.get("sumpaid"));
        Assert.assertEquals("2020-07-10 11:29:28.849",PRPLCOMPENSATE2_map.get("underwriteenddate"));
        Assert.assertEquals("2020-07-10 11:29:28.849",PRPLCOMPENSATE2_map.get("underwriteenddate"));
        Assert.assertEquals("A000015974621688490000000000",PRPLCOMPENSATE2_map.get("scn"));

        Map<String,String>APPROVED_CLM_MONY_MAP = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","805f74|2000000");
        Assert.assertEquals(PRPLCOMPENSATE_map.get("registno"),APPROVED_CLM_MONY_MAP.get("registno"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("claimno"),APPROVED_CLM_MONY_MAP.get("claimno"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("compensateno"),APPROVED_CLM_MONY_MAP.get("compensateno"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("underwriteenddate"),APPROVED_CLM_MONY_MAP.get("underwriteenddate"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("sumpaid"),APPROVED_CLM_MONY_MAP.get("sumpaid"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("endcompensateflag"),APPROVED_CLM_MONY_MAP.get("endcompensateflag"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("compensatemode"),APPROVED_CLM_MONY_MAP.get("compensatemode"));
        Assert.assertEquals(PRPLCOMPENSATE_map.get("recancelflag"),APPROVED_CLM_MONY_MAP.get("recancelflag"));

        Assert.assertEquals("1",APPROVED_CLM_MONY_MAP.get("endcompensateflag"));
        Assert.assertEquals("1",APPROVED_CLM_MONY_MAP.get("compensatemode"));
        Assert.assertEquals("",APPROVED_CLM_MONY_MAP.get("recancelflag"));

        Map<String,String>APPROVED_CLM_MONY_MAP2 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","3d6c5c|2000001");
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("registno"),APPROVED_CLM_MONY_MAP2.get("registno"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("claimno"),APPROVED_CLM_MONY_MAP2.get("claimno"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("compensateno"),APPROVED_CLM_MONY_MAP2.get("compensateno"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("underwriteenddate"),APPROVED_CLM_MONY_MAP2.get("underwriteenddate"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("sumpaid"),APPROVED_CLM_MONY_MAP2.get("sumpaid"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("endcompensateflag"),APPROVED_CLM_MONY_MAP2.get("endcompensateflag"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("compensatemode"),APPROVED_CLM_MONY_MAP2.get("compensatemode"));
        Assert.assertEquals(PRPLCOMPENSATE2_map.get("recancelflag"),APPROVED_CLM_MONY_MAP2.get("recancelflag"));

        Assert.assertEquals("1",APPROVED_CLM_MONY_MAP2.get("endcompensateflag"));
        Assert.assertEquals("1",APPROVED_CLM_MONY_MAP2.get("compensatemode"));
        Assert.assertEquals("",APPROVED_CLM_MONY_MAP2.get("recancelflag"));

        Map<String,String>APPROVED_CLM_ACNUM_MAP = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_ACNUM","96e792|111111|2020-07-10");
        String regist_num = APPROVED_CLM_ACNUM_MAP.get("regist_num");
        Assert.assertEquals("1",regist_num);

        Map<String,String>APPROVED_CLM_ACNUM_MAP2 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_ACNUM","96e792|111111|2020-08-15");
        String regist_num2 = APPROVED_CLM_ACNUM_MAP2.get("regist_num");
        Assert.assertEquals("1",regist_num2);

        /**
         * 核赔通过金额
         */
        Map<String,String>CLAIM_DWD_APPROVED_CLM_MONY_Map1 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","3d6c5c|2000001");
        Map<String,String>CLAIM_DWD_APPROVED_CLM_MONY_Map2 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWD_APPROVED_CLM_MONY","805f74|2000000");

        String sumpaid1 = CLAIM_DWD_APPROVED_CLM_MONY_Map1.get("sumpaid");
        String sumpaid2 = CLAIM_DWD_APPROVED_CLM_MONY_Map2.get("sumpaid");

        BigDecimal value = new BigDecimal(sumpaid1).add(new BigDecimal(sumpaid2));

        Map<String,String>CLAIM_DWS_APPROVED_CLM_CASHSUM_Map1 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_CASHSUM","96e792|111111|2020-07-10");
        Map<String,String>CLAIM_DWS_APPROVED_CLM_CASHSUM_Map2 = iBaseDao.getRowMap("CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_CASHSUM","96e792|111111|2020-08-15");

        String result_sumpaid1 = CLAIM_DWS_APPROVED_CLM_CASHSUM_Map1.get("sumpaid");
        String result_sumpaid2 = CLAIM_DWS_APPROVED_CLM_CASHSUM_Map2.get("sumpaid");

        BigDecimal result = new BigDecimal(result_sumpaid1).add(new BigDecimal(result_sumpaid2));

        Assert.assertEquals(0,result.compareTo(value));

    }

}
