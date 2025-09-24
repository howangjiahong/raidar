package com.fulan.ads.test.wz;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.common.GetColValueFromJson;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.ISummaryFollbackService;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl;
import com.fulan.dws.service.impl.SummaryFollbackServiceImpl;
import com.fulan.dws.util.SummaryTableNameUtil;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.addition.max.MaxPrplcaseguidancevrifyHandler;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.util.SourceTableNameUtil;





import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.metrics.stats.Sum;
import org.junit.Assert;
import org.junit.Test;

import scala.Tuple2;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 大案人伤测试
 * wz
 */
public class 断言测试_大案人伤 extends TestBaseWz{
  
    private IOffsetService offsetService;
    protected ISourceRecordStepService sourceRecordStepService;
    protected PhysicalProcessService physicalProcessService;
    protected ISummaryAccumulationService summaryAccumulationService;
    protected ISummaryFollbackService summaryFollbackService;
    protected ISourceFallbackService sourceFallbackService;
    protected IPhysicalFallbackService physicalFallbackService;
    MessageProcessServiceImpl messageProcessService;
    ScnGenerateServiceImpl scnGenerateService;
    ISourceRecordStepService iSourceRecordProcessService;
    MaxPrplcaseguidancevrifyHandler maxPrplcaseguidancevrifyHandler;

    Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
    protected IOriginalMessageService originalMessageService;
    public 断言测试_大案人伤(){
        
        offsetService = new OffsetServiceHBaseImpl();
        sourceRecordStepService= new SourceRecordServiceImpl();
        physicalProcessService= new PhysicalProcessServiceImpl();
        summaryAccumulationService=new SummaryAccumulationServiceImpl();
        summaryFollbackService=new SummaryFollbackServiceImpl();
        sourceFallbackService=new SourceFallbackServiceImpl();
        physicalFallbackService=new PhysicalFallbackServiceImpl();
        messageProcessService = new MessageProcessServiceImpl();
        scnGenerateService = new ScnGenerateServiceImpl();
        iSourceRecordProcessService = new SourceRecordServiceImpl();
        maxPrplcaseguidancevrifyHandler=new MaxPrplcaseguidancevrifyHandler();
        originalMessageService=new OriginalMessageServiceImpl();
    }


    
    public static String systemCode="CLMBUSI";
    public static String physicalTableName="CLAIM_DWD_RP_LOST_ITEMS";
    public static String dwsTableNmae="CLAIM_DWS_RP_INJURED_ACNUM";
    static {
        System.setProperty("env","local");
    }

    @Test
    public void 冒烟测试_0008_大案人伤_数据PRPLCLAIMLOSSITEMS正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0008_大案人伤_数据PRPLCLAIMLOSSITEMS正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);

        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptRegistno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "id");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptRegistno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptRegistno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("PRPLCLAIMLOSSITEMS",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("I",rowMap.get("operationType"));
        /**
         * 断言index数据是否存在
         */
        String exceptItemid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "itemid");
        String exceptIndex1Rowkey =  Md5Utils.md5(exceptItemid).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptItemid
                +Constants.ROWKEY_DEMILITER
                +Md5Utils.md5(exceptRegistno).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptRegistno
                ;

        boolean index1Exists = HbaseOperation.isExists(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLCLAIMLOSSITEMS_INDEX_1"), exceptIndex1Rowkey,1);
        Assert.assertTrue(index1Exists);
        /**
         * 断言index数据的具体字段值
         */
        Map<String, String> index1RowMap = HbaseOperation.getRowMap(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLCLAIMLOSSITEMS_INDEX_1"), exceptIndex1Rowkey);
        Assert.assertEquals(exceptScn,index1RowMap.get("scn"));
        Assert.assertEquals(exceptIndexmRowkey,index1RowMap.get("source_key"));
        /**
         * 断言index数据是否存在
         */
        String exceptRegistnoIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "registno");
        String exceptIndex2Rowkey =  Md5Utils.md5(exceptRegistnoIndex).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptRegistnoIndex
                +Constants.ROWKEY_DEMILITER
                +Md5Utils.md5(exceptRegistno).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptRegistno
                ;
        boolean index2Exists = HbaseOperation.isExists(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLCLAIMLOSSITEMS_INDEX_2"), exceptIndex2Rowkey,1);
        Assert.assertTrue(index2Exists);
        /**
         * 断言index数据的具体字段值
         */
        Map<String, String> index2RowMap = HbaseOperation.getRowMap(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLCLAIMLOSSITEMS_INDEX_2"), exceptIndex2Rowkey);
        Assert.assertEquals(exceptScn,index2RowMap.get("scn"));
        Assert.assertEquals(exceptIndexmRowkey,index2RowMap.get("source_key"));
    }

    @Test
    public void 冒烟测试_0009_大案人伤_数据PRPLPERSON正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0009_大案人伤_数据PRPLPERSON正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);

        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptClaimno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "itemid");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptClaimno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptClaimno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("PRPLPERSON",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("U",rowMap.get("operationType"));
    }

    /**
     * 此冒烟测试测试涉及max的测试
     */
    @Test
    public void 冒烟测试_0010_大案人伤_数据PRPLCASEGUIDANCEVRIFY正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0010_大案人伤_数据PRPLCASEGUIDANCEVRIFY正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptClaimno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "id");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptClaimno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptClaimno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptRegistno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "registno");
        String  exceptMaxRowkey= Md5Utils.md5(exceptRegistno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptRegistno;
        Tuple2<String, String> maxScn = maxPrplcaseguidancevrifyHandler.createMaxScn(sourceRecordList.get(1));
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("PRPLCASEGUIDANCEVRIFY",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("I",rowMap.get("operationType"));
        Assert.assertEquals(exceptMaxRowkey,rowMap.get("max_prplcaseguidancevrify_key"));
        Assert.assertEquals(maxScn._2,rowMap.get("max_prplcaseguidancevrify_scn"));
        /**
         * 断言max表的数据是否存在
         */

        boolean maxExists = HbaseOperation.isExists(sourceRecordList.get(1).getHBaseTableName(), exceptMaxRowkey,1);
        Assert.assertTrue(maxExists);
        /**
         * 断言max的主要字段
         */
        Map<String, String> maxRowMap = HbaseOperation.getRowMap(sourceRecordList.get(1).getHBaseTableName(), exceptMaxRowkey);
        Assert.assertEquals("CLMBUSI_PRPLCASEGUIDANCEVRIFY",maxRowMap.get("source_table"));
        Assert.assertEquals("MAX_PRPLCASEGUIDANCEVRIFY",maxRowMap.get("tableName"));
        Assert.assertEquals("CLMBUSI",maxRowMap.get(Constants.UPD_SYS));
        Assert.assertEquals(exceptIndexmRowkey,maxRowMap.get("source_key"));
        Assert.assertEquals(exceptScn,maxRowMap.get("source_scn"));
        Assert.assertEquals(maxScn._2,maxRowMap.get("scn"));
        Assert.assertEquals(maxScn._1,maxRowMap.get("priority"));


    }

    @Test
    public void 冒烟测试_0011_大案人伤_数据PRPLACCIDENTINFO正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0011_大案人伤_数据PRPLACCIDENTINFO正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);

        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptRegistno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "accidentno");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptRegistno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptRegistno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("PRPLACCIDENTINFO",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("U",rowMap.get("operationType"));
        /**
         * 断言index数据是否存在
         */
        String exceptDamageareaprovinceIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "damageareaprovince");
        String exceptDamageareacityIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "damageareacity");
        String exceptDamageareadistrictIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "damageareadistrict");

        String exceptIndex1Rowkey =  Md5Utils.md5(exceptDamageareaprovinceIndex+exceptDamageareacityIndex+exceptDamageareadistrictIndex).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptDamageareaprovinceIndex
                +Constants.ROWKEY_DEMILITER
                +exceptDamageareacityIndex
                +Constants.ROWKEY_DEMILITER
                +exceptDamageareadistrictIndex
                +Constants.ROWKEY_DEMILITER
                +exceptIndexmRowkey
                ;

        boolean index2Exists = HbaseOperation.isExists(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLACCIDENTINFO_INDEX_1"), exceptIndex1Rowkey,1);
        Assert.assertTrue(index2Exists);
        /**
         * 断言index数据的具体字段值
         */
        Map<String, String> index2RowMap = HbaseOperation.getRowMap(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLACCIDENTINFO_INDEX_1"), exceptIndex1Rowkey);
        Assert.assertEquals(exceptScn,index2RowMap.get("scn"));
        Assert.assertEquals(exceptIndexmRowkey,index2RowMap.get("source_key"));
    }

    @Test
    public void 冒烟测试_0012_大案人伤_数据PRPLACCIDENTCHECK正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0012_大案人伤_数据PRPLACCIDENTCHECK正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);

        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptRegistno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "accidentno");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptRegistno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptRegistno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("PRPLACCIDENTCHECK",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("U",rowMap.get("operationType"));

        /**
         * 断言index数据是否存在
         */
        String exceptCheckercodeIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "checkercode");
        String exceptIndex1Rowkey =  Md5Utils.md5(exceptCheckercodeIndex).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptCheckercodeIndex
                +Constants.ROWKEY_DEMILITER
                +exceptIndexmRowkey
                ;
        boolean index2Exists = HbaseOperation.isExists(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLACCIDENTCHECK_INDEX_1"), exceptIndex1Rowkey,1);
        Assert.assertTrue(index2Exists);
        /**
         * 断言index数据的具体字段值
         */
        Map<String, String> index2RowMap = HbaseOperation.getRowMap(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"PRPLACCIDENTCHECK_INDEX_1"), exceptIndex1Rowkey);
        Assert.assertEquals(exceptScn,index2RowMap.get("scn"));
        Assert.assertEquals(exceptIndexmRowkey,index2RowMap.get("source_key"));


    }

    @Test
    public void 冒烟测试_0013_大案人伤_数据T_PUB_POLICY_REGION_CFG正常入ODS库测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"冒烟测试_0013_大案人伤_数据T_PUB_POLICY_REGION_CFG正常入ODS库测试.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        /**
         * 数据入库
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SourceRecord> sourceRecordList = (List<SourceRecord>)messageProcessService.getProcessResultMap().get("sourceList");

        /**
         * 3.断言 indexm 数据是否存在
         */
        String exceptRegistno = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "org_id");
        String  exceptIndexmRowkey= Md5Utils.md5(exceptRegistno).substring(0,6)+ Constants.ROWKEY_DEMILITER+exceptRegistno;
        boolean indexMExists = HbaseOperation.isExists(sourceRecordList.get(0).getOriMessage().getIndexMTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(indexMExists);

        /**
         * 4.断言 source 数据是否存在
         */
        boolean sourceExists = HbaseOperation.isExists(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey,1);
        Assert.assertTrue(sourceExists);
        /**
         * 5.断言source数据的具体字段值
         */
        String exceptOriginalScn = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "scn");
        String exceptSeqid = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "seqid");
        String exceptPriority = GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "priority");
        String exceptScn = scnGenerateService.createScn_general(exceptOriginalScn, exceptSeqid, exceptPriority)._2;
        Map<String, String> rowMap = HbaseOperation.getRowMap(sourceRecordList.get(0).getHBaseTableName(), exceptIndexmRowkey);
        Assert.assertEquals(exceptScn,rowMap.get("scn"));
        Assert.assertEquals(exceptOriginalScn,rowMap.get("scn_original"));
        Assert.assertEquals(exceptSeqid,rowMap.get("seqid"));
        Assert.assertEquals("CLMBUSI",rowMap.get(Constants.UPD_SYS));
        Assert.assertEquals("T_PUB_POLICY_REGION_CFG",rowMap.get("tableName"));
        Assert.assertEquals("1",rowMap.get("effective"));
        Assert.assertEquals("I",rowMap.get("operationType"));
        /**
         * 断言index数据是否存在
         */
        String exceptProvince_codeIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "province_code");
        String exceptCity_codeIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "city_code");
        String exceptCounty_codeIndex= GetColValueFromJson.getColumnValueFromJson(testJsonlist.get(0), "county_code");

        String exceptIndex1Rowkey =  Md5Utils.md5(exceptProvince_codeIndex+exceptCity_codeIndex+exceptCounty_codeIndex).substring(0, 6)
                + Constants.ROWKEY_DEMILITER
                + exceptProvince_codeIndex
                +Constants.ROWKEY_DEMILITER
                +exceptCity_codeIndex
                +Constants.ROWKEY_DEMILITER
                +exceptCounty_codeIndex
                +Constants.ROWKEY_DEMILITER
                +exceptIndexmRowkey
                ;

        boolean index2Exists = HbaseOperation.isExists(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"T_PUB_POLICY_REGION_CFG_INDEX_1"), exceptIndex1Rowkey,1);
        Assert.assertTrue(index2Exists);
        /**
         * 断言index数据的具体字段值
         */
        Map<String, String> index2RowMap = HbaseOperation.getRowMap(SourceTableNameUtil.getSourceIndexHBaseTableName(systemCode,"T_PUB_POLICY_REGION_CFG_INDEX_1"), exceptIndex1Rowkey);
        Assert.assertEquals(exceptScn,index2RowMap.get("scn"));
        Assert.assertEquals(exceptIndexmRowkey,index2RowMap.get("source_key"));
    }

    /**
     * 该物理表和汇总表已删除
     */
//    @Test
//    public void 冒烟测试_0014_大案人伤_DWD表CLAIM_DWD_RP_LOST_ITEMS正常入库测试(){
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWS_RP_INJURED_ACNUM","4bbd55|RDFA320200000000381984");
//        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_LOST_ITEMS","4bbd55|RDFA320200000000381984|CDDH20200000680322");
////        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","4bbd55|RDFA320200000000381984");
//        /**
//         *1.准备测试数据
//         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
//         */
//        String[] testDateFileName ={"冒烟测试_0001_万下单证滞留案件数_数据PRPLREGIST正常入ODS库测试.json"};
//        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
//        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
//        /**
//         *2.开始测试
//         */
//        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
//        /**
//         * 断言找关系的结果 此处只允许生成待测试物理表的1条物理表数据  主键拼写规则断言
//         */
//        List<SavePhysicalRecordVO> savePhysicalRecordVOList = (List<SavePhysicalRecordVO>) messageProcessService.getProcessResultMap().get("physicalList");
//        List<PersistPhysicalRecord> exceptPhysicalRecordList = new ArrayList<>();
//        for (SavePhysicalRecordVO savePhysicalRecordVO : savePhysicalRecordVOList) {
//            PersistPhysicalRecord persistPhysicalRecord = savePhysicalRecordVO.getSaveAfterIndbRecord();
//            String tableName = persistPhysicalRecord.getTableName();
//            if (tableName.equals(physicalTableName)) {
//                exceptPhysicalRecordList.add(persistPhysicalRecord);
//            }
//        }
//        Assert.assertTrue(exceptPhysicalRecordList.size()==1);
//        PersistPhysicalRecord exceptPhysicalRecord = exceptPhysicalRecordList.get(0);
//        String registno = exceptPhysicalRecord.getColumnValue("registno");
//        String itemid = exceptPhysicalRecord.getColumnValue("itemid");
//        String  exceptPhysicalRowkey= Md5Utils.md5(registno).substring(0,6)+ Constants.ROWKEY_DEMILITER+registno +Constants.ROWKEY_DEMILITER+itemid;
//        Assert.assertEquals(exceptPhysicalRowkey,exceptPhysicalRecord.getRowkey());
//        /**
//         * 断言dwd层的明细数据是否存在
//         */
//        String exceptPhysicalRecordRowkey = exceptPhysicalRecord.getRowkey();
//        boolean exists = HbaseOperation.isExists(PhysicalTableNameUtil.getPhysicalHBaseTableName(physicalTableName), exceptPhysicalRecordRowkey, 1);
//        Assert.assertTrue(exists);
//        /**
//         * 断言dwd层的技术字段
//         */
//        Map<String, String> columnMapInHbase = HbaseOperation.getRowMap(PhysicalTableNameUtil.getPhysicalHBaseTableName(physicalTableName), exceptPhysicalRecordRowkey);
//        Assert.assertEquals("PRPLREGIST",columnMapInHbase.get("etl_req_tb"));
//        Assert.assertEquals("A000016002275360000001645462",columnMapInHbase.get("scn_tab_clmbusi_max_prplcaseguidancevrify_max_prplcaseguidancevrify"));
//        Assert.assertEquals("A000146313225901890000605198",columnMapInHbase.get("scn_tab_clmbusi_prpduser_prpduser"));
//        Assert.assertEquals("A000146313194649820000009479",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
//        Assert.assertEquals("A000146313979582560001338510",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
//        Assert.assertEquals("A000146313979301560001330608",columnMapInHbase.get("scn_tab_clmbusi_prplaccidentinfo_prplaccidentinfo"));
//        Assert.assertEquals("A000146313979767550001344632",columnMapInHbase.get("scn_tab_clmbusi_prplclaimlossitems_prplclaimlossitems"));
//        Assert.assertEquals("A000146313980873200001363399",columnMapInHbase.get("scn_tab_clmbusi_prplperson_prplperson"));
//        Assert.assertEquals("A000146313194557360000005629",columnMapInHbase.get("scn_tab_clmbusi_prplregist_prplregist"));
//        Assert.assertEquals("A000146313194557360000005629|A000146313979767550001344632|A000146313980873200001363399|A000016002275360000001645462|A000146313194649820000009479|A000146313979301560001330608|A000146313979582560001338510|A000146313225901890000605198|",columnMapInHbase.get("target_scn_claim_dwd_rp_lost_items_1"));
//
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_max_prplcaseguidancevrify_max_prplcaseguidancevrify"));
//        Assert.assertEquals("fa75e4|6201120015",columnMapInHbase.get("sk_tab_clmbusi_prpduser_prpduser"));
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentcaserelated_prplaccidentcaserelated"));
//        Assert.assertEquals("f47db4|G202008190000000000052",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"));
//        Assert.assertEquals("f47db4|G202008190000000000052",columnMapInHbase.get("sk_tab_clmbusi_prplaccidentinfo_prplaccidentinfo"));
//        Assert.assertEquals("22c2f7|2540f75a89944f27acd179e76ef40c6d",columnMapInHbase.get("sk_tab_clmbusi_prplclaimlossitems_prplclaimlossitems"));
//        Assert.assertEquals("fadc70|CDDH20200000680322",columnMapInHbase.get("sk_tab_clmbusi_prplperson_prplperson"));
//        Assert.assertEquals("4bbd55|RDFA320200000000381984",columnMapInHbase.get("sk_tab_clmbusi_prplregist_prplregist"));
//
//        Assert.assertEquals("CLMBUSI",columnMapInHbase.get("src_sys"));
//        Assert.assertEquals("CLMBUSI",columnMapInHbase.get(Constants.UPD_SYS));
//        Assert.assertEquals("1",columnMapInHbase.get("summery_sign_s1s_claim_dws_rp_injured_acnum_s1s_4bbd55|RDFA320200000000381984"));
//        Assert.assertEquals("lost_num",columnMapInHbase.get("summery_sign_s1s_claim_dws_rp_injured_acnum_s1s_4bbd55|RDFA320200000000381984_s1s_name"));
//        Assert.assertEquals("1",columnMapInHbase.get("summery_sign_s1s_claim_dws_rp_injured_acnum_s1s_4bbd55|RDFA320200000000381984_s1s_value"));
//
//
//        /**
//         * 断言dwd层的业务字段
//         */
//        Assert.assertEquals("1",columnMapInHbase.get("prplperson_num"));
//        Assert.assertEquals("RDFA320200000000381984",columnMapInHbase.get("registno"));
//        Assert.assertEquals("2020-08-24 15:26:14",columnMapInHbase.get("report_time"));
//        Assert.assertEquals("2020-08-24",columnMapInHbase.get("reportdate"));
//        Assert.assertEquals("15:26:14",columnMapInHbase.get("reporthour"));
//        Assert.assertEquals("1",columnMapInHbase.get("casetp"));
//        Assert.assertEquals("35010000",columnMapInHbase.get("report_comcode"));
//        Assert.assertEquals("2020-09-12 15:01:19",columnMapInHbase.get("damage_time"));
//        Assert.assertEquals("2020-09-12",columnMapInHbase.get("damagestartdate"));
//        Assert.assertEquals("15:01:19",columnMapInHbase.get("damagestarthour"));
//        Assert.assertEquals("6201120015",columnMapInHbase.get("survey_user_code"));
//        Assert.assertEquals("陈伟虹",columnMapInHbase.get("survey_user_name"));
//        Assert.assertEquals("36010111",columnMapInHbase.get("survey_user_comcode"));
//        Assert.assertEquals("CDDH20200000680322",columnMapInHbase.get("itemid"));
//        Assert.assertEquals("2020-09-16 11:38:56",columnMapInHbase.get("submit_time"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode"));
//        Assert.assertEquals("",columnMapInHbase.get("comname"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode1"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode2"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode3"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode4"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode5"));
//        Assert.assertEquals("",columnMapInHbase.get("comcode6"));
//        Assert.assertEquals("",columnMapInHbase.get("comname1"));
//        Assert.assertEquals("",columnMapInHbase.get("comname2"));
//        Assert.assertEquals("",columnMapInHbase.get("comname3"));
//        Assert.assertEquals("",columnMapInHbase.get("comname4"));
//        Assert.assertEquals("",columnMapInHbase.get("comname5"));
//        Assert.assertEquals("",columnMapInHbase.get("comname6"));
//        /**
//         * 断言dws层数据是否存在
//         */
//        String  exceptDwsRowkey= Md5Utils.md5(registno).substring(0,6)+ Constants.ROWKEY_DEMILITER+registno;
//        boolean dwsIsExists = HbaseOperation.isExists(SummaryTableNameUtil.getSummaryHBaseTableName(dwsTableNmae), exceptDwsRowkey,1);
//        Assert.assertTrue(dwsIsExists);
//        /**
//         * 断言dws层数据的具体字段
//         */
//        Map<String, String> dwsColumnMap = HbaseOperation.getRowMap(SummaryTableNameUtil.getSummaryHBaseTableName(dwsTableNmae), exceptDwsRowkey);
//        Assert.assertEquals("RDFA320200000000381984",dwsColumnMap.get("registno"));
//        Assert.assertEquals("2020-08-24",dwsColumnMap.get("report_time"));
//        Assert.assertEquals("",dwsColumnMap.get("comcode"));
//        Assert.assertEquals("1",dwsColumnMap.get("lost_num"));
//
//        /**
//         * 验证 dws回写到dws的验证 案件明细表 CLAIM_DWD_RP_INFO
//         */
//        Map<String, String> rowMap = HbaseOperation.getRowMap(PhysicalTableNameUtil.getPhysicalHBaseTableName("CLAIM_DWD_RP_INFO"), exceptDwsRowkey);
//        Assert.assertTrue(rowMap.size()>0);
//        Assert.assertEquals("1",rowMap.get("lost_num"));
//        Assert.assertTrue(rowMap.get("etl_upd_dttm").compareTo(dwsColumnMap.get("etl_upd_dttm"))>0);
//
//
//        /**
//         * 验证 dws回写到dws的验证 案件明细表 CLAIM_DWD_RP_DETAIL_INFO
//         */
//        Map<String, String> rowMap2 = HbaseOperation.getRowMap(SummaryTableNameUtil.getSummaryHBaseTableName("CLAIM_DWD_RP_DETAIL_INFO"), exceptDwsRowkey);
//        Assert.assertTrue(rowMap2.size()>0);
//        Assert.assertEquals("1",rowMap2.get("loss_person_num"));
//        Assert.assertTrue(rowMap2.get("etl_upd_dttm").compareTo(dwsColumnMap.get("etl_upd_dttm"))>0);
//
//
//    }

}
