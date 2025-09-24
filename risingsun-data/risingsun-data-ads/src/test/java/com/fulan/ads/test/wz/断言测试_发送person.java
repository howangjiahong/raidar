package com.fulan.ads.test.wz;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.ISummaryFollbackService;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl;
import com.fulan.dws.service.impl.SummaryFollbackServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.addition.max.MaxPrplcaseguidancevrifyHandler;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * 大案人伤测试
 * wz
 */
public class 断言测试_发送person extends TestBaseWz{
    private IOffsetService offsetService;
    protected ISourceRecordStepService sourceRecordStepService;
    protected PhysicalProcessService physicalProcessService;
    protected ISummaryAccumulationService summaryAccumulationService;
    protected ISummaryFollbackService summaryFollbackService;
    protected ISourceFallbackService sourceFallbackService;
    protected IPhysicalFallbackService physicalFallbackService;
    MessageProcessServiceImpl messageProcessService;
    ScnGenerateServiceImpl scnGenerateService;
    ISourceRecordProcessService iSourceRecordProcessService;
    MaxPrplcaseguidancevrifyHandler maxPrplcaseguidancevrifyHandler;

    Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
    public 断言测试_发送person(){
        offsetService = new OffsetServiceHBaseImpl();
        sourceRecordStepService= new SourceRecordServiceImpl();
        physicalProcessService= new PhysicalProcessServiceImpl();
        summaryAccumulationService=new SummaryAccumulationServiceImpl();
        summaryFollbackService=new SummaryFollbackServiceImpl();
        sourceFallbackService=new SourceFallbackServiceImpl();
        physicalFallbackService=new PhysicalFallbackServiceImpl();
        messageProcessService = new MessageProcessServiceImpl();
        scnGenerateService = new ScnGenerateServiceImpl();

        maxPrplcaseguidancevrifyHandler=new MaxPrplcaseguidancevrifyHandler();
    }


    
    public static String systemCode="CLMBUSI";
    public static String physicalTableName="CLAIM_DWD_RP_WAITING_DETAIL";
    static {
        System.setProperty("env","local");
    }

    @Test
    public void 发送person_案件不存在(){
        HbaseOperation.deleteRow("CB_ZYY_ZHLP:CLAIM_DWD_RP_DETAIL_INFO","002885|RDFA320200000017650010");
        HbaseOperation.deleteRow("CB_ZJC:CLMBUSI_PRPLREGIST","002885|RDFA320200000017650010");
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={
                "发送person_PRPLCLAIMLOSSITEMS.json",
                "发送person_person.json",
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        /**
         *2.开始测试
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SavePhysicalRecordVO> savePhysicalRecordVOList = (List<SavePhysicalRecordVO>) messageProcessService.getProcessResultMap().get("physicalList");

    }



    @Test
    public void 发送案件_person存在(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={
                "发送person_PRPLREGIST.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        /**
         *2.开始测试
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SavePhysicalRecordVO> savePhysicalRecordVOList = (List<SavePhysicalRecordVO>) messageProcessService.getProcessResultMap().get("physicalList");

    }

    @Test
    public void 发送person_案件存在(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={
                "发送person_person.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        /**
         *2.开始测试
         */
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);
        List<SavePhysicalRecordVO> savePhysicalRecordVOList = (List<SavePhysicalRecordVO>) messageProcessService.getProcessResultMap().get("physicalList");

    }

}
