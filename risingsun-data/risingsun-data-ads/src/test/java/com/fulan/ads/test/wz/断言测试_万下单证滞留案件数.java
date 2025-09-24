package com.fulan.ads.test.wz;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;

import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.ISummaryFollbackService;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl;
import com.fulan.dws.service.impl.SummaryFollbackServiceImpl;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 该指标变为批量指标
 */
/**
 * 万下单证滞留案件数测试
 * wz
 */
//public class 断言测试_万下单证滞留案件数 extends TestBaseWz{
//    private IOffsetService offsetService;
//    protected ISourceRecordStepService sourceRecordStepService;
//    protected PhysicalProcessService physicalProcessService;
//    protected ISummaryAccumulationService summaryAccumulationService;
//    protected ISummaryFollbackService summaryFollbackService;
//    protected ISourceFallbackService sourceFallbackService;
//    protected IPhysicalFallbackService physicalFallbackService;
//    MessageProcessServiceImpl messageProcessService;
//    ScnGenerateServiceImpl scnGenerateService;
//    public 断言测试_万下单证滞留案件数(){
//        offsetService = new OffsetServiceHBaseImpl();
//        sourceRecordStepService= new SourceRecordServiceImpl();
//        physicalProcessService= new PhysicalProcessServiceImpl();
//        summaryAccumulationService=new SummaryAccumulationServiceImpl();
//        summaryFollbackService=new SummaryFollbackServiceImpl();
//        sourceFallbackService=new SourceFallbackServiceImpl();
//        physicalFallbackService=new PhysicalFallbackServiceImpl();
//        messageProcessService = new MessageProcessServiceImpl();
//        scnGenerateService = new ScnGenerateServiceImpl();
//    }
//
//
//
//    public static String systemCode="CLMBUSI";
//    public static String physicalTableName="CLAIM_DWD_RP_CLM_UNCOLLECT_SUM";
//    public static String dwsTableNmae="CLAIM_DWS_RP_CLM_LESS10K_ACNUM";
//    static {
//        System.setProperty("env","local");
//    }
//
//    @Test
//    public void 冒烟测试_0001_万下单证滞留案件数_数据PRPLREGIST正常入ODS库测试(){
//        /**
//         *1.准备测试数据
//         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
//         */
//        String[] testDateFileName ={
//                "冒烟测试_0001_万下单证滞留案件数_数据PRPLREGIST正常入ODS库测试.json",
//                "冒烟测试_0002_万下单证滞留案件数_数据PRPLCLAIM正常入ODS库测试.json",
//                "冒烟测试_0003_万下单证滞留案件数_数据PRPLACCIDENTCASERELATED正常入ODS库测试.json",
//                "冒烟测试_0004_万下单证滞留案件数_数据PRPLACCIDENTCERTIFICATE正常入ODS库测试.json",
//                "冒烟测试_0005_万下单证滞留案件数_数据PRPDUSER正常入ODS库测试.json",
//                "冒烟测试_0006_万下单证滞留案件数_数据EDW_PRM_COMPANY_ORGAN正常入ODS库测试.json",
//                "冒烟测试_0007_万下单证滞留案件数_DWD表CLAIM_DWD_RP_CLM_UNCOLLECT_SUM正常入库测试.json",
//                "冒烟测试_0008_大案人伤_数据PRPLCLAIMLOSSITEMS正常入ODS库测试.json",
//                "冒烟测试_0009_大案人伤_数据PRPLPERSON正常入ODS库测试.json",
//                "冒烟测试_0010_大案人伤_数据PRPLCASEGUIDANCEVRIFY正常入ODS库测试.json",
//                "冒烟测试_0011_大案人伤_数据PRPLACCIDENTINFO正常入ODS库测试.json",
//                "冒烟测试_0012_大案人伤_数据PRPLACCIDENTCHECK正常入ODS库测试.json",
//                "冒烟测试_0013_大案人伤_数据T_PUB_POLICY_REGION_CFG正常入ODS库测试.json",
//                "冒烟测试_0016_大案金额_混合险_数据PRPLACCIDENTCHECK正常入ODS库测试.json",
//                "冒烟测试_0016_大案金额_混合险_数据PRPLACCIDENTINFO正常入ODS库测试.json",
//        };
//        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
//        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
//
//        offsetService.batchSaveOffsetDetailInfo(consumerRecords);
//
//
//    }
//
//
//
//}
