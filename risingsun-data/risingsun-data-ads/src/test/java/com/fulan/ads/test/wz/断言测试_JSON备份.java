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
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * 万下单证滞留案件数测试
 * wz
 */
public class 断言测试_JSON备份 extends TestBaseWz{
    private IOffsetService offsetService;
    protected ISourceRecordStepService sourceRecordStepService;
    protected PhysicalProcessService physicalProcessService;
    protected ISummaryAccumulationService summaryAccumulationService;
    protected ISummaryFollbackService summaryFollbackService;
    protected ISourceFallbackService sourceFallbackService;
    protected IPhysicalFallbackService physicalFallbackService;
    MessageProcessServiceImpl messageProcessService;
    ScnGenerateServiceImpl scnGenerateService;
    public 断言测试_JSON备份(){
        offsetService = new OffsetServiceHBaseImpl();
        sourceRecordStepService= new SourceRecordServiceImpl();
        physicalProcessService= new PhysicalProcessServiceImpl();
        summaryAccumulationService=new SummaryAccumulationServiceImpl();
        summaryFollbackService=new SummaryFollbackServiceImpl();
        sourceFallbackService=new SourceFallbackServiceImpl();
        physicalFallbackService=new PhysicalFallbackServiceImpl();
        messageProcessService = new MessageProcessServiceImpl();
        scnGenerateService = new ScnGenerateServiceImpl();
    }



    public static String systemCode="CLMBUSI";
    static {
        System.setProperty("env","local");
    }

    @Test
    public void 冒烟测试_正常json备份(){
        String[] testDateFileName ={
                "冒烟测试_正常json备份.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.bakjsonProcess(systemCode,consumerRecords,batchOffsetInfo);
    }
    @Test
    public void 冒烟测试_错误json备份_主键字段为空(){
        String[] testDateFileName ={
                "冒烟测试_错误json备份_主键字段为空.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.bakjsonProcess(systemCode,consumerRecords,batchOffsetInfo);
    }
    @Test
    public void 冒烟测试_错误json备份_系统号为空(){
        String[] testDateFileName ={
                "冒烟测试_错误json备份_系统号为空.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.bakjsonProcess(systemCode,consumerRecords,batchOffsetInfo);
    }


    @Test
    public void 冒烟测试_错误json备份_表名为空(){
        String[] testDateFileName ={
                "冒烟测试_错误json备份_表名为空.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.bakjsonProcess(systemCode,consumerRecords,batchOffsetInfo);
    }

    @Test
    public void 进备份PRPLCLAIMLOSS表(){
        String[] testDateFileName ={
                "冒烟测试_正常json备份.json",
                "万下未决_人_PRPLCLAIMLOSS_PERSON.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.bakjsonProcess(systemCode,consumerRecords,batchOffsetInfo);
    }



}
