package com.fulan.ads.test.wz;


import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.service.impl.MessageProcessServiceImpl_v2;
import com.fulan.ads.test.common.GetColValueFromJson;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.dwd.model.PersistPhysicalRecord;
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
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.addition.max.MaxPrplcaseguidancevrifyHandler;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.util.SourceTableNameUtil;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
public class 断言测试_待现场查勘 extends TestBaseWz{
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
    public 断言测试_待现场查勘(){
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
    public void 带现场查勘测试(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={
//                "待现场查勘_1.json",
//                "待现场查勘_2.json",
//                "待现场查勘_3.json",
                "待现场查勘_4.json",
//                "待现场查勘_5.json"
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
    public void 带现场查勘测试_回退(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={
                "待现场查勘_4.json"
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
