package com.fulan.ads.test.wz;


import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class 断言测试_测试json格式 extends TestBaseWz{
    private IOffsetService offsetService;
    protected ISourceRecordStepService sourceRecordStepService;
    protected IOriginalMessageService originalMessageService;
    public 断言测试_测试json格式(){
        offsetService = new OffsetServiceHBaseImpl();
        sourceRecordStepService= new SourceRecordServiceImpl();
        originalMessageService=new OriginalMessageServiceImpl();
    }
    public static String systemCode="YDLPBUSI";
    public static String physicalTableName="CLAIM_DWD_RP_CLM_UNCOLLECT_SUM";
    public static String dwsTableNmae="CLAIM_DWS_RP_CLM_LESS10K_ACNUM";
    static {
        System.setProperty("env","local");
    }


    @Test
    public void 断言测试_测试json格式(){
        /**
         *1.准备测试数据
         * 读取 risingsun-data/risingsun-data-ads/src/test/resources/jsondata/wz 路径下的相应系统下的测试文件
         */
        String[] testDateFileName ={"断言测试_待校验json格式的json数据.json"};
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();

        /**
         *2.开始测试 测试功能点
         * 2.1 OriginalMessage对象生成
         * 2.2 OriginalMessage数据保存入库
         * 2.3 sourceRecord数据生成
         * 2.4 sourceRecord保存
         * 不包含 回退
         */
        /**
         * 记录offsetDetail
         */
        offsetService.batchSaveOffsetDetailInfo(consumerRecords);
        /**
         * 创建source数据
         */
        List<OriginalMessage> sourceRecordList =originalMessageService.batchMessageProcess(systemCode, consumerRecords, batchOffsetInfo);


    }
}
