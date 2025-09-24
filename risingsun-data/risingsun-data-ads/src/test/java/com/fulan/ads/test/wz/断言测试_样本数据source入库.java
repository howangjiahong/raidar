package com.fulan.ads.test.wz;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class 断言测试_样本数据source入库 extends TestBaseWz{
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    @Test
    public void 冒烟测试_样本数据测试(){
        String systemCode="YDLPBUSI";
        String[] testDateFileName ={
                "样本数据.json"
        };
        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
        List<ConsumerRecord<String, String>> consumerRecords = super.prepareConsumerRecordList(testJsonlist);
        Map<String, String> batchOffsetInfo = super.prepareBatchOffsetInfo();
        messageProcessService.mainProcess(systemCode,consumerRecords,batchOffsetInfo);

    }
}
