package com.fulan.ads.test.jdx.ods;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/14 17:58
 * @Description: 员工代码表 ODS 测试
 * @Version: 1.0
 */
public class PRPDUSER_Test extends OdsTestBase {
	ISourceRecordStepService iSourceRecordProcessService = new SourceRecordServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    PhysicalProcessServiceImpl physicalProcessService = new PhysicalProcessServiceImpl();
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    public static String systemCode="CLMBUSI";
    static {
        System.setProperty("env","local");
    }

    /**
     * @Author JiangDexiang
     * @Version  1.0
     * @Date 2020/9/14 15:58
     * @Description 测试prpduser表入ODS
     */
    @Test
    public void test_prpduser_into_ods(){
        String tableName="PRPDUSER";
        String[] testDateFileName ={"JDX_PRPDUSER.json"};
        List<String> testJsonlist = getOriginalMessage(systemCode,testDateFileName);
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(testJsonlist,batchOffsetInfo);

        messageProcessService.mainProcess(systemCode,dependConsumerRecordList,batchOffsetInfo);

        Map<String,String> ods = HbaseOperation.getRowMap(this.getSourceHBaseTableName(systemCode, tableName),"aa8c9f|1100001");

        Map<String,String> indexM = HbaseOperation.getRowMap(this.getIndexMTableName(systemCode, tableName),"aa8c9f|1100001");

        Assert.assertTrue(ods.size()>0);
        Assert.assertTrue(indexM.size()>0);

        Assert.assertEquals("1100001",ods.get("usercode"));
        Assert.assertEquals("张飞虎",ods.get("username"));
        Assert.assertEquals("1100011",ods.get("comcode"));

    }
}
