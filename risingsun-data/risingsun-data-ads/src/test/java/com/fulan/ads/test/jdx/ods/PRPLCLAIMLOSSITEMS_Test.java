package com.fulan.ads.test.jdx.ods;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.util.PrintLogUtil;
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
 * @Date: 2020/9/14 15:53
 * @Description: 案件与损失标的关联关系表测试
 * @Version: 1.0
 */
public class PRPLCLAIMLOSSITEMS_Test extends OdsTestBase {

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
     * @Description 测试prplclaimlossitems表入ODS
     */
    @Test
    public void test_prplclaimlossitems_into_ods(){
        String[] testDateFileName ={"JDX_PRPLCLAIMLOSSITEMS.json"};
        List<String> testJsonlist = getOriginalMessage(systemCode,testDateFileName);
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(testJsonlist,batchOffsetInfo);

        messageProcessService.mainProcess(systemCode,dependConsumerRecordList,batchOffsetInfo);


        String tableName = "PRPLCLAIMLOSSITEMS";
        Map<String,String> ods = HbaseOperation.getRowMap(this.getSourceHBaseTableName(systemCode, tableName),"da2922|0000001");

        Map<String,String> indexM = HbaseOperation.getRowMap(this.getIndexMTableName(systemCode, tableName),"da2922|0000001");
        Map<String,String> index1 = HbaseOperation.getRowMap(this.getSourceIndexHBaseTableName(systemCode, tableName+ "_INDEX_1"),"e713ec|21310001|da2922|0000001");
        Map<String,String> index2 = HbaseOperation.getRowMap(this.getSourceIndexHBaseTableName(systemCode, tableName+ "_INDEX_2"),"e2a6a1|100001|da2922|0000001");

        Assert.assertTrue(ods.size()>0);
        Assert.assertTrue(indexM.size()>0);
        Assert.assertTrue(index1.size()>0);
        Assert.assertTrue(index2.size()>0);

        Assert.assertEquals("bus00000001",ods.get("lossapprovalid"));
        Assert.assertEquals("1000.98",ods.get("sumlossapproval"));
        Assert.assertEquals("100001",ods.get("registno"));
        Assert.assertEquals("0000001",ods.get("id"));
        Assert.assertEquals("21310001",ods.get("itemid"));

    }
}
