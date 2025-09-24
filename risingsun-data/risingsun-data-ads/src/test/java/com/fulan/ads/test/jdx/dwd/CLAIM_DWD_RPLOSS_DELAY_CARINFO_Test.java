package com.fulan.ads.test.jdx.dwd;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.constants.Constants;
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
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/14 19:33
 * @Description: 物理表入库测试
 * @Version: 1.0
 */
public class CLAIM_DWD_RPLOSS_DELAY_CARINFO_Test extends OdsTestBase {
	ISourceRecordStepService iSourceRecordProcessService = new SourceRecordServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    PhysicalProcessServiceImpl physicalProcessService = new PhysicalProcessServiceImpl();
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    public static String systemCode="CLMBUSI";
    static {
        System.setProperty("env","local");
    }

    @Before
    public void delete(){
        HbaseOperation.deleteRow(Constants.DEST_PARTION+"CLAIM_DWD_RPLOSS_DELAY_CARINFO","191f5d|bus00000001");
    }
    /**
     * @Author JiangDexiang
     * @Version  1.0
     * @Date 2020/9/14 15:58
     * @Description 测试入DWD
     */
    @Test
    public void test_dwd_into_dwd(){
        String[] testDateFileName ={"JDX_T_EDF_TASK.json","JDX_PRPLCARLOSSAPPROVAL.json"};
        List<String> testJsonlist = getOriginalMessage(systemCode,testDateFileName);
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(testJsonlist,batchOffsetInfo);

        messageProcessService.mainProcess(systemCode,dependConsumerRecordList,batchOffsetInfo);
        //physicalProcessService.dwdMainProcess(systemCode,dependConsumerRecordList,batchOffsetInfo);

        Map<String,String> dwd = HbaseOperation.getRowMap(Constants.DEST_PARTION+"CLAIM_DWD_RPLOSS_DELAY_CARINFO","191f5d|bus00000001");

        Assert.assertTrue(dwd.size()>0);

        Assert.assertEquals("1100011",dwd.get("comcode"));
        Assert.assertEquals("bus00000001",dwd.get("businesskey"));
        Assert.assertEquals("1",dwd.get("casetp"));

        Assert.assertEquals("1100001",dwd.get("task_user_code"));
        Assert.assertEquals("皖77N01/皖77N01",dwd.get("licenseno"));
        Assert.assertEquals("100001",dwd.get("registno"));

    }
}
