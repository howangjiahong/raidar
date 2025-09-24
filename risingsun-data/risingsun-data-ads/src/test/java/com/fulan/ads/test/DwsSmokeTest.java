package com.fulan.ads.test;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.kafka.constants.KafkaEnvConstant;
import com.fulan.ods.source.service.ISourceRecordProcessService;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.util.ReadJsonFileUtil;




import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/7 9:45
 * @Description: 汇总层测试
 * @Version: 1.0
 */
public class DwsSmokeTest extends TestBase {

	ISourceRecordStepService iSourceRecordProcessService = new SourceRecordServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    PhysicalProcessServiceImpl physicalProcessService = new PhysicalProcessServiceImpl();
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    public static String systemCode="CLMBUSI";
    static {
        System.setProperty("env","local");
    }

    @Test
    public void test_smoke(){

//        String[] testDateFileName ={"CLAIM_DWD_APPROVED_CARINFO.json"};
//        List<String> testJsonlist = super.preapreTestData(systemCode, testDateFileName);
//
//        messageProcessService.mainProcess(systemCode,super.prepareConsumerRecordList(testJsonlist),super.prepareBatchOffsetInfo());


//        Map<String,String> dwsResult = HbaseOperation.getRowMap("LP_DWS:CLAIM_DWS_APPROVED_CARNUM","0fce08|d89f3a35931c386956c1a402a8e09941|2020-09-10 00:00:00");
//        Map<String,String> phyResult = HbaseOperation.getRowMap("LP_DWD:CLAIM_DWD_APPROVED_CARINFO","191f5d|bus00000001|d89f3a35931c386956c1a402a8e09941");
//        PrintLogUtil.printLog(Thread.currentThread().getName() + " :" +dwsResult.get("task_num"));
//        Assert.assertEquals(dwsResult.get("premium"),"46792500");
//        Assert.assertEquals(phyResult.get("a_premium"),"4679.25");
//        Assert.assertEquals(dwsResult.get("premium"),"2019-02-19");
//        Assert.assertEquals(phyResult.get("a_time"),"2019-02-19");
//        Assert.assertEquals(phyResult.get("summery_sign_dws_pl_original_premium_muded_sum"),"1");
//        Assert.assertEquals(phyResult.get("summery_sign_dws_pl_original_premium_up_sum"),"1");

    }




}
