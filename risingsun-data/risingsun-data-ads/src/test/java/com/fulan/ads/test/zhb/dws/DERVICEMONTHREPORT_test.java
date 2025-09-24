package com.fulan.ads.test.zhb.dws;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.ScnGenerateServiceImpl;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
//import com.sun.tools.internal.ws.wsdl.document.soap.SOAPUse;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class DERVICEMONTHREPORT_test extends OdsTestBase {

    ISourceRecordStepService iSourceRecordProcessService = new SourceRecordServiceImpl();
    ScnGenerateServiceImpl scnGenerateService = new ScnGenerateServiceImpl();
    PhysicalProcessServiceImpl physicalProcessService = new PhysicalProcessServiceImpl();
    MessageProcessServiceImpl messageProcessService = new MessageProcessServiceImpl();
    public static String systemCode="OBD";
    static {
        System.setProperty("env","local");
    }

    @Test
    public void test() {
        //String tableName="DERVICEMONTHREPORT";
        long stratTime = System.currentTimeMillis();
        String[] testDateFileName ={"4.json"};
        List<String> testJsonlist = getOriginalMessage(systemCode,testDateFileName);
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(testJsonlist,batchOffsetInfo);
        System.out.println(dependConsumerRecordList);
        System.out.println(batchOffsetInfo);

        messageProcessService.mainProcess(systemCode, dependConsumerRecordList, batchOffsetInfo);
        System.out.println("执行完成"+ (System.currentTimeMillis() - stratTime)/1000/60 + "S");

    }
}
