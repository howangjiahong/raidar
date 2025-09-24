package com.fulan.ads.test.ly;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

public class SmokeTest_OBD extends TestBase{


    @Test
    public void OBDTest(){

        System.setProperty("env", "local");
        String system = "CLMBUSI";
        String[] testDateFileName = {"OBD清单.json"};

        String system3 = "OBD";
        String[] testDateFileName3 = {"OBD清单.json"};

        String system2 = "YDLPBUSI";
        String[] testDateFileName2 = {"OBD清单.json"};
        List<String> CLMjsonList = super.preapreTestData(system, testDateFileName);
        List<String> OBDjsonList = super.preapreTestData(system3, testDateFileName3);
        List<String> YDLPjsonList = super.preapreTestData(system2, testDateFileName2);

        //cml

        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<ConsumerRecord<String, String>>();
        CLMjsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<String, String>("PL_XS_CLM", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecord);
        });
        MessageProcessServiceImpl clmProcessService = new MessageProcessServiceImpl();
        boolean clm = clmProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());
        consumerRecordList.clear();

        //ydlp
        YDLPjsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecordYDLP = new ConsumerRecord<String, String>("PL_XS_YDLP", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecordYDLP);
        });
        MessageProcessServiceImpl ydlpProcessService = new MessageProcessServiceImpl();
        boolean ydlp = ydlpProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());
        consumerRecordList.clear();

        //obd
        OBDjsonList.forEach(originalMessage -> {
            ConsumerRecord<String, String> consumerRecordOBD = new ConsumerRecord<String, String>("PL_XS_OBD", 1, 1, "111", originalMessage);
            consumerRecordList.add(consumerRecordOBD);
        });
        MessageProcessServiceImpl obdProcessService = new MessageProcessServiceImpl();
        boolean obd = obdProcessService.mainProcess(system, consumerRecordList, super.prepareBatchOffsetInfo());


    }


    public void systemConsumer(){

    }
}
