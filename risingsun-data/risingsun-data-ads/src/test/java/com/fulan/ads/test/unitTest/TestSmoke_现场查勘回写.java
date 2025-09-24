package com.fulan.ads.test.unitTest;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;
import java.util.List;
import java.util.Map;

/**
 * @CLASSNAME TestSmoke_现场查勘回写
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/12 14:05
 * @VSERSION 1.0
 **/
public class TestSmoke_现场查勘回写  extends OdsTestBase {
    @Test
    public void test_现场查勘回写(){
        /**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "ZHLP_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
                "CLMBUSI_待现场查勘任务数回写.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    }

}
