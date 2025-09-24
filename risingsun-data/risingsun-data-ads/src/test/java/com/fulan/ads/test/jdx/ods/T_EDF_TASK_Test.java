package com.fulan.ads.test.jdx.ods;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.ads.test.wz.TestBase;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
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
 * @Description: 工作流任务表测试
 * @Version: 1.0
 */
public class T_EDF_TASK_Test extends OdsTestBase {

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
     * @Description 测试t_edf_task表入ODS
     */
    @Test
    public void test_t_edf_task_into_ods(){
        String[] testDateFileName ={"JDX_T_EDF_TASK.json"};
        List<String> testJsonlist = getOriginalMessage(systemCode,testDateFileName);
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(testJsonlist,batchOffsetInfo);
        String tableName = "T_EDF_TASK";
//        IBaseDao baseDao=new BaseHBaseDaoImpl();
//        String deleteTableName=this.getSourceIndexHBaseTableName(systemCode, tableName+"_INDEX_1");
//        String deleteRowkey="e2a6a1|100001|4c68ce|00001";
//        baseDao.deleteRow(deleteTableName, deleteRowkey);

        messageProcessService.mainProcess(systemCode,dependConsumerRecordList,batchOffsetInfo);


        Map<String,String> ods = HbaseOperation.getRowMap(this.getSourceHBaseTableName(systemCode, tableName),"4c68ce|00001");

        Map<String,String> indexM = HbaseOperation.getRowMap(this.getIndexMTableName(systemCode, tableName),"4c68ce|00001");

        Map<String,String> index1 = HbaseOperation.getRowMap(this.getSourceIndexHBaseTableName(systemCode, tableName+"_INDEX_1"),"e2a6a1|100001|4c68ce|00001");

        Map<String,String> index2 = HbaseOperation.getRowMap(this.getSourceIndexHBaseTableName(systemCode, tableName+"_INDEX_2"),"191f5d|bus00000001|4c68ce|00001");

        Map<String,String> index3 = HbaseOperation.getRowMap(this.getSourceIndexHBaseTableName(systemCode, tableName+"_INDEX_3"),"aa8c9f|1100001|4c68ce|00001");


        Assert.assertTrue(ods.size()>0);
        Assert.assertTrue(indexM.size()>0);
        Assert.assertTrue(index1.size()>0);
        Assert.assertTrue(index2.size()>0);
        Assert.assertTrue(index3.size()>0);

        Assert.assertEquals("bus00000001",ods.get("businesskey"));
        Assert.assertEquals("100001",ods.get("registno"));
        Assert.assertEquals("皖77N01",ods.get("licenseno"));
        Assert.assertEquals("皖77N01",ods.get("vfield34"));
        Assert.assertEquals("2020-05-05 00:00:00",ods.get("starttime"));
        Assert.assertEquals("1100001",ods.get("inbox"));
        Assert.assertEquals("CarLossApproval",ods.get("taskcatalog"));
        Assert.assertEquals("0",ods.get("cancel"));
        Assert.assertEquals("00001",ods.get("taskid"));

    }
}
