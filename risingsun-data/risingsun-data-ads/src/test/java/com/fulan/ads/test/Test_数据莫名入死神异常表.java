package com.fulan.ads.test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_数据莫名入死神异常表  extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	protected ISourceRecordStepService sourceRecordStepService= new SourceRecordServiceImpl();
	protected PhysicalProcessService physicalProcessService= new PhysicalProcessServiceImpl();
	@Test
	public void test_数据莫名入死神异常表(){
		//Test_待现场查勘任务数_V04_数据正向入库_数据回退 testDemo=new Test_待现场查勘任务数_V04_数据正向入库_数据回退();
		//testDemo.test_物理表入库_CLAIM_DWD_RP_WAITING_DETAIL_从属表入库();
		
		/**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        String[] dependDataFileNames={
        		"CLMBUSI_数据莫名入死神异常表_V01.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
	}
}
