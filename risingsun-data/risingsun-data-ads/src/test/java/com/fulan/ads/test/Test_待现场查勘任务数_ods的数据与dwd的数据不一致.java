package com.fulan.ads.test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_待现场查勘任务数_ods的数据与dwd的数据不一致  extends OdsTestBase{
//	待现场查勘数_MAX_T_EDF_TASK.json
//	待现场查勘数_prpduser.json
//	待现场查勘数_prplaccidentcaserelated.json
//	待现场查勘数_PRPLACCIDENTCHECK_V0101_正常.json
//	待现场查勘数_PRPLACCIDENTCHECK_V0102_回退.json
//	待现场查勘数_prplregist.json
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	public void test_数据清理(){
		
	}
	
	@Test
	public void test_物理表数据正常入库(){
		test_数据清理();
		/**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
        		"待现场查勘数_MAX_T_EDF_TASK.json",
        		"待现场查勘数_prpduser.json",
        		"待现场查勘数_prplaccidentcaserelated.json",
        		"待现场查勘数_prplregist.json"
        };
        //"核损通过案件_不满足条件的数据入汇总表_PRPLREGIST_V01.json"
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String[] requestDataFileNames={
                "待现场查勘数_PRPLACCIDENTCHECK_V0101_正常.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
	}
	
	@Test
	public void test_物理表数据正常入库_回退(){
		test_数据清理();
		/**
         * 系统号
         */
        String sysCode="CLMBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
        		"待现场查勘数_MAX_T_EDF_TASK.json",
        		"待现场查勘数_prpduser.json",
        		"待现场查勘数_prplaccidentcaserelated.json",
        		"待现场查勘数_prplregist.json"
        };
        //"核损通过案件_不满足条件的数据入汇总表_PRPLREGIST_V01.json"
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        
        String[] requestDataFileNames={
                "待现场查勘数_PRPLACCIDENTCHECK_V0102_回退.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
	}
}
