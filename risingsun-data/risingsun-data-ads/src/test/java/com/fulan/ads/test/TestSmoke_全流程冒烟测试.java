package com.fulan.ads.test;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.IDataStepProcessService;
import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.kafka.dao.impl.OffsetDaoImpl;
import com.fulan.ods.message.dao.impl.MessageErrMessagesHBaseDaoImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.unitTest.OdsTestBase;




public class TestSmoke_全流程冒烟测试 extends OdsTestBase{
	
	IBaseDao baseDao=new BaseHBaseDaoImpl();
	MessageProcessServiceImpl messageProcessServiceImpl=new MessageProcessServiceImpl();
	@Test
    public void test_核赔通过案件数(){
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
                "CLMBUSI_核赔通过案件数.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        //iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);
    }
	@Test
	public void test_物理表入库_插入主表_生产物理数据(){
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
				//"SYS0001_T1_PA_PL_POLICY_L_全流程测试_V01.json"
				"SYS0001_T1_PUB_REVISION_INFO_全流程测试_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
//		iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

	}
	@Test
	public void test_物理表入库(){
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
				"SYS0001_EDW_PRM_COMPANY_ORGAN_全流程测试_V01.json",
				"SYS0001_PRD_INSURERISK_OLD_全流程测试_V01.json",
				"SYS0001_T1_PA_PL_POLICY_ELEMENT_L_全流程测试_V01.json",
				"SYS0001_T1_PUB_REVISION_INFO_全流程测试_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

	}
	
	@Test
	public void test_单条数据_正常保存message(){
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
			"SYS0001_EDW_PRM_COMPANY_ORGAN_全流程测试_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

		
		List<OriginalMessage> messageList=this.createOrigialMessage(sysCode, dependOriginalMessageList, batchOffsetInfo);
		OriginalMessage oriMessage=messageList.get(0);
		Map<String,String> resultMap=baseDao.getRowMapByRowkey(oriMessage.getIndexMTableName(), oriMessage.getIndexMRowkey());
		MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
	}
	@Test
	public void test_单条数据_表需要_主键为空(){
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
			"SYS0001_EDW_PRM_COMPANY_ORGAN_需要的表_主键字段为空_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

		
		/**
		 * 数据校验 offsetDetail表的写入
		 */
		OffsetDaoImpl offsetDaoImpl=new OffsetDaoImpl();
		Map<String, String> offsetDetailMap=offsetDaoImpl.getRowMapByRowkey(offsetDaoImpl.getOffsetDetailTable(), "8dc684|1|999|cx_TEST");
		MatcherAssert.assertThat(offsetDetailMap.size(),Matchers.is(0));
		
		/**
		 * message异常表的校验
		 */
		MessageErrMessagesHBaseDaoImpl messageErrMessagesHBaseDaoImpl=new MessageErrMessagesHBaseDaoImpl();
		OriginalMessage message=new OriginalMessage(sysCode,dependOriginalMessageList.get(0),offsetDetailMap,"1");
		offsetDetailMap=offsetDaoImpl.getRowMapByRowkey(Constants.MESSAGE_EXCEPTION_TABLE,message.getExceptionRowkey());
		MatcherAssert.assertThat(offsetDetailMap.size(),Matchers.not(0));
	}
	@Test
	public void test_单条数据_表不需要(){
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
			"SYS0001_EDW_PRM_COMPANY_ORGAN1_非需要的表_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

		/**
		 * 数据校验 offsetDetail表的写入
		 */
		OffsetDaoImpl offsetDaoImpl=new OffsetDaoImpl();
		Map<String, String> offsetDetailMap=offsetDaoImpl.getRowMapByRowkey(offsetDaoImpl.getOffsetDetailTable(), "8dc684|1|999|cx_TEST");
		MatcherAssert.assertThat(offsetDetailMap.size(),Matchers.is(0));
		/**
		 * message异常表的校验
		 */
		MessageErrMessagesHBaseDaoImpl messageErrMessagesHBaseDaoImpl=new MessageErrMessagesHBaseDaoImpl();
		OriginalMessage message=new OriginalMessage(sysCode,dependOriginalMessageList.get(0),offsetDetailMap,"1");
		offsetDetailMap=offsetDaoImpl.getRowMapByRowkey(Constants.MESSAGE_EXCEPTION_TABLE,message.getExceptionRowkey());
		MatcherAssert.assertThat(offsetDetailMap.size(),Matchers.is(0));
	}
	@Test
	public void test_全流程测试(){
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
			"SYS0001_EDW_PRM_COMPANY_ORGAN_全流程测试_V01.json",
			"SYS0001_PRD_INSURERISK_OLD_全流程测试_V01.json",
			"SYS0001_T1_PA_PL_POLICY_ELEMENT_L_全流程测试_V01.json",
			"SYS0001_T1_PUB_REVISION_INFO_全流程测试_V01.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

		/**
		 * 请求的数据文件名
		 */
		String[] requestDataFileNames={
			"SYS0001_T1_PA_PL_POLICY_L_全流程测试_V01.json",
		};
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
		List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		
	}
	@Test
	public void test(){
		String str="${haha.h}";
		String str2="${haha}";
		System.out.println(str.contains("."));
		System.out.println(str2.contains("."));
	}
	@Test
	public void test_空指针异常(){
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
			"CLMBUSI_空指针异常.json"
		};
		Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
		batchOffsetInfo.put("k_partitionId", "999");
		/**
		 * 依赖数据入库
		 */
		List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
		List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
		//iDataStepProcessService.dataStepProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
    	messageProcessServiceImpl.mainProcess(sysCode, dependConsumerRecordList, batchOffsetInfo);

		
	}
}
