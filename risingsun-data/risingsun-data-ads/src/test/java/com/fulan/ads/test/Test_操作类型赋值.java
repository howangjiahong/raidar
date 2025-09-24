package com.fulan.ads.test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_操作类型赋值 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"PRPLREGIST","001284|RDFA720200000000031938"},
				{"MAX_T_EDF_TASK","001284|RDFA720200000000031938"},
				{"MAX_T_EDF_TASK_INBOX","5ba097|8000860832"},
				{"T_EDF_TASK","f31521|200015753"},
				{"PRPLACCIDENTCASERELATED","001284|RDFA720200000000031938"},
				{"PRPLACCIDENTINFO","c773dc|G202011270000000006601"},
				{"PRPLACCIDENTCHECK","c773dc|G202011270000000006601"},
				{"",""},
				{"",""},
				{"",""}	
		};
		String[][] source_index={
				{"PRPLACCIDENTCASERELATED_INDEX_1","c773dc|G202011270000000006601|001284|RDFA720200000000031938"},
				{"PRPLACCIDENTINFO_INDEX_1","ed747f|360000|360100|360123|c773dc|G202011270000000006601"},
				{"PRPLACCIDENTCHECK_INDEX_1","5ba097|8000860832|c773dc|G202011270000000006601"},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}	
		};
		String[][] dws_dwd={
				{"CLAIM_DWD_RP_DETAIL_INFO","001284|RDFA720200000000031938"},
				{"CLAIM_DWD_APPROVED_UNADJUSTED","001284|RDFA720200000000031938"},
				{"CLAIM_DWD_USER_REGIST_CHECK","5ba097|8000860832|RDFA720200000000031938"},
				{"CLAIM_DWD_RP_WAITING_DETAIL","001284|RDFA720200000000031938"},
				{"CLAIM_DWS_OCCUR_RP_DAY_NUM","f9b866|2020-11-27|360123"},
				{"",""},
				{"",""},
				{"",""}	
		};
		
		
		String sysCode1="YDLPBUSI";
		String[][] indexM1={
				{"MC_SURVEY_USER_SIGN_LOG","709d02|879590"},
				{"MAX_MC_SURVEY_USER_SIGN_LOG","5ba097|8000860832"},
				{"",""},
				{"",""},
				{"",""}	
		};
		String[][] source_index1={
				{"MC_SURVEY_USER_SIGN_LOG_INDEX_1","5ba097|8000860832|709d02|879590"},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}	
		};
		String[][] dws_dwd1={
				{"",""},
				{"",""},
				{"",""}	
		};
		this.delete(indexM, source_index, dws_dwd, indexM1, source_index1, dws_dwd1);
	}
	@Test
	public void test_操作类型赋值(){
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
        		"操作类型赋值_PRPLREGIST_V1.json",
        		
        		"操作类型赋值_PRPLACCIDENTCASERELATED_V1.json",
        		"操作类型赋值_PRPLACCIDENTINFO_V1.json",
        		"操作类型赋值_PRPLACCIDENTCHECK_V1.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="001284|RDFA720200000000031938";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        
        
        String[] requestDataFileNames={
        		"操作类型赋值_max_mc_survey_user_sign_log.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String[] requestDataFileNames1={
        		"操作类型赋值_T_EDF_TASK_V1.json"
        };
        sysCode="CLMBUSI";
        List<String> requestOriginalMessageList1=getOriginalMessage(sysCode,requestDataFileNames1);
        List<ConsumerRecord<String,String>> requestConsumerRecordList1=createKAFKARecordList(requestOriginalMessageList1,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList1,batchOffsetInfo);
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="001284|RDFA720200000000031938";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
	}
}
