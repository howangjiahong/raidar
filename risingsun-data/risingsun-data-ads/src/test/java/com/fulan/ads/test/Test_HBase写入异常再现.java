package com.fulan.ads.test;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_HBase写入异常再现 extends OdsTestBase {
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		{
			String[][] indexM={
					{"PRPDUSER","04b81d|8000727090"},
					{"PRPLREGIST","b52b76|RDFA320200000017702863"},
					{"T_EDF_TASK","a1d94e|194633675"},
					{"PRPDUSER","900f4e|8000653333"},
					{"T_EDF_TASK","03ea0a|194760292"},
					{"MAX_T_EDF_TASK","22776a|RDFA320200000017710364"},
					{"MAX_T_EDF_TASK_INBOX","900f4e|8000653333"},
					{"",""},
					{"",""}
					
			};
			for(String[] arr1:indexM){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexMName=this.getIndexMTableName(sysCode, tableName);
				String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexMName,rowkey);
				baseDao.deleteRow(sourceName,rowkey);
			}
			String[][] source_index={
					{"PRPDUSER_INDEX_1","965437|33011714|04b81d|8000727090"},
					{"T_EDF_TASK_INDEX_3","04b81d|8000727090|a1d94e|194633675"},
					{"T_EDF_TASK_INDEX_2","2d5c39|G202010150000000003538|a1d94e|194633675"},
					{"T_EDF_TASK_INDEX_1","b52b76|RDFA320200000017702863|a1d94e|194633675"},
					{"T_EDF_TASK_INDEX_3","900f4e|8000653333|03ea0a|194760292"},
					{"T_EDF_TASK_INDEX_2","11c154|G202010160000000002967|03ea0a|194760292"},
					{"T_EDF_TASK_INDEX_1","22776a|RDFA320200000017710364|03ea0a|194760292"},
					{"PRPDUSER_INDEX_1","c533e6|41010405|900f4e|8000653333"},
					{"MAX_T_EDF_TASK_INDEX_2","900f4e|8000653333|22776a|RDFA320200000017710364"},
					{"MAX_T_EDF_TASK_INDEX_1","e15215|8000653333|RDFA320200000017710364|22776a|RDFA320200000017710364"},
					{"",""},
					{"",""}
			};
			for(String[] arr1:source_index){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getSourceIndexHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
			
			String[][] dws_dwd={
					{"CLAIM_DWD_RPLOSS_DELAY_PRPINFO","2d5c39|G202010150000000003538"},
					{"CLAIM_DWD_MAX_SURVEY_USER_SIGN","900f4e|8000653333"},
					{"CLAIM_DWD_RPLOSS_DELAY_PRPINFO","a1d94e|194633675"},
					{"",""},
					{"",""},
					{"",""},
					{"",""}
			};
			for(String[] arr1:dws_dwd){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getPhysicalHBaseTableName(tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
		}
		sysCode="YDLPBUSI";
		{
			String[][] indexM={
					{"MC_SURVEY_USER_SIGN_LOG","9b407e|680324"},
					{"MAX_MC_SURVEY_USER_SIGN_LOG","9b407e|680324"},
					{"MAX_MC_SURVEY_USER_SIGN_LOG","900f4e|8000653333"},
					{"",""},
					{"",""}
					
			};
			for(String[] arr1:indexM){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexMName=this.getIndexMTableName(sysCode, tableName);
				String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexMName,rowkey);
				baseDao.deleteRow(sourceName,rowkey);
			}
			String[][] source_index={
					{"MC_SURVEY_USER_SIGN_LOG_INDEX_1","900f4e|8000653333|9b407e|680324"},
					{"MAX_MC_SURVEY_USER_SIGN_LOG_INDEX_1","900f4e|8000653333|9b407e|680324"},
					{"",""},
					{"",""},
					{"",""}
			};
			for(String[] arr1:source_index){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getSourceIndexHBaseTableName(sysCode, tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
			
			String[][] dws_dwd={
					{"",""},
					{"",""},
					{"",""},
					{"",""},
					{"",""},
					{"",""}
			};
			for(String[] arr1:dws_dwd){
				String tableName=arr1[0];
				if(StringUtil.isEmpty(tableName)){
					continue;
				}
				String rowkey=arr1[1];
				String indexName=this.getPhysicalHBaseTableName(tableName);
				baseDao.deleteRow(indexName,rowkey);
			}
		}
	}
	
	@Test
	public void test_异常尝试再现(){
		test_数据清理();
		/**
         * 系统号
         */
        String sysCode="YDLPBUSI";
        /**
         * TOPIC
         */
        String topic = "cx_TEST";
        /**
         * 依赖的数据文件名
         */
        String[] dependDataFileNames={
        		"YDLPBUSI_HBase写入异常再现.json"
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
        
        sysCode="CLMBUSI";
        topic = "cx_TEST";
        String[] dependDataFileNames2={
        		"CLMBUSI_HBASE写入异常再现_V01.json"
        };
        List<String> dependOriginalMessageList2=getOriginalMessage(sysCode,dependDataFileNames2);
        List<ConsumerRecord<String,String>> dependConsumerRecordList2=createKAFKARecordList(dependOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList2,batchOffsetInfo);
        
        String[] requestDataFileNames={
                "CLMBUSI_HBASE写入异常再现_V02.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
	}
	
	@Test
	public void test_物理表无法入库_CLAIM_DWD_RPLOSS_DELAY_PRPINFO(){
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
        		"CLAIM_DWD_RPLOSS_DELAY_PRPINFO_无法入库_PRPDUSER.json",
        		"CLAIM_DWD_RPLOSS_DELAY_PRPINFO_无法入库_PRPLREGIST.json"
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
                "CLAIM_DWD_RPLOSS_DELAY_PRPINFO_无法入库_T_EDF_TASK.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_RPLOSS_DELAY_PRPINFO";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="a1d94e|194633675";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
	}
	@Test
	public void test_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V1(){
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
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_PRPDUSER_V01.json",
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_T_EDF_TASK_V01.json"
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
        
        sysCode="YDLPBUSI";
        
        String[] requestDataFileNames={
                "YDLPBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="900f4e|8000653333";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);

        MatcherAssert.assertThat(resultMap.isEmpty(),Matchers.is(false));
	}
	
	@Test
	public void test_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V2(){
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
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_PRPDUSER_V01.json",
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
        
        sysCode="YDLPBUSI";
        
        String[] requestDataFileNames={
                "YDLPBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        sysCode="CLMBUSI";
        
        String[] requestDataFileNames2={
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_T_EDF_TASK_V01.json"
        };
        List<String> requestOriginalMessageList2=getOriginalMessage(sysCode,requestDataFileNames2);
        List<ConsumerRecord<String,String>> requestConsumerRecordList2=createKAFKARecordList(requestOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList2,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="900f4e|8000653333";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.isEmpty(),Matchers.is(false));
	}
	@Test
	public void test_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V3(){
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
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_T_EDF_TASK_V01.json"
        		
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
        
        sysCode="YDLPBUSI";
        
        String[] requestDataFileNames={
                "YDLPBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        sysCode="CLMBUSI";
        
        String[] requestDataFileNames2={
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_PRPDUSER_V01.json"
        };
        List<String> requestOriginalMessageList2=getOriginalMessage(sysCode,requestDataFileNames2);
        List<ConsumerRecord<String,String>> requestConsumerRecordList2=createKAFKARecordList(requestOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList2,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="900f4e|8000653333";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.isEmpty(),Matchers.is(false));
	}
	
	@Test
	public void test_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V4(){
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
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_T_EDF_TASK_V01.json"
        		
        };
        //"核损通过案件_不满足条件的数据入汇总表_PRPLREGIST_V01.json"
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        sysCode="YDLPBUSI";
        
        String[] requestDataFileNames={
                "YDLPBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        sysCode="CLMBUSI";
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        
        
        
        sysCode="CLMBUSI";
        
        String[] requestDataFileNames2={
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_PRPDUSER_V01.json"
        };
        List<String> requestOriginalMessageList2=getOriginalMessage(sysCode,requestDataFileNames2);
        List<ConsumerRecord<String,String>> requestConsumerRecordList2=createKAFKARecordList(requestOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList2,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="900f4e|8000653333";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.isEmpty(),Matchers.is(false));
	}
	
	@Test
	public void test_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V5(){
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
       
        //"核损通过案件_不满足条件的数据入汇总表_PRPLREGIST_V01.json"
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        sysCode="YDLPBUSI";
        
        String[] requestDataFileNames={
                "YDLPBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        sysCode="CLMBUSI";
        String[] dependDataFileNames={
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_PRPDUSER_V01.json"
        };
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        
        
        
        sysCode="CLMBUSI";
        
        String[] requestDataFileNames2={
        		"CLMBUSI_CLAIM_DWD_MAX_SURVEY_USER_SIGN_垃圾数据入库_T_EDF_TASK_V01.json"
        };
        List<String> requestOriginalMessageList2=getOriginalMessage(sysCode,requestDataFileNames2);
        List<ConsumerRecord<String,String>> requestConsumerRecordList2=createKAFKARecordList(requestOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList2,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="900f4e|8000653333";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.isEmpty(),Matchers.is(false));
	}
}
