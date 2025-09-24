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

public class Test_回退流程测试 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();

	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"PRPDUSER","98d0dc|8000531954"},
				{"PRPLREGIST","211cfc|RDFA320200000017656091"},
				{"T_EDF_TASK","21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","62bc95|G202010090000000004889"},
				{"T_EDF_TASK","30967f|194026652"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","38557c|CDFA202022011520N00180"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","6d2425|WDFA202022011520N00242"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","f5959b|CDFA202022013002N04748"},
				{"T_EDF_TASK","648739|193978265"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","bce0aa|WDFA202022013002N05672"},
				{"T_EDF_TASK","648739|193978265"},
				{"PRPDUSER","21e982|8000500384"},
				{"PRPLREGIST","61a20c|RDFA720200000000028932"},
				{"T_EDF_TASK","357d16|199953369"},
				{"T_EDF_TASK","21a571|193854325"},
				{"T_EDF_TASK","357d16|199953369"},
				{"",""},
				{"",""}
				
		};
		String[][] source_index={
				{"PRPDUSER_INDEX_1","0e639b|15011405|98d0dc|8000531954"},
				{"T_EDF_TASK_INDEX_3","98d0dc|8000531954|21a571|193854325"},
				{"T_EDF_TASK_INDEX_2","62bc95|G202010090000000004889|21a571|193854325"},
				{"T_EDF_TASK_INDEX_1","211cfc|RDFA320200000017656091|21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_3","98d0dc|8000531954|21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","62bc95|G202010090000000004889|21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","211cfc|RDFA320200000017656091|21a571|193854325"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","98d0dc|8000531954|62bc95|G202010090000000004889"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","211cfc|RDFA320200000017656091|62bc95|G202010090000000004889"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","98d0dc|8000531954|62bc95|G202010090000000004889"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","211cfc|RDFA320200000017656091|62bc95|G202010090000000004889"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","41a595|8000175098|62bc95|G202010090000000004889"},
				{"T_EDF_TASK_INDEX_3","f1b708|0000000000|30967f|194026652"},
				{"T_EDF_TASK_INDEX_2","38557c|CDFA202022011520N00180|30967f|194026652"},
				{"T_EDF_TASK_INDEX_1","111c6e|RDFA320200000017595267|30967f|194026652"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","f1b708|0000000000|38557c|CDFA202022011520N00180"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","111c6e|RDFA320200000017595267|38557c|CDFA202022011520N00180"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","f1b708|0000000000|6d2425|WDFA202022011520N00242"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","111c6e|RDFA320200000017595267|6d2425|WDFA202022011520N00242"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","a2821b|RDFA320200000017640518|f5959b|CDFA202022013002N04748"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","f1b708|0000000000|f5959b|CDFA202022013002N04748"},
				{"T_EDF_TASK_INDEX_1","a2821b|RDFA320200000017640518|648739|193978265"},
				{"T_EDF_TASK_INDEX_2","f5959b|CDFA202022013002N04748|648739|193978265"},
				{"T_EDF_TASK_INDEX_3","f1b708|0000000000|648739|193978265"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","a2821b|RDFA320200000017640518|bce0aa|WDFA202022013002N05672"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","f1b708|0000000000|bce0aa|WDFA202022013002N05672"},
				{"T_EDF_TASK_INDEX_1","a2821b|RDFA320200000017640518|648739|193978265"},
				{"T_EDF_TASK_INDEX_2","bce0aa|WDFA202022013002N05672|648739|193978265"},
				{"T_EDF_TASK_INDEX_3","f1b708|0000000000|648739|193978265"},
				{"T_EDF_TASK_INDEX_1","a2821b|RDFA320200000017640518|648739|193978265"},
				{"PRPDUSER_INDEX_1","faa60f|34010914|21e982|8000500384"},
				{"T_EDF_TASK_INDEX_1","61a20c|RDFA720200000000028932|357d16|199953369"},
				{"T_EDF_TASK_INDEX_2","876c63|C2020340109140003031|357d16|199953369"},
				{"T_EDF_TASK_INDEX_3","21e982|8000500384|357d16|199953369"},
				{"T_EDF_TASK_INDEX_1","211cfc|RDFA320200000017656091|21a571|193854325"},
				{"T_EDF_TASK_INDEX_2","62bc95|G202010090000000004889|21a571|193854325"},
				{"T_EDF_TASK_INDEX_3","41a595|8000175098|21a571|193854325"},
				{"T_EDF_TASK_INDEX_1","61a20c|RDFA720200000000028932|357d16|199953369"},
				{"T_EDF_TASK_INDEX_2","876c63|C2020340109140003031|357d16|199953369"},
				{"T_EDF_TASK_INDEX_3","21e982|8000500384|357d16|199953369"},
				{"",""},
				{"",""}
		};

		String[][] dws_dwd={
				{"CLAIM_DWD_RP_DETAIL_INFO","211cfc|RDFA320200000017656091"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","62bc95|G202010090000000004889"},
				{"CLAIM_DWS_RPLOSS_DELAY_CARNUM","0e639b|15011405"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","21a571|193854325"},
				{"CLAIM_DWS_RP_DAY_HOUR_NUM","61a20c|RDFA720200000000028932"},
				{"CLAIM_DWD_RP_DETAIL_INFO","61a20c|RDFA720200000000028932"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","357d16|199953369"},
				{"CLAIM_DWS_RPLOSS_DELAY_CARNUM","faa60f|34010914"},
				{"CLAIM_DWD_RP_DETAIL_INFO","211cfc|RDFA320200000017656091"},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
			
		};
		this.delete(indexM, source_index, dws_dwd, null, null, null);
	}
	@Test
	public void test_定损滞留车_旧版本物理表JSON配置测试_测试数据为何未回退(){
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
        		"定损滞留_车_PRPDUSER_V1.json",
        		"定损滞留_车_PRPLREGIST_V1.json",
        		"定损滞留_车_T_EDF_TASK_V1.json"
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="";String hbaseTableName="";String hbaseTableRowKey=""; Map<String,String> resultMap=new HashMap<String,String>();
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="21a571|193854325";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U")); 
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="0e639b|15011405";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1")); 
        
        String[] requestDataFileNames={
        		
        		"定损滞留_车_T_EDF_TASK_V2.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        //get 'CB_ZYY_ZHLP:CLAIM_DWD_RPLOSS_DELAY_CARINFO','21a571|193854325'
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="21a571|193854325";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D")); 
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="0e639b|15011405";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0")); 
        //INBOX": "8000175098"
//        tableName="MAX_T_EDF_TASK_BUSINESSKEY";
//        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
//        hbaseTableRowKey="62bc95|G202010090000000004889";
//        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("inbox"),Matchers.is("8000175098")); 
	}
	/**
	 * MAX_T_EDF_TASK_BUSINESSKEY:46541f|G20201010000000000118
	 * 
	 * get 'CB_ZJC:CLMBUSI_MAX_T_EDF_TASK_BUSINESSKEY','46541f|G202010100000000001186'
	 */
	@Test
	public void test_定损滞留车_MAX(){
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
        		"MAX_测试_v1.json"
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="";String hbaseTableName="";String hbaseTableRowKey=""; Map<String,String> resultMap=new HashMap<String,String>();
//        tableName="MAX_T_EDF_TASK_BUSINESSKEY";
//        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
//        hbaseTableRowKey="38557c|CDFA202022011520N00180";
//        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U")); 
        
        String[] requestDataFileNames={
        		"MAX_测试_v2.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
//        tableName="MAX_T_EDF_TASK_BUSINESSKEY";
//        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
//        hbaseTableRowKey="38557c|CDFA202022011520N00180";
//        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D")); 
	}
	
	@Test
	public void test_定损滞留车_MAX_v2(){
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
        		"定损滞留_车_T_EDF_TASK_V3_1.json"
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        
        String[] requestDataFileNames={
        		"定损滞留_车_T_EDF_TASK_V3_2.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="";String hbaseTableName="";String hbaseTableRowKey=""; Map<String,String> resultMap=new HashMap<String,String>();
//        tableName="MAX_T_EDF_TASK_BUSINESSKEY";
//        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
//        hbaseTableRowKey="f5959b|CDFA202022013002N04748";
//        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D")); 
        
	}
	@Test
	public void test_D操作能否正常回退(){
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
//        定损滞留_车_prpduser_V4.json
//        定损滞留_车_prplregist_V4.json
//        定损滞留_车_T_EDF_TASK_V4_1.json
//        定损滞留_车_T_EDF_TASK_V4_2.json
        String[] dependDataFileNames={
        		"定损滞留_车_prpduser_V4.json",
        		"定损滞留_车_prplregist_V4.json",
        		"定损滞留_车_T_EDF_TASK_V4_1.json"
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="";String hbaseTableName="";String hbaseTableRowKey=""; Map<String,String> resultMap=new HashMap<String,String>();
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="357d16|199953369";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U")); 
        
        
        String[] requestDataFileNames={
        		"定损滞留_车_T_EDF_TASK_V4_2.json"
        };       
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="357d16|199953369";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
	}
	
	
	@Test
	public void test_测试(){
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
//        定损滞留_车_prpduser_V4.json
//        定损滞留_车_prplregist_V4.json
//        定损滞留_车_T_EDF_TASK_V4_1.json
//        定损滞留_车_T_EDF_TASK_V4_2.json
        String[] dependDataFileNames={
        		"定损滞留_车_prpduser_V4.json",
        		"定损滞留_车_prplregist_V4.json",
        		
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="";String hbaseTableName="";String hbaseTableRowKey=""; Map<String,String> resultMap=new HashMap<String,String>();
      
        String[] requestDataFileNames={
        		"定损滞留_车_T_EDF_TASK_V4_1.json"
        };       
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="357d16|199953369";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.not("D"));
	}
}
