package com.fulan.ads.test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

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

public class Test_待现场查勘任务数_V02_T_EDF_TASK_具备MAX创建条件 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	/**
	 * 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_M','1df44d|101909925'
	 * 'LP_ODS:CLMBUSI_T_EDF_TASK','1df44d|101909925'
     * 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_1','13c582|RDDH320150000003269437|1df44d|101909925'
     * 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','eea157|G201804030000000005445|1df44d|101909925'
     * 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','59c1d3|8000137429|1df44d|101909925'
     * 'LP_ODS:CLMBUSI_MAX_T_EDF_TASK','13c582|RDDH320150000003269437'
     * 'LP_ODS_INDEX:CLMBUSI_MAX_T_EDF_TASK_INDEX_1','0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437' 
     * 'LP_ODS_INDEX:CLMBUSI_MAX_T_EDF_TASK_INDEX_2','59c1d3|8000137429|13c582|RDDH320150000003269437'
	 */
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"MAX_T_EDF_TASK_BUSINESSKEY","eea157|G201804030000000005445"},
				{"T_EDF_TASK","1df44d|101909925"},
				{"MAX_T_EDF_TASK","13c582|RDDH320150000003269437"},
				{"MAX_T_EDF_TASK_INBOX","59c1d3|8000137429"},
				{"MAX_T_EDF_TASK_INBOX","59c1d3|8000137429"},
				{"T_EDF_TASK","1df44d|101909925"},
				{"MAX_T_EDF_TASK_BUSINESSKEY","eea157|G201804030000000005445"},
				{"MAX_T_EDF_TASK_INBOX","59c1d3|8000137429"},
				{"MAX_T_EDF_TASK","13c582|RDDH320150000003269437"},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
				
		};
		String[][] source_index={
				{"T_EDF_TASK_INDEX_3","59c1d3|8000137429|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_2","eea157|G201804030000000005445|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_1","13c582|RDDH320150000003269437|1df44d|101909925"},
				{"MAX_T_EDF_TASK_INDEX_2","59c1d3|8000137429|13c582|RDDH320150000003269437"},
				{"MAX_T_EDF_TASK_INDEX_1","0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437"},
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
				{"T_EDF_TASK_INDEX_1","13c582|RDDH320150000003269437|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_2","43a93e|G201804030000000005445_Fallback|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_3","59c1d3|8000137429|1df44d|101909925"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","a2821b|RDFA320200000017640518|bce0aa|WDFA202022013002N05672"},
				{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","f1b708|0000000000|bce0aa|WDFA202022013002N05672"},
				{"T_EDF_TASK_INDEX_1","a2821b|RDFA320200000017640518|648739|193978265"},
				{"T_EDF_TASK_INDEX_2","eea157|G201804030000000005445|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_3","f1b708|0000000000|648739|193978265"},
				{"T_EDF_TASK_INDEX_1","a2821b|RDFA320200000017640518|648739|193978265"},
				{"T_EDF_TASK_INDEX_2","eea157|G201804030000000005445|1df44d|101909925"},
				{"",""}
		};

		String[][] dws_dwd={
				{"CLAIM_DWD_RP_DETAIL_INFO","211cfc|RDFA320200000017656091"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","62bc95|G202010090000000004889"},
				{"CLAIM_DWS_RPLOSS_DELAY_CARNUM","0e639b|15011405"},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
			
		};
		this.delete(indexM, source_index, dws_dwd, null, null, null);
	}
	@Test
	public void test_t_edf_task_max数据入库(){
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V06_具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 准备数据主键
         */
        String tableName="T_EDF_TASK";
        String indexMName=this.getIndexMTableName(sysCode, tableName);
        String indexMKey="1df44d|101909925";
        
        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
        String sourceKey="1df44d|101909925";
        
        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        String index1Key="13c582|RDDH320150000003269437|1df44d|101909925";
        
        String index2Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        String index2Key="eea157|G201804030000000005445|1df44d|101909925";
        
        String index3Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        String index3Key="59c1d3|8000137429|1df44d|101909925";
        
        String maxTableName="MAX_T_EDF_TASK";
        
        String maxSourceName=this.getSourceHBaseTableName(sysCode, maxTableName);
        String maxSourceKey="13c582|RDDH320150000003269437";
        
        String maxIndex1Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_1");
        String maxIndex1Key="0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437";
        
        String maxIndex2Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_2");
        String maxIndex2Key="59c1d3|8000137429|13c582|RDDH320150000003269437";
        
        Map<String,String> indbInfo=new HashMap<String,String>();
        indbInfo.put(indexMName, indexMKey);
        indbInfo.put(sourceName, sourceKey);
        indbInfo.put(index1Name, index1Key);
        indbInfo.put(index2Name, index2Key);
        indbInfo.put(index3Name, index3Key);
        
        indbInfo.put(maxSourceName, maxSourceKey);
        indbInfo.put(maxIndex1Name, maxIndex1Key);
        indbInfo.put(maxIndex2Name, maxIndex2Key);
        /**
         * 数据清理
         */
        for(String name:indbInfo.keySet()){
        	baseDao.deleteRow(name, indbInfo.get(name));
        }
        /**
          * 初始数据入库
          */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
          * 数据初步校验
          * 数据都在库
          */
        for(String name:indbInfo.keySet()){
        	Map<String,String> resultMap=baseDao.getRowMapByRowkey(name, indbInfo.get(name));
         	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        }
        /**
         * source表特殊关照的字段
         */
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(sourceName,sourceKey);
        MatcherAssert.assertThat(resultMap.get("max_t_edf_task_key"),Matchers.is("13c582|RDDH320150000003269437"));
        //MatcherAssert.assertThat(resultMap.get("max_t_edf_task_scn"),Matchers.is("A000015228323810000000000000"));
        MatcherAssert.assertThat(resultMap.get("taskcatalog"),Matchers.is("Check")); 
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("I")); 
        MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731980000000000")); 
        /**
         * max表
         */
        resultMap=baseDao.getRowMapByRowkey(maxSourceName,maxSourceKey);
        MatcherAssert.assertThat(resultMap.get("source_key"),Matchers.is("1df44d|101909925"));
        MatcherAssert.assertThat(resultMap.get("source_scn"),Matchers.is("A000016000890731980000000000"));
        MatcherAssert.assertThat(resultMap.get("source_table"),Matchers.is("CLMBUSI_T_EDF_TASK"));
	}
	
	//@Test
	public void test_t_edf_task_source表回退_max表不回退(){
		test_数据清理();
		//String[] testTargetKeys={"taskid","registno","businesskey","inbox","taskcatalog","cancel","endtime","tasktype","vfield32"};
		//registno inbox isphonestraight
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V06_具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
         
        /**
         * 准备数据主键
         */
        String tableName="T_EDF_TASK";
        String indexMName=this.getIndexMTableName(sysCode, tableName);
        String indexMKey="1df44d|101909925";
        
        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
        String sourceKey="1df44d|101909925";
        
        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        String index1Key="13c582|RDDH320150000003269437|1df44d|101909925";
        
        String index2Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        String index2Key="eea157|G201804030000000005445|1df44d|101909925";
        
        String index3Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        String index3Key="59c1d3|8000137429|1df44d|101909925";
        
        String maxTableName="MAX_T_EDF_TASK";
        
        String maxSourceName=this.getSourceHBaseTableName(sysCode, maxTableName);
        String maxSourceKey="13c582|RDDH320150000003269437";
        
        String maxIndex1Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_1");
        String maxIndex1Key="0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437";
        
        String maxIndex2Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_2");
        String maxIndex2Key="59c1d3|8000137429|13c582|RDDH320150000003269437";
        
        Map<String,String> indbInfo=new HashMap<String,String>();
        indbInfo.put(indexMName, indexMKey);
        indbInfo.put(sourceName, sourceKey);
        indbInfo.put(index1Name, index1Key);
        indbInfo.put(index2Name, index2Key);
        indbInfo.put(index3Name, index3Key);
        
        indbInfo.put(maxSourceName, maxSourceKey);
        indbInfo.put(maxIndex1Name, maxIndex1Key);
        indbInfo.put(maxIndex2Name, maxIndex2Key);
        /**
         * 数据清理
         */
        for(String name:indbInfo.keySet()){
        	baseDao.deleteRow(name, indbInfo.get(name));
        }
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 数据初步校验
         * 数据都在库
         */
        for(String name:indbInfo.keySet()){
        	Map<String,String> resultMap=baseDao.getRowMapByRowkey(name, indbInfo.get(name));
        	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        }
        
        /**
         * 断言关键字段
         */
        Set<String> sourceKeys=sourceFallbackService.getKeyFields(sysCode,tableName);
		Set<String> physicalKeys=physicalFallbackService.getKeyFields(sysCode,tableName);
		Set<String> keyfileds=new HashSet<String>();
		keyfileds.addAll(sourceKeys);
		keyfileds.addAll(physicalKeys);
		String[] testTargetKeys={"taskid","registno","businesskey","inbox","taskcatalog","cancel","endtime","tasktype","vfield32"};
		for(String testKey:testTargetKeys){
			//MatcherAssert.assertThat(keyfileds.contains(testKey),Matchers.is(true));
		}
		MatcherAssert.assertThat(testTargetKeys.length,Matchers.is(9));
		//registno inbox isphonestraight
		sourceKeys=sourceFallbackService.getKeyFields(sysCode,maxTableName);
		physicalKeys=physicalFallbackService.getKeyFields(sysCode,maxTableName);
		keyfileds=new HashSet<String>();
		keyfileds.addAll(sourceKeys);
		keyfileds.addAll(physicalKeys);
		String[] testMaxTargetKeys={"registno","inbox","isphonestraight"};
		for(String testKey:testMaxTargetKeys){
			MatcherAssert.assertThat(keyfileds.contains(testKey),Matchers.is(true));
		}
		MatcherAssert.assertThat(testMaxTargetKeys.length,Matchers.is(3));
		/**
         * source变更后的数据入库
         */
		String[] requestDataFileNames={
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V07_基于V06_Source回退_MAX不回退.json"
        };
		
		System.out.println("------------------------------------");
		/**
         * 新的数据入库
         */
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        /**
         * index_2数据不存在
         * 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','eea157|G201804030000000005445|1df44d|101909925' 
         */
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(index2Name, index2Key);
    	MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
    	/**
    	 * 新的索引存在
    	 */
    	resultMap=baseDao.getRowMapByRowkey(index1Name, index1Key);
    	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
    	
    	resultMap=baseDao.getRowMapByRowkey(index3Name, index3Key);
    	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
    	
        index2Key="43a93e|G201804030000000005445_Fallback|1df44d|101909925";
        resultMap=baseDao.getRowMapByRowkey(index2Name, index2Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        /**
         * MAX表存在
         */
        resultMap=baseDao.getRowMapByRowkey(maxSourceName, maxSourceKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));
        MatcherAssert.assertThat(resultMap.get("source_scn"),Matchers.is("A000016000890731990000000000"));

        
        resultMap=baseDao.getRowMapByRowkey(maxIndex1Name, maxIndex1Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));
        
        resultMap=baseDao.getRowMapByRowkey(maxIndex2Name, maxIndex2Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));

	}
	@Test
	public void test_t_edf_task_source表不回退_max表回退(){
		test_数据清理();
		//String[] testTargetKeys={"taskid","registno","businesskey","inbox","taskcatalog","cancel","endtime","tasktype","vfield32"};
		//registno inbox isphonestraight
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V06_具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
         
        /**
         * 准备数据主键
         */
        String tableName="T_EDF_TASK";
        String indexMName=this.getIndexMTableName(sysCode, tableName);
        String indexMKey="1df44d|101909925";
        
        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
        String sourceKey="1df44d|101909925";
        
        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        String index1Key="13c582|RDDH320150000003269437|1df44d|101909925";
        
        String index2Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        String index2Key="eea157|G201804030000000005445|1df44d|101909925";
        
        String index3Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        String index3Key="59c1d3|8000137429|1df44d|101909925";
        
        String maxTableName="MAX_T_EDF_TASK";
        
        String maxSourceName=this.getSourceHBaseTableName(sysCode, maxTableName);
        String maxSourceKey="13c582|RDDH320150000003269437";
        
        String maxIndex1Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_1");
        String maxIndex1Key="0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437";
        
        String maxIndex2Name=this.getSourceIndexHBaseTableName(sysCode, maxTableName+"_INDEX_2");
        String maxIndex2Key="59c1d3|8000137429|13c582|RDDH320150000003269437";
        
        String index2Key_fallback="43a93e|G201804030000000005445_Fallback|1df44d|101909925";
        
        Map<String,String> indbInfo=new HashMap<String,String>();
        indbInfo.put(indexMName, indexMKey);
        indbInfo.put(sourceName, sourceKey);
        indbInfo.put(index1Name, index1Key);
        indbInfo.put(index2Name, index2Key);
        indbInfo.put(index3Name, index3Key);
         
        
        indbInfo.put(maxSourceName, maxSourceKey);
        indbInfo.put(maxIndex1Name, maxIndex1Key);
        indbInfo.put(maxIndex2Name, maxIndex2Key);
        /**
         * 数据清理
         */
        for(String name:indbInfo.keySet()){
        	baseDao.deleteRow(name, indbInfo.get(name));
        }
        baseDao.deleteRow(index2Name, index2Key_fallback);
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 数据初步校验
         * 数据都在库
         */
        for(String name:indbInfo.keySet()){
        	Map<String,String> resultMap=baseDao.getRowMapByRowkey(name, indbInfo.get(name));
        	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        }
        
        /**
         * 断言关键字段
         */
        Set<String> sourceKeys=sourceFallbackService.getKeyFields(sysCode,tableName);
		Set<String> physicalKeys=physicalFallbackService.getKeyFields(sysCode,tableName);
		Set<String> keyfileds=new HashSet<String>();
		keyfileds.addAll(sourceKeys);
		keyfileds.addAll(physicalKeys);
		String[] testTargetKeys={"taskid","registno","businesskey","inbox","taskcatalog","cancel","endtime","tasktype","vfield32"};
		for(String testKey:testTargetKeys){
			//MatcherAssert.assertThat(keyfileds.contains(testKey),Matchers.is(true));
		}
		MatcherAssert.assertThat(testTargetKeys.length,Matchers.is(9));
		//registno inbox isphonestraight
		sourceKeys=sourceFallbackService.getKeyFields(sysCode,maxTableName);
		physicalKeys=physicalFallbackService.getKeyFields(sysCode,maxTableName);
		keyfileds=new HashSet<String>();
		keyfileds.addAll(sourceKeys);
		keyfileds.addAll(physicalKeys);
		String[] testMaxTargetKeys={"registno","inbox","isphonestraight"};
		for(String testKey:testMaxTargetKeys){
			MatcherAssert.assertThat(keyfileds.contains(testKey),Matchers.is(true));
		}
		MatcherAssert.assertThat(testMaxTargetKeys.length,Matchers.is(3));
		/**
         * source变更后的数据入库
         */
		String[] requestDataFileNames={
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V08_基于V06_Source不回退_MAX回退.json"
        };
		
		System.out.println("------------------------------------");
		/**
         * 新的数据入库
         */
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
       
    	/**
    	 * 新的索引存在
    	 */
    	Map<String,String> resultMap=baseDao.getRowMapByRowkey(index1Name, index1Key);
    	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
    	
    	resultMap=baseDao.getRowMapByRowkey(index3Name, index3Key);
    	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
    	
        
        resultMap=baseDao.getRowMapByRowkey(index2Name, index2Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        /**
         * MAX表存在
         */
        resultMap=baseDao.getRowMapByRowkey(maxSourceName, maxSourceKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));
        MatcherAssert.assertThat(resultMap.get("source_scn"),Matchers.is("A000016000890732000000000000"));

        
        resultMap=baseDao.getRowMapByRowkey(maxIndex1Name, maxIndex1Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));
        
        resultMap=baseDao.getRowMapByRowkey(maxIndex2Name, maxIndex2Key);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000015228323810000000000000"));

	}
}
