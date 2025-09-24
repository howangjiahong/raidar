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
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

/**
 * 测试待现场查勘任务数
 * @author Administrator
 * CLAIM_DWD_RP_WAITING_DETAIL
 * CLAIM_DWS_RP_WAITING_ACNUM
 *
 */
public class Test_待现场查勘任务数_V01_T_EDF_TASK_不具备MAX创建条件  extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	@Test
	public void test_t_edf_task_不具备创建max的条件_不入物理表(){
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V02_不具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
       
        /**
         * 在库数据清理
         * 
         */
        String tableName="T_EDF_TASK";		
        String deleteTableName=this.getIndexMTableName(sysCode, tableName);
        String deleteRowkey="42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceHBaseTableName(sysCode, tableName);
        deleteRowkey="42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        deleteRowkey="13c582|RDDH320150000003269437|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        deleteRowkey="eea157|G201804030000000005445|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        deleteRowkey="59c1d3|8000137429|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        /**
         * 依赖数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 初始数据简单断言
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_M','42184e|101909924'
		 * get 'LP_ODS:CLMBUSI_T_EDF_TASK','42184e|101909924'
	     * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','59c1d3|8000137429|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','eea157|G201804030000000005445|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_1','13c582|RDDH320150000003269437|42184e|101909924'
         */
        String queryTableName=this.getIndexMTableName(sysCode, tableName);
        String queryRowkey="42184e|101909924";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceHBaseTableName(sysCode, tableName);
        queryRowkey="42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        queryRowkey="13c582|RDDH320150000003269437|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        queryRowkey="eea157|G201804030000000005445|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        queryRowkey="59c1d3|8000137429|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
	}
	@Test
	public void test_t_edf_task_不具备创建max的条件_source表回退操作_非主键字段_索引表主键发生变化(){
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V02_不具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 在库数据清理
         * 
         */
        String tableName="T_EDF_TASK";		
        String deleteTableName=this.getIndexMTableName(sysCode, tableName);
        String deleteRowkey="42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceHBaseTableName(sysCode, tableName);
        deleteRowkey="42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        deleteRowkey="13c582|RDDH320150000003269437|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        deleteRowkey="eea157|G201804030000000005445|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        deleteRowkey="59c1d3|8000137429|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        /**
         * 回退前数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 初始数据简单断言
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_M','42184e|101909924'
		 * get 'LP_ODS:CLMBUSI_T_EDF_TASK','42184e|101909924'
	     * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','59c1d3|8000137429|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','eea157|G201804030000000005445|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_1','13c582|RDDH320150000003269437|42184e|101909924'
         */
        String queryTableName=this.getIndexMTableName(sysCode, tableName);
        String queryRowkey="42184e|101909924";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceHBaseTableName(sysCode, tableName);
        queryRowkey="42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        queryRowkey="13c582|RDDH320150000003269437|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        queryRowkey="eea157|G201804030000000005445|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        queryRowkey="59c1d3|8000137429|42184e|101909924";
        resultMap=baseDao.getRowMapByRowkey(queryTableName, queryRowkey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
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
		//PrintLogUtil.println("-----------------------------------------------------------------------------");
        /**
         * source变更后的数据入库
         */
		String[] requestDataFileNames={
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V03_基于V02_数据回退_非主键字段_索引表主键发生变化.json"
        };
        /**
         * 单元测试
         */
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        /**
         * source表的关键字段发生变化
         * 1、source表的内容发生变化
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_M','42184e|101909924'
		 * get 'LP_ODS:CLMBUSI_T_EDF_TASK','42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','188a17|8000137429_Fallback|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','43a93e|G201804030000000005445_Fallback|42184e|101909924'
		 * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_1','13c582|RDDH320150000003269437|42184e|101909924'
         */
		String sourceKey="42184e|101909924";
		queryTableName=this.getSourceHBaseTableName(sysCode, tableName);
		resultMap=baseDao.getRowMapByRowkey(queryTableName, sourceKey);
		MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
		
		MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("34010608"));
		MatcherAssert.assertThat(resultMap.get("businesskey"),Matchers.is("G201804030000000005445_Fallback"));
		MatcherAssert.assertThat(resultMap.get("effective"),Matchers.is("1"));
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_UPD_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("mess_before_key")),Matchers.is(true));
		MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("I"));
		MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731940000000000"));
		MatcherAssert.assertThat(resultMap.get("inbox"),Matchers.is("8000137429_Fallback"));
		/**
		 * source_index 旧的索引不存在被删除
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_M','42184e|101909924'
		 * get 'LP_ODS:CLMBUSI_T_EDF_TASK','42184e|101909924'
	     * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','59c1d3|8000137429|42184e|101909924'
         * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','eea157|G201804030000000005445|42184e|101909924'
		 */
		queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2"); 
		resultMap=baseDao.getRowMapByRowkey(queryTableName, "eea157|G201804030000000005445|42184e|101909924");
		MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
		
		queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
		resultMap=baseDao.getRowMapByRowkey(queryTableName, "59c1d3|8000137429|42184e|101909924");
		MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
		
		queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
		resultMap=baseDao.getRowMapByRowkey(queryTableName, "13c582|RDDH320150000003269437|42184e|101909924");
		MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
		MatcherAssert.assertThat(resultMap.get("effective"),Matchers.is("1"));
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_CRT_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_UPD_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731940000000000"));
		MatcherAssert.assertThat(resultMap.get("registno"),Matchers.is("RDDH320150000003269437"));
		MatcherAssert.assertThat(resultMap.get("source_key"),Matchers.is("42184e|101909924"));
		MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("I"));
		/**
		 * 新的索引表
		 * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_2','43a93e|G201804030000000005445_Fallback|eea157|G201804030000000005445'
		 */
		queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
		resultMap=baseDao.getRowMapByRowkey(queryTableName, "43a93e|G201804030000000005445_Fallback|42184e|101909924");
		MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
		MatcherAssert.assertThat(resultMap.get("effective"),Matchers.is("1"));
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_CRT_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_UPD_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731940000000000"));
		MatcherAssert.assertThat(resultMap.get("businesskey"),Matchers.is("G201804030000000005445_Fallback"));
		MatcherAssert.assertThat(resultMap.get("source_key"),Matchers.is("42184e|101909924"));
		MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("I"));
		/**
		 * 新的索引
		 * get 'LP_ODS_INDEX:CLMBUSI_T_EDF_TASK_INDEX_3','188a17|8000137429_Fallback|eea157|G201804030000000005445'
		 */
		queryTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
		resultMap=baseDao.getRowMapByRowkey(queryTableName, "188a17|8000137429_Fallback|42184e|101909924");
		MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
		MatcherAssert.assertThat(resultMap.get("effective"),Matchers.is("1"));
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_CRT_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get(Constants.ETL_UPD_TM),Matchers.notNullValue());
		MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731940000000000"));
		MatcherAssert.assertThat(resultMap.get("inbox"),Matchers.is("8000137429_Fallback"));
		MatcherAssert.assertThat(resultMap.get("source_key"),Matchers.is("42184e|101909924"));
		MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("I"));
		/**
		 * 结束后清除数据
		 */
		deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        deleteRowkey="43a93e|G201804030000000005445_Fallback|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
        
        deleteTableName=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        deleteRowkey="188a17|8000137429_Fallback|42184e|101909924";
        baseDao.deleteRow(deleteTableName, deleteRowkey);
	}
	
	@Test
	public void test_t_edf_task_不具备创建max的条件_source表回退操作_非主键字段_物理表关键字段发生变化(){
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V02_不具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        String tableName="T_EDF_TASK";		
        String indexMName=this.getIndexMTableName(sysCode, tableName);
        String indexMKey="42184e|101909924";
        
        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
        String sourceKey="42184e|101909924";
        
        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        String index1Key="13c582|RDDH320150000003269437|42184e|101909924";
        
        String index2Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        String index2Key="eea157|G201804030000000005445|42184e|101909924";
        
        String index3Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        String index3Key="59c1d3|8000137429|42184e|101909924";
        
        Map<String,String> indbInfo=new HashMap<String,String>();
        indbInfo.put(indexMName, indexMKey);
        indbInfo.put(sourceName, sourceKey);
        indbInfo.put(index1Name, index1Key);
        indbInfo.put(index2Name, index2Key);
        indbInfo.put(index3Name, index3Key);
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
         * 断言关键字
         */
        Set<String> sourceKeys=sourceFallbackService.getKeyFields(sysCode,tableName);
		Set<String> physicalKeys=physicalFallbackService.getKeyFields(sysCode,tableName);
		Set<String> keyfileds=new HashSet<String>();
		keyfileds.addAll(sourceKeys);
		keyfileds.addAll(physicalKeys);
		String[] testTargetKeys={"taskid","registno","businesskey","inbox","taskcatalog","cancel","endtime","tasktype","vfield32"};
//		for(String testKey:testTargetKeys){
//			PrintLogUtil.println(testKey);
//			MatcherAssert.assertThat(keyfileds.contains(testKey),Matchers.is(true));
//		}
        /**
         * 新数据准备入库
         */
		String[] requestDataFileNames={
				"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V04_基于V02_数据回退_非主键字段_物理表关键字段变化.json"
        };
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        /**
         * 校验数据是否在库
         */
        for(String name:indbInfo.keySet()){
        	Map<String,String> resultMap=baseDao.getRowMapByRowkey(name, indbInfo.get(name));
        	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        	MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731950000000000"));
        }
        /**
         * 校验关键字段是否匹配
         */
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(sourceName, sourceKey);
        MatcherAssert.assertThat(resultMap.get("vfield30"),Matchers.is("Fallback"));
	}
	/**
	 * D操作
	 * SCN小的无法入库
	 */
	@Test
	public void test_t_edf_task_不具备创建max的条件_D操作(){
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
                "CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V02_不具备创建MAX条件.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        String tableName="T_EDF_TASK";		
        String indexMName=this.getIndexMTableName(sysCode, tableName);
        String indexMKey="42184e|101909924";
        
        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
        String sourceKey="42184e|101909924";
        
        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
        String index1Key="13c582|RDDH320150000003269437|42184e|101909924";
        
        String index2Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_2");
        String index2Key="eea157|G201804030000000005445|42184e|101909924";
        
        String index3Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_3");
        String index3Key="59c1d3|8000137429|42184e|101909924";
        
        Map<String,String> indbInfo=new HashMap<String,String>();
        indbInfo.put(indexMName, indexMKey);
        indbInfo.put(sourceName, sourceKey);
        indbInfo.put(index1Name, index1Key);
        indbInfo.put(index2Name, index2Key);
        indbInfo.put(index3Name, index3Key);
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
         * 新数据准备入库
         */
		String[] requestDataFileNames={
			"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V05_基于V02_D操作.json"
        };
		List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        /**
         * 校验数据是否在库
         */
        for(String name:indbInfo.keySet()){
        	System.out.println(name+"-------"+indbInfo.get(name));
        	Map<String,String> resultMap=baseDao.getRowMapByRowkey(name, indbInfo.get(name));
        	MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        	MatcherAssert.assertThat(resultMap.get("scn"),Matchers.is("A000016000890731970000000000"));
        	MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        	if(!name.equals(indexMName)){
        		MatcherAssert.assertThat(resultMap.get("effective"),Matchers.is("1"));
        	}
        }
	}
}
