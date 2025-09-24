package com.fulan.ads.test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_待现场查勘任务数_V05_left数入库 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	protected ISourceRecordStepService sourceRecordStepService= new SourceRecordServiceImpl();
	protected PhysicalProcessService physicalProcessService= new PhysicalProcessServiceImpl();
	protected IOriginalMessageService originalMessageService=new OriginalMessageServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"EDW_PRM_COMPANY_ORGAN","df5e6d|34010101"},
				{"MAX_T_EDF_TASK","13c582|RDDH320150000003269437"},
				{"MAX_T_EDF_TASK_INBOX","59c1d3|8000137429"},
				{"PRPDUSER","59c1d3|8000137429"},
				{"PRPLACCIDENTCASERELATED","13c582|RDDH320150000003269437"},
				{"PRPLACCIDENTCHECK","24d7f4|G201505010000000000092"},
				{"PRPLREGIST","13c582|RDDH320150000003269437"},
				{"T_EDF_TASK","1df44d|101909925"},
				{"",""}
		};
		String[][] source_index={
				{"EDW_PRM_COMPANY_ORGAN_INDEX_M","df5e6d|34010101"},
				{"MAX_T_EDF_TASK_INDEX_1","0ae6de|8000137429|RDDH320150000003269437|13c582|RDDH320150000003269437"},
				{"MAX_T_EDF_TASK_INDEX_2","59c1d3|8000137429|13c582|RDDH320150000003269437"},
				{"PRPDUSER_INDEX_1","df5e6d|34010101|59c1d3|8000137429"},
				{"PRPDUSER_INDEX_M","59c1d3|8000137429"},
				{"PRPLACCIDENTCASERELATED_INDEX_1","24d7f4|G201505010000000000092|13c582|RDDH320150000003269437"},
				{"PRPLACCIDENTCASERELATED_INDEX_M","13c582|RDDH320150000003269437"},
				{"PRPLACCIDENTCHECK_INDEX_1","bf160f|8000172087|24d7f4|G201505010000000000092"},
				{"PRPLACCIDENTCHECK_INDEX_M","24d7f4|G201505010000000000092"},
				{"PRPLREGIST_INDEX_M","13c582|RDDH320150000003269437"},
				{"T_EDF_TASK_INDEX_1","13c582|RDDH320150000003269437|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_2","eea157|G201804030000000005445|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_3","59c1d3|8000137429|1df44d|101909925"},
				{"T_EDF_TASK_INDEX_M","1df44d|101909925"},
				{"",""},
				{"",""}
		};
		
		String[][] dws_dwd={
				{"CLAIM_DWD_RP_DETAIL_INFO","13c582|RDDH320150000003269437"},
				{"CLAIM_DWD_RP_WAITING_DETAIL","13c582|RDDH320150000003269437"},
				{"CLAIM_DWD_USER_REGIST_CHECK","59c1d3|8000137429|RDDH320150000003269437"}
		};


		sysCode="YDLPBUSI";
		String[][] indexM_YDLPBUSI={
				{"MAX_MC_CASE_TASK","13c582|RDDH320150000003269437"},
				{"MC_CASE_TASK","c4887b|123545"},
				{"",""}
		};
		String[][] source_index_YDLPBUSI={
				{"MC_CASE_TASK_INDEX_1","13c582|RDDH320150000003269437|c4887b|123545"},
				{"",""},
				{"",""}
		};
		
		String[][] dws_dwd_YDLPBUSI={
				{"",""},
				{"",""}
		};
		this.delete(indexM, source_index, dws_dwd, indexM_YDLPBUSI, source_index_YDLPBUSI, dws_dwd_YDLPBUSI);
	}
	
	
	@Test
	public void test_物理对象的date是否有SourceRecord(){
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
        		"CLMBUSI_待查勘案件数_案件基本信息表_prplregist_V01.json",
        		"CLMBUSI_待查勘案件数_事故案件关联表_prplaccidentcaserelated_V01.json",
        		"CLMBUSI_待查勘案件数_事故查勘信息基本表_prplaccidentcheck_V01.json",
        		"CLMBUSI_待查勘案件数_员工代码表_prpduser_V01.json",
        		
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 依赖的数据文件名
         */
        String[] requestDataFileNames={
        		"CLMBUSI_待查勘案件数_机构代码表_EDW_PRM_COMPANY_ORGAN_V01.json"
        };
        
        /**
         * 初始数据入库
         */
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
	
        List<OriginalMessage> messageList=originalMessageService.batchMessageProcess(sysCode, requestConsumerRecordList, batchOffsetInfo);
		List<SourceRecord> sourceRecordList =sourceRecordStepService.createSourceRecord(messageList);
        //List<SourceRecord> sourceRecordList =sourceRecordStepService.createSourceRecord(sysCode, requestConsumerRecordList, batchOffsetInfo);
        List<PhysicalRecord> physicalList=physicalProcessService.createPhysicalRecord(sourceRecordList);
        for(PhysicalRecord physicalRecord:physicalList){
        	Map<String, PersistSourceRecord> map=physicalRecord.getDatas();
        	MatcherAssert.assertThat(map.containsKey("EDW_PRM_COMPANY_ORGAN"),Matchers.is(true));
        	Set<String> keys=map.keySet();
        	for(String key:keys){
        		PersistSourceRecord record=map.get(key);
        		System.out.println(key+"--"+record.getRowkey());
        	}
        }
	}
	@Test
	public void test_left数据入库(){
		test_数据清理();
	    
	    String sysCode="CLMBUSI";
	    String topic = "cx_TEST";
	    Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        /**
         * 从属数据
         */
        String[] dependDataFileNames={
           		"CLMBUSI_待查勘案件数_案件基本信息表_prplregist_V01.json",
        		"CLMBUSI_待查勘案件数_事故案件关联表_prplaccidentcaserelated_V01.json",
        		"CLMBUSI_待查勘案件数_事故查勘信息基本表_prplaccidentcheck_V01.json",
        		"CLMBUSI_待查勘案件数_员工代码表_prpduser_V01.json",
        		"CLMBUSI_待查勘案件数_机构代码表_EDW_PRM_COMPANY_ORGAN_V01.json",
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        System.out.println("-------------------------------------------------------------------");
        /**
         * 依赖的数据文件名
         */
        String[] requestDataFileNames={
        		"CLMBUSI_待查勘案件数_移动app任务表_mc_case_task_V11_具备创建MAX条件_可以入物理表.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
        String physicalTableRowKey="13c582|RDDH320150000003269437";
        
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
	}
//	@Test
//	public void test_left数据_D操作物理表对应的字段为空(){
//		test_left数据入库();
//
//	    String sysCode="YDLPBUSI";
//	    String topic = "cx_TEST";
//	    Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
//        batchOffsetInfo.put("k_partitionId", "999");
//
//        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
//        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
//        String physicalTableRowKey="13c582|RDDH320150000003269437";
//
//        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
//        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("case_task_id")),Matchers.is(false));
//
//        /**
//         * 从属数据
//         */
//        String[] dependDataFileNames={
//           		"CLMBUSI_待查勘案件数_移动app任务表_mc_case_task_V12_基于V11_D操作数据.json"
//        };
//        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
//        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
//        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
//        /**
//         * get 'CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL','13c582|RDDH320150000003269437'
//         */
//        tableName="CLAIM_DWD_RP_WAITING_DETAIL";
//        physicalTableName=this.getPhysicalHBaseTableName(tableName);
//        physicalTableRowKey="13c582|RDDH320150000003269437";
//
//        resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
//        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
//        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("case_task_id")),Matchers.is(true));
//
//
//	}
//
	@Test
	public void test_mc_case_task_表的数据触发回退操作(){
		test_left数据入库();
		
	    String sysCode="YDLPBUSI";
	    String topic = "cx_TEST";
	    Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        /**
         * 从属数据
         */
        String[] dependDataFileNames={
        		"CLMBUSI_待查勘案件数_移动app任务表_mc_case_task_V13_基于V11_触发回退操作.json"
        		
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
        String physicalTableRowKey="13c582|RDDH320150000003269437";
        
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));

        
	}
	@Test
	public void test_o(){
		String sysCode="YDLPBUSI";
		String tableName="MC_CASE_TASK";
		List<TargetTableInfo> targetTableList = ConfigCache.getTargetRelations(sysCode, tableName);
	}
}
