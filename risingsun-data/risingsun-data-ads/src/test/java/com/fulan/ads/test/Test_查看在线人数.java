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
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_查看在线人数 extends OdsTestBase{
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
				{"T_EDF_TASK","0007d5|200104806"},
				{"MAX_T_EDF_TASK","d5d1d1|RDFA720200000000036543"},
				{"MAX_T_EDF_TASK_INBOX","2792d5|8000662280"},
				{"T_EDF_TASK","058efd|200118365"},
				{"MAX_T_EDF_TASK","27494a|RDFA320200000018023536"},
				{"MAX_T_EDF_TASK_INBOX","2792d5|8000662280"},
				{"",""},
				{"",""}
		};
		String[][] source_index={
				{"T_EDF_TASK_INDEX_3","2792d5|8000662280|0007d5|200104806"},
				{"T_EDF_TASK_INDEX_2","3b61d4|G202011280000000005454|0007d5|200104806"},
				{"T_EDF_TASK_INDEX_1","d5d1d1|RDFA720200000000036543|0007d5|200104806"},
				{"MAX_T_EDF_TASK_INDEX_2","2792d5|8000662280|d5d1d1|RDFA720200000000036543"},
				{"MAX_T_EDF_TASK_INDEX_1","dcba0f|8000662280|RDFA720200000000036543|d5d1d1|RDFA720200000000036543"},
				{"T_EDF_TASK_INDEX_3","2792d5|8000662280|058efd|200118365"},
				{"T_EDF_TASK_INDEX_2","4f5b3d|G202011280000000006595|058efd|200118365"},
				{"T_EDF_TASK_INDEX_1","27494a|RDFA320200000018023536|058efd|200118365"},
				{"",""}
		};

		String[][] dws_dwd={
				{"CLAIM_DWD_MAX_SURVEY_USER_SIGN","2792d5|8000662280"},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};


		sysCode="YDLPBUSI";
		String[][] indexM_YDLPBUSI={
				{"MC_SURVEY_USER_SIGN_LOG","1b8b8d|873379"},
				{"MAX_MC_SURVEY_USER_SIGN_LOG","2792d5|8000662280"},
				{"MC_SURVEY_USER_SIGN_LOG","726e53|877226"},
				{"MAX_MC_SURVEY_USER_SIGN_LOG","2792d5|8000662280"},
				{"",""}
		};
		String[][] source_index_YDLPBUSI={
				{"MC_SURVEY_USER_SIGN_LOG_INDEX_1","2792d5|8000662280|1b8b8d|873379"},
				{"MC_SURVEY_USER_SIGN_LOG_INDEX_1","2792d5|8000662280|726e53|877226"},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};

		String[][] dws_dwd_YDLPBUSI={
				{"",""},
				{"",""}
		};
		this.delete(indexM, source_index, dws_dwd, indexM_YDLPBUSI, source_index_YDLPBUSI, dws_dwd_YDLPBUSI);
	}
	/**
	 * taskcatalog 不空=Check
	 *  
	 */
	@Test
	public void test_数据正常入库(){
		test_数据清理();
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
        		"查看定损_WHERE验证_T_EDF_TASK_V1.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        
        String[] requestDataFileNames={
        		"查看定损_WHERE验证_MC_SURVEY_USER_SIGN_LOG_V1.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        //CLAIM_DWD_MAX_SURVEY_USER_SIGN:2792d5|8000662280
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="2792d5|8000662280";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
	}

	@Test
	public void test_前提_数据正常入库_MAX_MC_SURVEY_USER_SIGN_LOG不满足过滤条件(){
		test_数据清理();
	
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
        		"查看定损_WHERE验证_T_EDF_TASK_V1.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        
        String[] requestDataFileNames={
        		"查看定损_WHERE验证_MC_SURVEY_USER_SIGN_LOG_V1.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        String[] requestDataFileNames1={
        		"查看定损_WHERE验证_MC_SURVEY_USER_SIGN_LOG_V2.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList1=getOriginalMessage(sysCode,requestDataFileNames1);
        List<ConsumerRecord<String,String>> requestConsumerRecordList1=createKAFKARecordList(requestOriginalMessageList1,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList1,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="2792d5|8000662280";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),Matchers.is("A000016066098180000000000000_0"));
	}
	
	@Test
	public void test_前提_数据正常入库_MAX_MC_SURVEY_USER_SIGN_LOG不满足过滤条件_T_EDF_TASK发生变化(){
		test_数据清理();
		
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
        		"查看定损_WHERE验证_T_EDF_TASK_V1.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        
        String[] requestDataFileNames={
        		"查看定损_WHERE验证_MC_SURVEY_USER_SIGN_LOG_V1.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        String[] requestDataFileNames1={
        		"查看定损_WHERE验证_MC_SURVEY_USER_SIGN_LOG_V2.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList1=getOriginalMessage(sysCode,requestDataFileNames1);
        List<ConsumerRecord<String,String>> requestConsumerRecordList1=createKAFKARecordList(requestOriginalMessageList1,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList1,batchOffsetInfo);
        
        String tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="2792d5|8000662280";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),Matchers.is("A000016066098180000000000000_0"));
	
        String[] requestDataFileNames2={
        		"查看定损_WHERE验证_T_EDF_TASK_V2.json"
        };
        sysCode="CLMBUSI";
        List<String> requestOriginalMessageList2=getOriginalMessage(sysCode,requestDataFileNames2);
        List<ConsumerRecord<String,String>> requestConsumerRecordList2=createKAFKARecordList(requestOriginalMessageList2,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList2,batchOffsetInfo);
        
        tableName="CLAIM_DWD_MAX_SURVEY_USER_SIGN";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2792d5|8000662280";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("scn_opertype_tab_ydlpbusi_max_mc_survey_user_sign_log_max_mc_survey_user_sign_log"),Matchers.is("A000016066098180000000000000_0"));
	}
}
