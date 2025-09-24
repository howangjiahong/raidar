package com.fulan.ads.test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_待现场查勘任务数_V04_数据正向入库_数据回退 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	@Test
	public void test_CLAIM_DWD_RP_WAITING_DETAIL_待现场查勘任务_数据清理(){
		Test_待现场查勘任务数_V05_left数入库 haha=new Test_待现场查勘任务数_V05_left数入库();
		haha.test_数据清理();
		/**
		 * 系统号
		 */
		String sysCode="CLMBUSI";
		{
			/**
			 * T_EDF_TASK表数据清理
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
		}
		{
			/**
			 * 案件基本信息
			 * 'LP_ODS_INDEX:CLMBUSI_PRPLREGIST_INDEX_M','13c582|RDDH320150000003269437'
			 * 'LP_ODS:CLMBUSI_PRPLREGIST','13c582|RDDH320150000003269437'
			 */
			String tableName="PRPLREGIST";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="13c582|RDDH320150000003269437";
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="13c582|RDDH320150000003269437";
	        
	       
	        
	        Map<String,String> indbInfo=new HashMap<String,String>();
	        indbInfo.put(indexMName, indexMKey);
	        indbInfo.put(sourceName, sourceKey);
	        /**
	         * 数据清理
	         */
	        for(String name:indbInfo.keySet()){
	        	baseDao.deleteRow(name, indbInfo.get(name));
	        }
		}
		{
			/**
			 * 事故关联关系表
			 * 'LP_ODS_INDEX:CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_M','13c582|RDDH320150000003269437'
			 * 'LP_ODS:CLMBUSI_PRPLACCIDENTCASERELATED','13c582|RDDH320150000003269437'
			 * 'LP_ODS_INDEX:CLMBUSI_PRPLACCIDENTCASERELATED_INDEX_1','24d7f4|G201505010000000000092|13c582|RDDH320150000003269437'
			 */
			String tableName="PRPLACCIDENTCASERELATED";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="13c582|RDDH320150000003269437";
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="13c582|RDDH320150000003269437";
	        
	        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
	        String index1Key="24d7f4|G201505010000000000092|13c582|RDDH320150000003269437";
	        
	        Map<String,String> indbInfo=new HashMap<String,String>();
	        indbInfo.put(indexMName, indexMKey);
	        indbInfo.put(sourceName, sourceKey);
	        indbInfo.put(index1Name, index1Key);
	        /**
	         * 数据清理
	         */
	        for(String name:indbInfo.keySet()){
	        	baseDao.deleteRow(name, indbInfo.get(name));
	        }
		}
		{
			/**
			 * 事故查勘基本信息表
			 * 'LP_ODS_INDEX:CLMBUSI_PRPLACCIDENTCHECK_INDEX_M','24d7f4|G201505010000000000092'
			 * 'LP_ODS:CLMBUSI_PRPLACCIDENTCHECK','24d7f4|G201505010000000000092' 
			 * 'LP_ODS_INDEX:CLMBUSI_PRPLACCIDENTCHECK_INDEX_1','bf160f|8000172087|24d7f4|G201505010000000000092'
			 * 
			 */
			String tableName="PRPLACCIDENTCHECK";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="24d7f4|G201505010000000000092";
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="24d7f4|G201505010000000000092";
	        
	        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
	        String index1Key="bf160f|8000172087|24d7f4|G201505010000000000092";
	        
	        Map<String,String> indbInfo=new HashMap<String,String>();
	        indbInfo.put(indexMName, indexMKey);
	        indbInfo.put(sourceName, sourceKey);
	        indbInfo.put(index1Name, index1Key);
	        /**
	         * 数据清理
	         */
	        for(String name:indbInfo.keySet()){
	        	baseDao.deleteRow(name, indbInfo.get(name));
	        }
		}
		{
			/**
			 * 员工基本信息表
			 * 'LP_ODS_INDEX:CLMBUSI_PRPDUSER_INDEX_M','59c1d3|8000137429'
			 * 'LP_ODS:CLMBUSI_PRPDUSER','59c1d3|8000137429'
			 */
			String tableName="PRPDUSER";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="59c1d3|8000137429";
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="59c1d3|8000137429";
	       
	        Map<String,String> indbInfo=new HashMap<String,String>();
	        indbInfo.put(indexMName, indexMKey);
	        indbInfo.put(sourceName, sourceKey);
	        /**
	         * 数据清理
	         */
	        for(String name:indbInfo.keySet()){
	        	baseDao.deleteRow(name, indbInfo.get(name));
	        }
		}
		{
			/**
			 * 机构代码表
			 * 'LP_ODS_INDEX:CLMBUSI_EDW_PRM_COMPANY_ORGAN_INDEX_M','bbf4c2|42011900'
			 * 'LP_ODS:CLMBUSI_EDW_PRM_COMPANY_ORGAN','bbf4c2|42011900'
			 */
			String tableName="EDW_PRM_COMPANY_ORGAN";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="bbf4c2|42011900";
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="bbf4c2|42011900";
	       
	        Map<String,String> indbInfo=new HashMap<String,String>();
	        indbInfo.put(indexMName, indexMKey);
	        indbInfo.put(sourceName, sourceKey);
	        /**
	         * 数据清理
	         */
	        for(String name:indbInfo.keySet()){
	        	baseDao.deleteRow(name, indbInfo.get(name));
	        }
		}
		{
			/**
			 * 删除物理表
			 *  get 'CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL','13c582|RDDH320150000003269437'
			 */
			String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
	        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
	        String physicalTableRowKey="13c582|RDDH320150000003269437";
	        
	        baseDao.deleteRow(physicalTableName,physicalTableRowKey);
		}
		{
			/**
			 * 删除汇总表的数据
			 * get 'CB_ZYY_ZHLP:CLAIM_DWS_RP_WAITING_ACNUM','a0ba1c|2015-05-01|42011900'
			 */
			String tableName="CLAIM_DWS_RP_WAITING_ACNUM";
	        String summaryTableName=this.getSummaryHBaseTableName(tableName);
	        String summaryTableRowKey="a0ba1c|2015-05-01|42011900";
	        
	        baseDao.deleteRow(summaryTableName,summaryTableRowKey);
		}
		{
			/**
			 * 未知数据
			 * get 'CB_ZYY_ZHLP:TMP_ACCUMULATED_DATA_MARK_PERSIST1H','13c582|RDDH320150000003269437|CLAIM_DWD_RP_WAITING_DETAIL|insert|regist_num|1'
			 */
			String tableName="TMP_ACCUMULATED_DATA_MARK_PERSIST1H";
			String tempTableName=this.getPhysicalHBaseTableName(tableName);
			String tempTableRowKey="13c582|RDDH320150000003269437|CLAIM_DWD_RP_WAITING_DETAIL|insert|regist_num|1";
			baseDao.deleteRow(tempTableName,tempTableRowKey);
		}
		{
			/**
			 * m_case_task表清理
			 * 'CB_ZYY_ZHLP:IDX_CLMBUSI_MC_CASE_TASK_INDEX_M','c4887b|123545'
			 * 'CB_ZJC:CLMBUSI_MC_CASE_TASK','c4887b|123545'
			 * 'CB_ZYY_ZHLP:IDX_CLMBUSI_MC_CASE_TASK_INDEX_1','d41d8c|RDDH320150000003269437|c4887b|123545'
			 * 'CB_ZJC:CLMBUSI_MAX_MC_CASE_TASK','c4887b|123545'
			 * 'CB_ZYY_ZHLP:IDX_CLMBUSI_MAX_MC_CASE_TASK_INDEX_1','d41d8c|RDDH320150000003269437|c4887b|123545'
			 */
			sysCode="YDLPBUSI";
			String tableName="MC_CASE_TASK";
	        String indexMName=this.getIndexMTableName(sysCode, tableName);
	        String indexMKey="c4887b|123545";
	        baseDao.deleteRow(indexMName,indexMKey);
	        
	        String sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        String sourceKey="c4887b|123545";
	        baseDao.deleteRow(sourceName,sourceKey);
			
	        String index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
	        String index1Key="d41d8c|RDDH320150000003269437|c4887b|123545";
	        baseDao.deleteRow(index1Name,index1Key);
			
	        tableName="MAX_MC_CASE_TASK";
	        sourceName=this.getSourceHBaseTableName(sysCode, tableName);
	        sourceKey="c4887b|123545";
	        baseDao.deleteRow(sourceName,sourceKey);
	        
	        index1Name=this.getSourceIndexHBaseTableName(sysCode, tableName+"_INDEX_1");
	        index1Key="d41d8c|RDDH320150000003269437|c4887b|123545";
	        baseDao.deleteRow(index1Name,index1Key);

		}
	}
	
	@Test
	public void test_简单冒烟(){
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
        		"CLMBUSI_待查勘案件数_机构代码表_EDW_PRM_COMPANY_ORGAN_V01.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        /**
         * 初始数据入库
         */
       List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
       List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
       messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
	}
	@Test
	public void test_物理表入库_CLAIM_DWD_RP_WAITING_DETAIL_从属表入库(){
		/**
		 * 数据清理
		 */
		test_CLAIM_DWD_RP_WAITING_DETAIL_待现场查勘任务_数据清理();
		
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
        		"CLMBUSI_待查勘案件数_案件基本信息表_prplregist_V01.json",
        		"CLMBUSI_待查勘案件数_事故案件关联表_prplaccidentcaserelated_V01.json",
        		"CLMBUSI_待查勘案件数_事故查勘信息基本表_prplaccidentcheck_V01.json",
				"CLMBUSI_待查勘案件数_案件基本信息表_PRPLACCIDENTINFO_V01.json",
        		"CLMBUSI_待查勘案件数_员工代码表_prpduser_V01.json",
        		"CLMBUSI_待查勘案件数_机构代码表_EDW_PRM_COMPANY_ORGAN_V01.json"
        		//"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * CLMBUSI_待查勘案件数_案件基本信息表_prplregist_V01.json 
         * CLMBUSI_待查勘案件数_事故案件关联表_prplaccidentcaserelated_V01.json
         * CLMBUSI_待查勘案件数_事故查勘信息基本表_prplaccidentcheck_V01.json
         * CLMBUSI_待查勘案件数_员工代码表_prpduser_V01.json
         * CLMBUSI_待查勘案件数_机构代码表_EDW_PRM_COMPANY_ORGAN_V01.json
         * CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json
         */
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String[] requestDataFileNames={
        		"CLMBUSI_待查勘案件数_移动app任务表_mc_case_task_V11_具备创建MAX条件_可以入物理表.json"
        };
        sysCode="YDLPBUSI";
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
	}
	/**
	 * 'LP_DWD:CLAIM_DWD_RP_WAITING_DETAIL','13c582|RDDH320150000003269437'
	 * putOne:'LP_DWS:CLAIM_DWS_RP_WAITING_ACNUM','a04032|20150501|42011900'
	 */
	@Test
	public void test_物理表入库_CLAIM_DWD_RP_WAITING_DETAIL_主属表入库(){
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
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
	}
	/**
	 * 正常数据入库
	 * 当where条件不满足的时候数据能正常回退（明细数据表和汇总表都能回退）
	 * 当left的数据发生变化的时候
	 * m_case_task的关联和过滤的问题
	 */
	@Test
	public void test_数据正常入库和汇总(){
		test_物理表入库_CLAIM_DWD_RP_WAITING_DETAIL_从属表入库();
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
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 提取物理表的数据
         * get 'CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL','13c582|RDDH320150000003269437'
         * CLAIM_DWD_RP_WAITING_DETAIL:13c582|RDDH320150000003269437
         */
        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
        String physicalTableRowKey="13c582|RDDH320150000003269437";
        /**
         * 断言物理表的字段是否符合预期
         * 车牌为空 bug
         * report_date 没有拼接字符串
         * etl_req_tm 为空
         */
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("casetp"),Matchers.is("1"));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("comname")),Matchers.is(true));
        //MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("42011900"));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get(Constants.ETL_CRT_TM)),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get(Constants.ETL_UPD_TM)),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("registno"),Matchers.is("RDDH320150000003269437"));
        MatcherAssert.assertThat(resultMap.get("reportdate"),Matchers.is("2015-05-01"));
        MatcherAssert.assertThat(resultMap.get("survey_user_code"),Matchers.is("8000137429"));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("survey_user_name")),Matchers.is(false));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_edw_prm_company_organ_edw_prm_company_organ")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_max_t_edf_task_max_t_edf_task")),Matchers.is(false));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_edw_prm_company_organ_edw_prm_company_organ")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sk_tab_clmbusi_max_t_edf_task_max_t_edf_task")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sk_tab_clmbusi_prpduser_prpduser")),Matchers.is(false));
        /**
         * 断言汇总数据是否符合预期
         * get 'CB_ZYY_ZHLP:CLAIM_DWS_RP_WAITING_ACNUM','a0ba1c|2015-05-01|42011900'
         */
        tableName="CLAIM_DWS_RP_WAITING_ACNUM";
        String summaryTableName=this.getSummaryHBaseTableName(tableName);
        String summaryTableRowKey="a0ba1c|2015-05-01|42011900";
        resultMap=baseDao.getRowMapByRowkey(summaryTableName, summaryTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("42011900"));
        MatcherAssert.assertThat(resultMap.get("reportdate"),Matchers.is("2015-05-01"));
        
        /**
         *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|42011900            value=1                                                                                                                                                                                                                       
 		 *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_name   value=regist_num                                                                                                                                                                                                                                                      
         *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_value  value=-1    
         */
        resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|42011900"),Matchers.is("1"));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_name"),Matchers.is("regist_num"));
       // MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_value"),Matchers.is("1"));
	}
	
	
	@Test
	public void test_数据重复投递(){
		test_物理表入库_CLAIM_DWD_RP_WAITING_DETAIL_从属表入库();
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
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V09_具备创建MAX条件_可以入物理表.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 提取物理表的数据
         * get 'CB_ZYY_ZHLP:CLAIM_DWD_RP_WAITING_DETAIL','13c582|RDDH320150000003269437'
         */
        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
        String physicalTableName=this.getPhysicalHBaseTableName(tableName);
        String physicalTableRowKey="13c582|RDDH320150000003269437";
        /**
         * 断言物理表的字段是否符合预期
         * 车牌为空 bug
         * report_date 没有拼接字符串
         * etl_req_tm 为空
         */
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("casetp"),Matchers.is("1"));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("comname")),Matchers.is(true));
        //MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("42011900"));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get(Constants.ETL_CRT_TM)),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get(Constants.ETL_UPD_TM)),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("registno"),Matchers.is("RDDH320150000003269437"));
        MatcherAssert.assertThat(resultMap.get("reportdate"),Matchers.is("2015-05-01"));
        MatcherAssert.assertThat(resultMap.get("survey_user_code"),Matchers.is("8000137429"));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("survey_user_name")),Matchers.is(false));
        //MatcherAssert.assertThat(resultMap.get("usercode"),Matchers.is("8000137429"));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_edw_prm_company_organ_edw_prm_company_organ")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_max_t_edf_task_max_t_edf_task")),Matchers.is(false));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_edw_prm_company_organ_edw_prm_company_organ")),Matchers.is(false));
        //MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sk_tab_clmbusi_edw_prm_company_organ_edw_prm_company_organ")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sk_tab_clmbusi_max_t_edf_task_max_t_edf_task")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sk_tab_clmbusi_prpduser_prpduser")),Matchers.is(false));
        /**
         * 断言汇总数据是否符合预期
         * get 'CB_ZYY_ZHLP:CLAIM_DWS_RP_WAITING_ACNUM','a0ba1c|2015-05-01|42011900'
         */
		
        tableName="CLAIM_DWS_RP_WAITING_ACNUM";
        String summaryTableName=this.getSummaryHBaseTableName(tableName);
        String summaryTableRowKey="a0ba1c|2015-05-01|42011900";
        resultMap=baseDao.getRowMapByRowkey(summaryTableName, summaryTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("42011900"));
        MatcherAssert.assertThat(resultMap.get("reportdate"),Matchers.is("2015-05-01"));
        Result hbaseResult=HbaseOperation.getRow(summaryTableName, summaryTableRowKey, 1);
        Cell registCell=hbaseResult.getColumnLatestCell("pi".getBytes(), "regist_num".getBytes());
        long regist_num=bytesToLong(CellUtil.cloneValue(registCell), 0, false);
        MatcherAssert.assertThat(regist_num,Matchers.is(10000l));
        /**
         *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|42011900            value=1                                                                                                                                                                                                                       
 		 *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_name   value=regist_num                                                                                                                                                                                                                                                      
         *  pi:summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_value  value=-1    
         */
        resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|42011900"),Matchers.is("1"));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_name"),Matchers.is("regist_num"));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_value"),Matchers.is("1"));
	
        /**
         * 再投递一遍数据
         */
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 再次查询汇总表的数据
         */
        resultMap=baseDao.getRowMapByRowkey(summaryTableName, summaryTableRowKey);
        registCell=hbaseResult.getColumnLatestCell("pi".getBytes(), "regist_num".getBytes());
        regist_num=bytesToLong(CellUtil.cloneValue(registCell), 0, false);
        MatcherAssert.assertThat(regist_num,Matchers.is(10000l));
        /**
         * 查询明细表的数据
         */
        resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|42011900"),Matchers.is("1"));
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_name"),Matchers.is("regist_num"));
       // MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rp_waiting_acnum_s1s_a0ba1c|2015-05-01|34010101_s1s_value"),Matchers.is("1"));
	}
	@Test
	public void test_数据回退触发的操作_请求的数据导致物理表的数据被删除_汇总表的数据被回退(){
		/**
		 * 数据正向操作
		 */
		test_数据正常入库和汇总();
		/**
		 * 准备数据执行回退操作
		 */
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
        		"CLMBUSI_待查勘案件数_事故任务表_t_edf_task_V10_基于V09_MAX触发回退操作_isphone_1.json"
        };
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        /**
         * 查询明细表的数据
         */
        /**
         * 查询明细表的数据
         * 明细数据不在库
         */
        String tableName="CLAIM_DWD_RP_WAITING_DETAIL";
        String physicalTableName=this.getPhysicalHBaseTableName(tableName); 
        String physicalTableRowKey="13c582|RDDH320150000003269437";
        
        
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        /**
         * 查询汇总数据
         */
        tableName="CLAIM_DWS_RP_WAITING_ACNUM";
        String summaryTableName=this.getSummaryHBaseTableName(tableName);
        String summaryTableRowKey="a0ba1c|2015-05-01|42011900";
        
        resultMap=baseDao.getRowMapByRowkey(summaryTableName, summaryTableRowKey);
        Result hbaseResult=HbaseOperation.getRow(summaryTableName, summaryTableRowKey, 1);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("comcode"),Matchers.is("42011900"));
        MatcherAssert.assertThat(resultMap.get("reportdate"),Matchers.is("2015-05-01"));
        /**
         * 汇总值为0
         */
        Cell registCell=hbaseResult.getColumnLatestCell("pi".getBytes(), "regist_num".getBytes());
        long regist_num=bytesToLong(CellUtil.cloneValue(registCell), 0, false);
        MatcherAssert.assertThat(regist_num,Matchers.is(0l));
        
	}

	 /**
     * 利用 {@link java.nio.ByteBuffer}实现byte[]转long
     * @param input
     * @param offset 
     * @param littleEndian 输入数组是否小端模式
     * @return
     */
    public  long bytesToLong(byte[] input, int offset, boolean littleEndian) { 
    	try
    	{
	        if(offset <0 || offset+8>input.length){
	        	return Long.valueOf(Bytes.toString(input));
	        }
	        ByteBuffer buffer = ByteBuffer.wrap(input,offset,8);
	        if(littleEndian){
	            // ByteBuffer.order(ByteOrder) 方法指定字节序,即大小端模式(BIG_ENDIAN/LITTLE_ENDIAN)
	            // ByteBuffer 默认为大端(BIG_ENDIAN)模式 
	            buffer.order(ByteOrder.LITTLE_ENDIAN);
	        }
	        return buffer.getLong();  
    	}
    	catch(Exception ex){
    		return 0;
    	}
    } 

	
}
