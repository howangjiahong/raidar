package com.fulan.ads.test;

import java.util.HashMap;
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
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.exception.ErrorMessageUtil;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_大案_金额 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();

	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"PRPLPERSON","fadc70|CDDH20200000680322"},
				{"PRPLCLAIMLOSSITEMS","22c2f7|2540f75a89944f27acd179e76ef40c6d"},
				{"PRPLREGIST","4bbd55|RDFA320200000000381984"},
				{"PRPLPERSON","1dc774|CDDH20200000680323"},
				{"PRPLCLAIMLOSSITEMS","d5be26|2540f75a89944f27acd179e76ef40c7d"},
				{"PRPLPERSON","5662f2|CDDH20200000680324"},
				{"PRPLCLAIMLOSSITEMS","89b48d|2540f75a89944f27acd179e76ef40c8d"},
				{"PRPLPERSON","03e416|CDDH20200000680326"},
				{"PRPLCLAIMLOSSITEMS","51e643|2540f75a89944f27acd179e76ef40d1d"},
				{"PRPLPERSON","54b904|CDDH20200000680325"},
				{"PRPLCLAIMLOSSITEMS","0b3cef|2540f75a89944f27acd179e76ef40c9d"},
				{"PRPLCASEGUIDANCEVRIFY","5ad546|c1a44963ec794677881eec882a3e78eb"},
				{"MAX_PRPLCASEGUIDANCEVRIFY","4bbd55|RDFA320200000000381984"},
				{"PRPLCLAIMLOSSITEMS","4c01ca|2540f75a89944f27acd179e76ef40d2d"},
				
				{"PRPLPERSON","e5d1a3|CDDH20200000680327"},
				{"PRPLCLAIMLOSSITEMS","4c01ca|2540f75a89944f27acd179e76ef40d2d"},
				{"PRPLCLAIM","0b85eb|ADFA202033010000000164"},
				{"PRPLCLAIM","546ef8|ADFA202033010000000165"},
				{"PRPLCLAIM","edc621|ADFA202033010000000168"},
				{"PRPLCLAIM","4bbd55|RDFA320200000000381984"},
				{"PRPLCLAIM","2fa570|ADFA202033010000000166"},
				{"PRPLCLAIM","895083|ADFA202033010000000167"}
				
		};
		String[][] source_index={
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|22c2f7|2540f75a89944f27acd179e76ef40c6d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","fadc70|CDDH20200000680322|22c2f7|2540f75a89944f27acd179e76ef40c6d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","1dc774|CDDH20200000680323|d5be26|2540f75a89944f27acd179e76ef40c7d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|d5be26|2540f75a89944f27acd179e76ef40c7d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","5662f2|CDDH20200000680324|89b48d|2540f75a89944f27acd179e76ef40c8d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|89b48d|2540f75a89944f27acd179e76ef40c8d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","03e416|CDDH20200000680326|51e643|2540f75a89944f27acd179e76ef40d1d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|51e643|2540f75a89944f27acd179e76ef40d1d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","54b904|CDDH20200000680325|0b3cef|2540f75a89944f27acd179e76ef40c9d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|0b3cef|2540f75a89944f27acd179e76ef40c9d"},
				
				{"PRPLCLAIMLOSSITEMS_INDEX_1","e5d1a3|CDDH20200000680327|4c01ca|2540f75a89944f27acd179e76ef40d2d"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","4bbd55|RDFA320200000000381984|4c01ca|2540f75a89944f27acd179e76ef40d2d"},
				{"PRPLCLAIM_INDEX_1","e6784c|RDFA320200000000381984|ADFA202033010000000164|0b85eb|ADFA202033010000000164"},
				{"PRPLCLAIM_INDEX_2","4bbd55|RDFA320200000000381984|0b85eb|ADFA202033010000000164"},
				{"PRPLCLAIM_INDEX_2","4bbd55|RDFA320200000000381984|546ef8|ADFA202033010000000165"},
				{"PRPLCLAIM_INDEX_1","c1456b|RDFA320200000000381984|ADFA202033010000000165|546ef8|ADFA202033010000000165"},
				{"PRPLCLAIM_INDEX_2","4bbd55|RDFA320200000000381984|edc621|ADFA202033010000000168"},
				{"PRPLCLAIM_INDEX_1","6336ad|RDFA320200000000381984|ADFA202033010000000168|edc621|ADFA202033010000000168"},
				{"PRPLCLAIM_INDEX_2","4bbd55|RDFA320200000000381984|895083|ADFA202033010000000167"},
				{"PRPLCLAIM_INDEX_1","c31611|RDFA320200000000381984|ADFA202033010000000167|895083|ADFA202033010000000167"},
				{"",""},
				{"",""}
		};

		String[][] dws_dwd={
				{"CLAIM_DWD_APPROVED_CLM_INFO","4bbd55|RDFA320200000000381984"},
				{"CLAIM_DWD_OVERTIME_CASESINFO","4bbd55|RDFA320200000000381984"},
				{"CLAIM_DWD_RP_DETAIL_INFO","4bbd55|RDFA320200000000381984"},
				{"CLAIM_DWS_GREAT_RP_NUM","4bbd55|RDFA320200000000381984"},
				{"CLAIM_DWS_RP_DAY_HOUR_NUM","e84af3|2020-09-10 13|5329012"},
				{"CLAIM_DWS_GREAT_RP_NUM","c2dae7|5329012|2020-09-10"},
				{"CLAIM_DWS_GREAT_RP_NUM","c2dae7|5329012|2020-05-28"},
				{"CLAIM_DWS_GREAT_RP_NUM","c2dae7|5329012|2020-09-10"},
				{"CLAIM_DWS_GREAT_RP_NUM","c2dae7|5329012|2020-05-29"},
				{"CLAIM_DWS_GREAT_RP_NUM","c2dae7|5329012|2020-05-30"},
				{"",""},
				{"",""},
				{"",""}
			
		};


		sysCode="YDLPBUSI";
		String[][] indexM_YDLPBUSI={
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};
		String[][] source_index_YDLPBUSI={
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};
		
		String[][] dws_dwd_YDLPBUSI={
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};
		this.delete(indexM, source_index, dws_dwd, indexM_YDLPBUSI, source_index_YDLPBUSI, dws_dwd_YDLPBUSI);
	}
	@Test
	public void test_prplclaim_数据入库_案件明细表没有数据_抛出异常(){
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
        		"大案_金额_PRPLCIAIM.json"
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
        
       

        String tableName="CLAIM_DWD_RP_DETAIL_INFO";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("sumclaim")),Matchers.is(false));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplregist_prplregist")),Matchers.is(true));
	}
	@Test
	public void test_案件明细表正常入库(){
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
        		"大案_明细_PRPLREGIST.json"
        }; 		
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="PRPLREGIST";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
	}
	
	@Test
	public void test_案件明细表存在_立案金额数据入库(){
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
        		"大案_明细_PRPLREGIST.json"
        		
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
        		"大案_金额_PRPLCIAIM.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        HashMap<String, Object> executeResultMap=messageProcessService.getProcessResultMap();
        List<SourceRecord> sourceLists=(List<SourceRecord>) executeResultMap.get("sourceList");
        SourceRecord sourceRecord=sourceLists.get(0);
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getMessageErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSourceErrMap().size(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getPhysicalErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSummaryErrMap().size(),Matchers.is(0));
        
        String tableName="CLAIM_DWD_RP_DETAIL_INFO";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000164_num"),Matchers.is("40000"));
        MatcherAssert.assertThat(resultMap.get("sumclaim"),Matchers.is("40000.0"));
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000164_claimdate"),Matchers.is("2020-05-28 18:18:59"));
        MatcherAssert.assertThat(resultMap.get("001_loss_person_num_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("001_max_claim_amt_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("is_com_1_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_2_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_3_case"),Matchers.is("1"));

        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-28";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("1"));
	}
	
	
	@Test
	public void test_案件明细表存在_立案金额数据D操作_物理表数据回退(){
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
        		"大案_明细_PRPLREGIST.json",
        		"大案_金额_PRPLCIAIM.json"
        		
        }; 	
        Map<String, String> batchOffsetInfo=createKafkaBatchMap(topic);
        batchOffsetInfo.put("k_partitionId", "999");
        /**
         * 初始数据入库
         */
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String tableName="CLAIM_DWS_GREAT_RP_NUM";
        String hbaseTableName=this.getSummaryHBaseTableName(tableName);
        String hbaseTableRowKey="c2dae7|5329012|2020-05-28";//"c2dae7|5329012|2020-05-28";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        
        String[] requestDataFileNames={
        		"大案_金额_PRPLCIAIM_v2.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        HashMap<String, Object> executeResultMap=messageProcessService.getProcessResultMap();
        List<SourceRecord> sourceLists=(List<SourceRecord>) executeResultMap.get("sourceList");
        SourceRecord sourceRecord=sourceLists.get(0);
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getMessageErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSourceErrMap().size(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getPhysicalErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSummaryErrMap().size(),Matchers.is(0));
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000164_num"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("sumclaim"),Matchers.is("0.0"));
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000164_claimdate"),Matchers.is("2020-05-28 18:18:59"));
        MatcherAssert.assertThat(resultMap.get("001_loss_person_num_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("001_max_claim_amt_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("is_com_1_case"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("is_com_2_case"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("is_com_3_case"),Matchers.is("0"));

        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-28";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("0"));
	}
	@Test
	public void test_案件明细表存在_两个立案_立案时间一致(){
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
        		"大案_明细_PRPLREGIST.json",
        		"大案_金额_PRPLCIAIM.json"
        		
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
        		"大案_金额_PRPLCIAIM_v3.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        
        HashMap<String, Object> executeResultMap=messageProcessService.getProcessResultMap();
        List<SourceRecord> sourceLists=(List<SourceRecord>) executeResultMap.get("sourceList");
        SourceRecord sourceRecord=sourceLists.get(0);
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getMessageErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSourceErrMap().size(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getPhysicalErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSummaryErrMap().size(),Matchers.is(0));
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000165_num"),Matchers.is("40000"));
        MatcherAssert.assertThat(resultMap.get("sumclaim"),Matchers.is("80000.0"));
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000165_claimdate"),Matchers.is("2020-05-28 18:18:59"));
        MatcherAssert.assertThat(resultMap.get("001_loss_person_num_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("001_max_claim_amt_warning_code"),Matchers.not("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_1_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_2_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_3_case"),Matchers.is("1"));

        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-28";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("1"));
	}
	@Test
	public void test_案件明细表存在_两个立案_立案时间不一致(){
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
        		"大案_明细_PRPLREGIST.json",
        		"大案_金额_PRPLCIAIM.json"
        		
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
        		"大案_金额_PRPLCIAIM_v4.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        HashMap<String, Object> executeResultMap=messageProcessService.getProcessResultMap();
        List<SourceRecord> sourceLists=(List<SourceRecord>) executeResultMap.get("sourceList");
        SourceRecord sourceRecord=sourceLists.get(0);
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getMessageErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSourceErrMap().size(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getPhysicalErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSummaryErrMap().size(),Matchers.is(0));
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000166_num"),Matchers.is("40000"));
        MatcherAssert.assertThat(resultMap.get("sumclaim"),Matchers.is("80000.0"));
        MatcherAssert.assertThat(resultMap.get("sn_claimno_ADFA202033010000000166_claimdate"),Matchers.is("2020-05-29 18:18:59"));
        MatcherAssert.assertThat(resultMap.get("001_loss_person_num_warning_code"),Matchers.not("0"));
        MatcherAssert.assertThat(resultMap.get("001_max_claim_amt_warning_code"),Matchers.not("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_1_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_2_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_3_case"),Matchers.is("1"));

        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-28";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("1"));
        
        
        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-29";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("1"));
	}
	
	@Test
	public void test_案件明细表存在_两个立案_两次累加达标_立案时间不一致(){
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
        		"大案_明细_PRPLREGIST.json",
        		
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
        		"大案_金额_PRPLCIAIM_v5.json",
        		"大案_金额_PRPLCIAIM_v6.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        HashMap<String, Object> executeResultMap=messageProcessService.getProcessResultMap();
        List<SourceRecord> sourceLists=(List<SourceRecord>) executeResultMap.get("sourceList");
        SourceRecord sourceRecord=sourceLists.get(0);
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getMessageErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSourceErrMap().size(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getPhysicalErrNum(),Matchers.is(0));
        MatcherAssert.assertThat(sourceRecord.getOriMessage().getSummaryErrMap().size(),Matchers.is(0));
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RP_DETAIL_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="4bbd55|RDFA320200000000381984";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        MatcherAssert.assertThat(resultMap.get("sumclaim"),Matchers.is("40001.0"));
        MatcherAssert.assertThat(resultMap.get("is_com_1_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_2_case"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("is_com_3_case"),Matchers.is("1"));

        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-30";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("com_2_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_1_case_num"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("com_3_case_num"),Matchers.is("1"));
        
        
        tableName="CLAIM_DWS_GREAT_RP_NUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="c2dae7|5329012|2020-05-29";//"c2dae7|5329012|2020-05-28";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));

	}
}
