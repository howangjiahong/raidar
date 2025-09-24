package com.fulan.ads.test;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_核赔通过案件 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		{
			String[][] indexM={
					{"PRPLCLAIM","fc746a|ADFA202045010000026380"},
					{"PRPLCOMPENSATE","864db7|CDFA202045010710N00128"},
					{"MAX_PRPLCOMPENSATE","cc8ed6|RDFA320200000017399523|ADFA202045010000026380"},
					{"MAX_PRPLCOMPENSATE","cc8ed6|RDFA320200000017399523|ADFA202045010000026380|A000015994712780000000000000"},
					{"PRPLREGIST","e9f798|RDFA320200000017399523"},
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
					{"PRPLCLAIM_INDEX_2","e9f798|RDFA320200000017399523|fc746a|ADFA202045010000026380"},
					{"PRPLCLAIM_INDEX_1","cc8ed6|RDFA320200000017399523|ADFA202045010000026380|fc746a|ADFA202045010000026380"},
					{"PRPLCOMPENSATE_INDEX_2","cc8ed6|RDFA320200000017399523|ADFA202045010000026380|864db7|CDFA202045010710N00128"},
					{"PRPLCOMPENSATE_INDEX_1","e9f798|RDFA320200000017399523|864db7|CDFA202045010710N00128"},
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
					{"CLAIM_DWD_APPROVED_CLM_INFO","e9f798|RDFA320200000017399523"},
					{"CLAIM_DWD_APPROVED_CLM_MONY","864db7|CDFA202045010710N00128"},
					{"CLAIM_DWD_APPROVED_CLM_INFO","e9f798|RDFA320200000017399523"},
					{"CLAIM_DWS_APPROVED_CLM_CASHSUM","62247d|45010710|2020-09-07"},
					{"CLAIM_DWS_UNPENSATE_HIS_ACNUM","62247d|45010710"},
					{"CLAIM_DWS_UNPENSATE_HIS_ACNUM","62247d|45010710"},
					{"CLAIM_DWS_UNPENSATE_HIS_ACNUM1","62247d|45010710|2020-09-30"},
					{"CLAIM_DWS_APPROVED_CLM_ACNUM","62247d|45010710|2020-09-07"},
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
	public void test_核赔通过案件_错误的累加汇总表_混合险_商业险未通过(){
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
        		//"核损通过案件_不满足条件的数据入汇总表_PRPLCLAIM_V01.json",
        		"核损通过案件_不满足条件的数据入汇总表_PRPLCOMPENSATE_V01.json"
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
                "核损通过案件_不满足条件的数据入汇总表_PRPLREGIST_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
		
        /**
         * get 'CB_ZYY_ZHLP:CLAIM_DWS_APPROVED_CLM_ACNUM','62247d|45010710|2020-09-07'
         */
        String tableName="CLAIM_DWS_APPROVED_CLM_ACNUM";
        String physicalTableName=this.getSummaryHBaseTableName(tableName);
        String physicalTableRowKey="62247d|45010710|2020-09-07";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("regist_num"),Matchers.not(0));
        /**
         * claim_dws_approved_clm_cashsum 核赔通过金额应该为0
         * {"CLAIM_DWS_APPROVED_CLM_CASHSUM","62247d|45010710|2020-09-07"},
         */
        tableName="CLAIM_DWS_APPROVED_CLM_CASHSUM";
        physicalTableName=this.getSummaryHBaseTableName(tableName);
        physicalTableRowKey="62247d|45010710|2020-09-07";
        resultMap=baseDao.getRowMapByRowkey(physicalTableName, physicalTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(1));
        MatcherAssert.assertThat(resultMap.get("sumpaid"),Matchers.is("974.7"));
        //974.7
        PrintLogUtil.println(resultMap.get("sumpaid"));
        PrintLogUtil.println(resultMap.get("sumpaid"));
	}
}
