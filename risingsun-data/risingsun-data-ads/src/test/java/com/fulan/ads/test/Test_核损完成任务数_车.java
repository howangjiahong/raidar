package com.fulan.ads.test;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_核损完成任务数_车 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		{
			String[][] indexM={
					{"PRPDUSER","b8e75e|8000725698"},
					{"PRPLCARLOSSAPPROVAL","157848|C2020360103220000244"},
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
					{"PRPDUSER_INDEX_1","cf01ea|36010322|b8e75e|8000725698"},
					{"PRPLCARLOSSAPPROVAL_INDEX_1","b8e75e|8000725698|157848|C2020360103220000244"},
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
					{"CLAIM_DWD_APPROVED_CARINFO","157848|C2020360103220000244"},
					{"CLAIM_DWS_APPROVED_CARNUM","0d782d|2020-07-31|36010322"},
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
	public void test_核损完成任务数_汇总数据和物理表数据数据量不一致的问题(){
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
        		"核损完成任务数_车_汇总值不一致_prpduser_V01.json"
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
                "核损完成任务数_车_汇总值不一致_prplcarlossapproval_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
	}
	
	@Test
	public void test_核损完成任务数_汇总数据和物理表数据数据量不一致的问题_数据消费顺序改变(){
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
        		"核损完成任务数_车_汇总值不一致_prplcarlossapproval_V01.json"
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
        		"核损完成任务数_车_汇总值不一致_prpduser_V01.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
	}
	/**
	 * 'CB_ZYY_ZHLP:TECH_PHYSICAL_SUMMARY_MONITOR'  0  1601802292036 2020-10-04 17:04:52.036
'CB_ZYY_ZHLP:TECH_PHYSICAL_SUMMARY_MONITOR'  1  1601802286489        2020-10-04 17:04:46.489
'CB_ZYY_ZHLP:TECH_SUMMARY_MONITOR'           0  1601802292039        2020-10-04 17:04:52.039
	 */
	@Test
	public void test(){
		String time1=DateUtil.hbaseTimestampToDate(1601801839789l);
		PrintLogUtil.println("1601801839789---"+time1);
		
		String time2=DateUtil.hbaseTimestampToDate(1601802273081l);
		PrintLogUtil.println("1601802273081---"+time2);
		
//		String time3=DateUtil.hbaseTimestampToDate(1601802292039l);
//		PrintLogUtil.println("1601802292039---"+time3);
		//public static String hbaseTimestampToDate(long timestamp) {
		
	}
}
