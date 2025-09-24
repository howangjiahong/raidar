package com.fulan.ads.test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_定损滞留延期的案件信息_汇总表数据异常测试 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"PRPDUSER","ac2380|8000630760"},
				{"PRPLCARLOSSAPPROVAL","8b0820|G202010010000000001531"},
				{"PRPLCLAIMLOSSITEMS","930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"PRPLREGIST","d6da62|RDFA320200000017592065"},
				{"T_EDF_TASK","02635d|193082956"},
				{"PRPDUSER","ac2380|8000630760"},
				{"PRPLCLAIMLOSSITEMS","930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"PRPLREGIST","d6da62|RDFA320200000017592065"},
				{"T_EDF_TASK","02635d|193082956"},
				{"PRPLCARLOSSAPPROVAL","8b0820|G202010010000000001531"},
				{"",""},
				{"",""},
				{"",""}
		};
		String[][] source_index={
				{"PRPDUSER_INDEX_1","2bb8dd|32010805|ac2380|8000630760"},
				{"PRPLCARLOSSAPPROVAL_INDEX_1","ac2380|8000630760|8b0820|G202010010000000001531"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"T_EDF_TASK_INDEX_1","d6da62|RDFA320200000017592065|02635d|193082956"},
				{"T_EDF_TASK_INDEX_2","8b0820|G202010010000000001531|02635d|193082956"},
				{"T_EDF_TASK_INDEX_2","8b0820|G202010010000000001531|02635d|193082956"},
				{"T_EDF_TASK_INDEX_3","ac2380|8000630760|02635d|193082956"},
				{"PRPDUSER_INDEX_1","2bb8dd|32010805|ac2380|8000630760"},
				{"PRPLCLAIMLOSSITEMS_INDEX_2","d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"PRPLCLAIMLOSSITEMS_INDEX_1","09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51"},
				{"T_EDF_TASK_INDEX_2","8b0820|G202010010000000001531|02635d|193082956"},
				{"T_EDF_TASK_INDEX_1","d6da62|RDFA320200000017592065|02635d|193082956"},
				{"T_EDF_TASK_INDEX_3","ac2380|8000630760|02635d|193082956"},
				{"PRPLCARLOSSAPPROVAL_INDEX_1","ac2380|8000630760|8b0820|G202010010000000001531"},
				{"",""},
				{"",""},
				{"",""}
		};
		
		String[][] dws_dwd={
				{"CLAIM_DWD_APPROVED_CARINFO","8b0820|G202010010000000001531"},
				{"CLAIM_DWD_APPROVED_CLM_INFO","d6da62|RDFA320200000017592065"},
				{"CLAIM_DWD_APPROVED_CARINFO","8b0820|G202010010000000001531"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","8b0820|G202010010000000001531"},
				{"CLAIM_DWS_APPROVED_CARNUM","176102|2020-10-31|32010805"},
				{"CLAIM_DWS_RPLOSS_DELAY_CARNUM","2bb8dd|32010805"},
				{"CLAIM_DWS_RPLOSS_DELAY_CARNUM1","72ae7d|2020-10-08|32010805"},
				{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","8b0820|G202010010000000001531"},
				{"",""},
				{"",""},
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
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V01(){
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0101_2020-10-01-08-21-20.json",
        		"定损滞留延期的案件信息_汇总异常_prplclaimlossitems_V0102_2020-10-01-09-06-43.json"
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
	
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
	}
	
	//@Test
	public void test_汇总表数据异常测试_1_V02(){
		test_汇总表数据异常测试_1_V01();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0201_2020-10-01-09-06-59.json",
        		"定损滞留延期的案件信息_汇总异常_prplregist_V0202_2020-10-01-09-06-43.json",
        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0203_2020-10-01-09-06-47.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V03(){
		test_汇总表数据异常测试_1_V02();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0301_2020-10-01-09-12-29.json",
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0401_2020-10-01-09-19-02.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
       // MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V05(){
		test_汇总表数据异常测试_1_V03();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0501_2020-10-01-10-00-15.json",
        		"定损滞留延期的案件信息_汇总异常_prplcarlossapproval_V0502_2020-10-01-10-19-22.json",
        		"定损滞留延期的案件信息_汇总异常_prplclaimlossitems_V0503_2020-10-01-10-19-22.json",
        		"定损滞留延期的案件信息_汇总异常_prplregist_V0504_2020-10-01-10-15-39.json",
//        		"定损滞留延期的案件信息_汇总异常_prplregist_V0505_2020-10-01-10-19-40.json",
//        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0506_2020-10-01-10-15-39.json",
//        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0507_2020-10-01-10-17-23.json",
//        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0508_2020-10-01-10-18-10.json",
//        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0509_2020-10-01-10-19-12.json"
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
        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V0506_2020-10-01-10-15-39.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1"));
 
		
	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V06(){
		test_汇总表数据异常测试_1_V05();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0601_2020-10-01-10-20-26.json",
        		"定损滞留延期的案件信息_汇总异常_prplregist_V0602_2020-10-01-10-20-30.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1"));
 
		
	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V07(){
		test_汇总表数据异常测试_1_V06();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0701_2020-10-01-10-24-22.json",
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0801_2020-10-01-10-26-32.json",
        		"定损滞留延期的案件信息_汇总异常_prpduser_V0901_2020-10-01-10-38-32.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1"));
 
		
	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V10(){
		test_汇总表数据异常测试_1_V07();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V1001_2020-10-01-10-42-32.json",
        		"定损滞留延期的案件信息_汇总异常_prplregist_V1002_2020-10-01-11-01-30.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
       // MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1"));
 
		
	}
	
	
	//@Test
	public void test_汇总表数据异常测试_1_V11(){
		test_汇总表数据异常测试_1_V10();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V1101_2020-10-01-11-02-32.json",
        		"定损滞留延期的案件信息_汇总异常_prplregist_V1102_2020-10-01-11-03-13.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        //MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("1"));
 
		
	}
	
	//@Test
	public void test_汇总表数据异常测试_1_V12(){
		test_汇总表数据异常测试_1_V11();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V1201_2020-10-01-11-06-32.json",
        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V1202_2020-10-01-11-50-05.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
//        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
//        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
//        hbaseTableRowKey="d6da62|RDFA320200000017592065";
//        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
//        MatcherAssert.assertThat(resultMap.size(),Matchers.is(0));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0"));
 
		
	}
	
	//@Test
	public void test_汇总表数据异常测试_1_V13(){
		test_汇总表数据异常测试_1_V12();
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
        		"定损滞留延期的案件信息_汇总异常_prpduser_V1301_2020-10-01-23-00-32.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPDUSER.usercode="+resultMap.get("usercode"));
        
        
        tableName="PRPLCLAIMLOSSITEMS";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLCLAIMLOSSITEMS.registno="+resultMap.get("registno"));
        
        tableName="PRPDUSER_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="2bb8dd|32010805|ac2380|8000630760";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_2";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLCLAIMLOSSITEMS_INDEX_1";
        hbaseTableName=this.getSourceIndexHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="09d7f3|CDDH20200002685689|930495|cea4a4944cbb45c3be345b8c9e217a51";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="PRPLREGIST";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        PrintLogUtil.println("XXXXXX=PRPLREGIST.registno="+resultMap.get("registno"));
        
        
        tableName="T_EDF_TASK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        hbaseTableRowKey="02635d|193082956";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        PrintLogUtil.println("XXXXXX=T_EDF_TASK.registno="+resultMap.get("registno"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.taskcatalog="+resultMap.get("taskcatalog"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.cancel="+resultMap.get("cancel"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.endtime="+resultMap.get("endtime"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.businesskey="+resultMap.get("businesskey"));
        PrintLogUtil.println("XXXXXX=T_EDF_TASK.inbox="+resultMap.get("inbox"));
        
        tableName="CLAIM_DWD_APPROVED_CLM_INFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="d6da62|RDFA320200000017592065";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        List<String> dws_sign=new ArrayList<String>();
        for(String key:resultMap.keySet()){
        	if (key.contains(Constants.SUMMARY_DEMILITER)) {
        		dws_sign.add(key);
			}
        }
        MatcherAssert.assertThat(dws_sign.size(),Matchers.is(0));

        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        // pi:summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805 timestamp=1602135419145, value=1      
        //MatcherAssert.assertThat(resultMap.get("summery_sign_s1s_claim_dws_rploss_delay_carnum_s1s_2bb8dd|32010805"),Matchers.is("1"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0"));
 
		
	}
	
	//@Test
	public void test_汇总表数据异常测试_1_V14_物理表条件为D(){
		test_汇总表数据异常测试_1_V13();
		
		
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
        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V1202_Test_V01.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));

        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0"));
	}
	//@Test
	public void test_汇总表数据异常测试_1_V15_物理表条件为D(){
		test_汇总表数据异常测试_1_V14_物理表条件为D();
		
		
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
        		"定损滞留延期的案件信息_汇总异常_t_edf_task_V1202_Test_V02.json"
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
        
        String tableName="PRPDUSER";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="ac2380|8000630760";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8b0820|G202010010000000001531";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));

        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0"));
	}
}
