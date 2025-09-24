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
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_验证数据回退 extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	
	public void test_数据清理(){
		String sysCode="CLMBUSI";
		{
			String[][] indexM={
					{"PRPDUSER","ac2380|8000630760"},
					{"PRPLCLAIMLOSSITEMS","1069a3|57b2876edfa744e3af28061f66a333c9"},
					{"PRPLREGIST","b3728d|RDFA320200000017592971"},
					{"T_EDF_TASK","8ffdef|193091578"},
					{"PRPLCARLOSSAPPROVAL","29d4b0|C2020320108050004439"},
					{"PRPDUSER","4f5e2f|8000503007"},
					{"MAX_T_EDF_TASK_BUSINESSKEY","2191bf|G202010010000000002392"},
					{"",""},
					{"",""},
					{"",""},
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
					{"PRPDUSER_INDEX_1","2bb8dd|32010805|ac2380|8000630760"},
					{"PRPLCLAIMLOSSITEMS_INDEX_2","b3728d|RDFA320200000017592971|1069a3|57b2876edfa744e3af28061f66a333c9"},
					{"PRPLCLAIMLOSSITEMS_INDEX_1","1b8b4c|CDDH20200002687365|1069a3|57b2876edfa744e3af28061f66a333c9"},
					{"T_EDF_TASK_INDEX_2","2191bf|G202010010000000002392|8ffdef|193091578"},
					{"T_EDF_TASK_INDEX_1","b3728d|RDFA320200000017592971|8ffdef|193091578"},
					{"T_EDF_TASK_INDEX_3","ac2380|8000630760|8ffdef|193091578"},
					{"PRPLCARLOSSAPPROVAL_INDEX_1","ac2380|8000630760|50d46e|C2020320108050004437"},
					{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_2","ac2380|8000630760|2191bf|G202010010000000002392"},
					{"MAX_T_EDF_TASK_BUSINESSKEY_INDEX_1","b3728d|RDFA320200000017592971|2191bf|G202010010000000002392"},
					{"",""},
					{"",""},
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
					{"CLAIM_DWD_APPROVED_CARINFO","2191bf|G202010010000000002392"},
					{"CLAIM_DWS_RPLOSS_DELAY_CARNUM1","1ca6b1|2020-10-14|32010805"},
					{"CLAIM_DWS_RPLOSS_DELAY_CARNUM","2bb8dd|32010805"},
					{"CLAIM_DWD_RPLOSS_DELAY_CARINFO","2191bf|G202010010000000002392"},
					{"CLAIM_DWD_APPROVED_CARINFO","8ffdef|193091578"},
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
	public void test_物理表数据正常入库(){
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
        		"验证数据回退_prpduser_V0101.json",
        		"验证数据回退_prplcarlossapproval_V0101.json",
        		"验证数据回退_prplclaimlossitems_V0101.json",
        		"验证数据回退_prplregist_V0101.json"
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
                "验证数据回退_t_edf_task_V0101.json"
        };
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8ffdef|193091578";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
	}
	@Test
	public void test_t_edf_task触发回退操作(){
		test_物理表数据正常入库();
		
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
        		"验证数据回退_t_edf_task_V0102_触发回退.json"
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
	
        String tableName="";
        String hbaseTableName="";
        String hbaseTableRowKey="";
        Map<String,String> resultMap=new HashMap<String,String>();
        
        tableName="CLAIM_DWD_RPLOSS_DELAY_CARINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="8ffdef|193091578";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        tableName="CLAIM_DWS_RPLOSS_DELAY_CARNUM";
        hbaseTableName=this.getSummaryHBaseTableName(tableName);
        hbaseTableRowKey="2bb8dd|32010805";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("task_num"),Matchers.is("0"));
	}
	@Test
	public void test_触发删除_V2(){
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
        		"验证数据回退_t_edf_task_V0201_触发回退.json"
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
	}
	@Test
	public void test(){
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
        		"回退异常验证_PRPDUSER.json"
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
	}
	
	/*
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:accountcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:address','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:age','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:assesscompanycode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:assessorcertificateno','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:authenticrank','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:birthday','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:checkyear','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:codeflag','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:comcode','31010137' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:commit_timestamp','2020-10-15 02:00:24' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:companyyear','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:contractype','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:countrycode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:createdate','2020-10-14 00:00:00' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:currentyearintegral','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:datainserttime','2020-10-15 02:00:28' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:defeatlogtimes','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:dml_type','U' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:effective','1' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:email','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_inst_dttm','2020-10-29 23:53:49.962' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_job','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_src','CLMBUSI' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_stat_cd','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_sys_cd','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:etl_upd_dttm','2020-10-29 23:53:49.962' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:evaluationgrade','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:expertback','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:expertfieldcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:faxnumber','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:firstlogin','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:flag','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:goodkind','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:identifynumber','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:identifytype','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:inserttimeforhis','2015-04-30 21:14:09' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:isnationwide','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:jobrank','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:locktime','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:loginsystem','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:makecom','31010137' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:marriage','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:mobile','11' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:nationality','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:newusercode','8000503007' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:oldpassword','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:oldusercode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:opTs','2020-10-29 23:53:49.962' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:operatetimeforhis','2020-10-15 02:00:23' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:operationType','I' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:orig_etl_jobdate','20201014' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:orig_etl_systime','2020-10-15 03:30:04' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:outpositiontime','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:owner','CLMBUSI' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:partintime','2015-01-20 00:00:00' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:password','9E6B4ECF55EAD4A05B51884DCF360656' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:passwordexpiredate','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:passwordsetdate','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:phone','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:position1','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:positioncertificateno','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:positioncode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:positionname','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:positionno','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:positionstatus','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:postalcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:postcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:postname','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:priority','A00' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:priority_original','A00' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:professionalno','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:rankcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:rankname','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:scn','A000000000000000000000000000' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:scn_original','0' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:seal','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:seqid','0' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:servicearea','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:sex','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:signstatus','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:src_sys','CLMBUSI' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:titlecode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:titlelevel','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:titlename','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:totalintegral','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:usercode','8000503007' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:userename','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:username','\xE9\x99\x86\xE7\xBA\xAF' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:usertype','1' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:validdate','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:validstatus','1' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:vocationcode','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:workphone','' 
	put 'CB_ZJC:CLMBUSI_PRPDUSER','4f5e2f|8000503007','pi:workyear','' 
	*/

}
