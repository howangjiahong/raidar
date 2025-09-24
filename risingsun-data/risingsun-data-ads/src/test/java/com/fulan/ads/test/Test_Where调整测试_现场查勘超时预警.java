package com.fulan.ads.test;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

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

public class Test_Where调整测试_现场查勘超时预警 extends OdsTestBase{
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
				{"PRPLACCIDENTCASERELATED","00d300|RDFA320200000017713868"},
				{"PRPLACCIDENTINFO","937e8b|G202010160000000005927"},
				{"PRPLREGIST","00d300|RDFA320200000017713868"},
				{"PRPLACCIDENTCHECK","937e8b|G202010160000000005927"},
				{"PRPDUSER","591313|8000766879"},
				{"",""},
				{"",""}
		};
		String[][] source_index={
				{"PRPLACCIDENTCASERELATED_INDEX_1","937e8b|G202010160000000005927|00d300|RDFA320200000017713868"},
				{"PRPLACCIDENTINFO_INDEX_1","4dc0b2|370000|370700|370725|937e8b|G202010160000000005927"},
				{"PRPLACCIDENTCHECK_INDEX_1","dc6cdd|adju15sewh|937e8b|G202010160000000005927"},
				{"PRPDUSER_INDEX_1","df906f|33011310|591313|8000766879"},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};

		String[][] dws_dwd={
				{"CLAIM_DWD_OVERTIME_CASESINFO","00d300|RDFA320200000017713868"},
				{"CLAIM_DWD_RP_DETAIL_INFO","00d300|RDFA320200000017713868"},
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
				{"",""}
		};
		String[][] source_index_YDLPBUSI={
				{"",""},
				{"",""},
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

	@Test
	public void test_主表存在_从表不存在_物理表数据存在(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        String tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="00d300|RDFA320200000017713868";

        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck")),Matchers.is(true));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
	}

	@Test
	public void test_主表存在_从表存在_满足where条件_物理表数据存在(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);


        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);

        String tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        String hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        String hbaseTableRowKey="00d300|RDFA320200000017713868";

        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck")),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("A000104368449759720081249674"));

	}

	@Test
	public void test_主表存在_从表存在_满足Where条件的先入库_不满足where条件后入库_物理表数据存在_状态为D(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(true));

        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));

        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck")),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("A000104368449759720081249674"));



        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);

        tableName="PRPLACCIDENTCHECK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
        hbaseTableRowKey="937e8b|G202010160000000005927";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(false));


        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));

        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck")),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("1"));
        MatcherAssert.assertThat(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("A000104368449759730081249674"));
	}
	@Test
	public void test_主表存在_从表存在_满足Where条件_但是状态为D(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);
        
        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate无值_D.json"
        };
        
        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);
        
        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(true));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
        
        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));
        MatcherAssert.assertThat(resultMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("D"));                                                                                                    
	}
	@Test
	public void test_主表存在_从表存在_满足Where条件的先入库_不满足where条件后入库_再入库一条不满足WHERE的D数据_物理表数据存在_状态为U(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(true));

        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);

        tableName="PRPLACCIDENTCHECK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
        hbaseTableRowKey="937e8b|G202010160000000005927";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(false));


        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));


        String[] requestDataFileNames1={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值_D.json"
        };

        List<String> requestOriginalMessageList1=getOriginalMessage(sysCode,requestDataFileNames1);
        List<ConsumerRecord<String,String>> requestConsumerRecordList1=createKAFKARecordList(requestOriginalMessageList1,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList1,batchOffsetInfo);

        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("U"));

        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck")),Matchers.is(false));
        MatcherAssert.assertThat(resultMap.get("ori_opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("D"));
        MatcherAssert.assertThat(resultMap.get("opertype_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("0"));
        MatcherAssert.assertThat(resultMap.get("scn_tab_clmbusi_prplaccidentcheck_prplaccidentcheck"),Matchers.is("A000104368449759740081249674"));
	}
	@Test
	public void test_主表存在_从表存在_不满足where条件_物理表数据存在_状态为D(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(true));

        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);

        tableName="PRPLACCIDENTCHECK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
        hbaseTableRowKey="937e8b|G202010160000000005927";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(false));


        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
	}

	@Test
	public void test_主表存在_从表存在_非where条件(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json",
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值.json"

        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);

        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(false));

        String[] requestDataFileNames={
                "Where调整测试_现场查勘超时预警_PRPDUSER.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);

        tableName="PRPDUSER";
        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
        hbaseTableRowKey="591313|8000766879";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));


        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
	}


	//-----------------
	@Test
	public void test_主表存在_从表存在_不满足where条件_不执行回退_物理表数据不存在(){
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
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTCASERELATED.json",
        		"Where调整测试_现场查勘超时预警_PRPLACCIDENTINFO.json"
        		//"Where调整测试_现场查勘超时预警_PRPLREGIST.json"
        };
        List<String> dependOriginalMessageList=getOriginalMessage(sysCode,dependDataFileNames);
        List<ConsumerRecord<String,String>> dependConsumerRecordList=createKAFKARecordList(dependOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,dependConsumerRecordList,batchOffsetInfo);


        String[] requestDataFileNames={
        		"Where调整测试_现场查勘超时预警_PRPLREGIST.json"
        };

        List<String> requestOriginalMessageList=getOriginalMessage(sysCode,requestDataFileNames);
        List<ConsumerRecord<String,String>> requestConsumerRecordList=createKAFKARecordList(requestOriginalMessageList,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList,batchOffsetInfo);


        String tableName="PRPLACCIDENTCHECK";
        String hbaseTableName=this.getSourceHBaseTableName(sysCode, tableName);
        String hbaseTableRowKey="937e8b|G202010160000000005927";
        Map<String,String> resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(true));

        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));

        String[] requestDataFileNames1={
                "Where调整测试_现场查勘超时预警_PRPLACCIDENTCHECK_checkdate有值.json"
        };

        List<String> requestOriginalMessageList1=getOriginalMessage(sysCode,requestDataFileNames1);
        List<ConsumerRecord<String,String>> requestConsumerRecordList1=createKAFKARecordList(requestOriginalMessageList1,batchOffsetInfo);
        messageProcessService.mainProcess(sysCode,requestConsumerRecordList1,batchOffsetInfo);

        tableName="PRPLACCIDENTCHECK";
        hbaseTableName=this.getSourceHBaseTableName(sysCode,tableName);
        hbaseTableRowKey="937e8b|G202010160000000005927";
        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(StringUtil.isEmpty(resultMap.get("checkdate")),Matchers.is(false));


        tableName="CLAIM_DWD_OVERTIME_CASESINFO";
        hbaseTableName=this.getPhysicalHBaseTableName(tableName);
        hbaseTableRowKey="00d300|RDFA320200000017713868";

        resultMap=baseDao.getRowMapByRowkey(hbaseTableName, hbaseTableRowKey);
        MatcherAssert.assertThat(resultMap.size(),Matchers.not(0));
        MatcherAssert.assertThat(resultMap.get("operationType"),Matchers.is("D"));
	}
}
