package com.fulan.ads.test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang.StringUtils;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.Test;

import com.fulan.ads.service.impl.MessageProcessServiceImpl;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.cache.DwsConfigCache;
import com.fulan.dws.model.SummaryFallbackVO;
import com.fulan.dws.service.impl.SummaryReadLockServiceImpl;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;
import com.fulan.ods.unitTest.OdsTestBase;
import com.fulan.ods.util.CreateSourceExternalTableUtil;

public class Test_haha extends OdsTestBase{
	protected MessageProcessServiceImpl messageProcessService=new MessageProcessServiceImpl();
	protected IBaseDao baseDao=new BaseHBaseDaoImpl();
	protected ISourceFallbackService sourceFallbackService=new SourceFallbackServiceImpl();
	protected IPhysicalFallbackService physicalFallbackService=new PhysicalFallbackServiceImpl();
	protected ISourceRecordStepService sourceRecordStepService= new SourceRecordServiceImpl();
	protected PhysicalProcessService physicalProcessService= new PhysicalProcessServiceImpl();

	public void test_数据清理(){
		String sysCode="CLMBUSI";
		String[][] indexM={
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};
		String[][] source_index={
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""},
				{"",""}
		};
		
		String[][] dws_dwd={
				{"",""},
				{"",""},
				{"",""},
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
	@Test
	public void test_物理对象的date是否有SourceRecord(){
		
	}
	@Test
	public void test(){
		//http://cdh35.hadoop.ccic:8042/node/containerlogs/container_e23_1598261668102_846695_01_000002/bigdata_zhlp/stdout?start=-4096
		Map<String,String> map=new HashMap<String,String>();
		map.put("10","2");
		map.put("43","3-5");
		map.put("25","6");
		map.put("55","7");
		map.put("19","8|25-27|29");
		map.put("12","12");
		map.put("25","9");
		map.put("30","10");
		map.put("18","11");
		map.put("08","13-14");
		map.put("37","15-16");
		map.put("47","17-19");
		map.put("17","20");
		map.put("9","21|23");
		map.put("52","22|23");
		map.put("9","24");
		map.put("27","28");
		String fkid="859594";
		//         http://fkstr1:8042/node/containerlogs/container_e23_1598261668102_850164_01_000033/bigdata_zhlp/stdout?start=-4096
		String fk="http://fkstr1:8042/node/containerlogs/container_e23_1598261668102_"+fkid+"_01_fkstr2/bigdata_zhlp/stdout?start=-4096";
		for(String key:map.keySet()){
			String key1 = StringUtil.maskNumString(key, 2);
			String address="cdh"+key1+".hadoop.ccic";
			String ip=this.getIp(address);
			String values=map.get(key);
			String[] valueArr=values.split("\\|");
			for(String valueStr1:valueArr){
				String[] valueArr2=valueStr1.split("-");
				String begin=valueArr2[0];
				String end=begin;
				if(valueArr2.length>1){
					end=valueArr2[1];
				}
				
				for(int i=Integer.valueOf(begin);i<=Integer.valueOf(end);i++){
					String fkstr2=StringUtil.maskNumString(String.valueOf(i), 6);
					String fk2=fk.replaceAll("fkstr1", ip);
					fk2=fk2.replaceAll("fkstr2", fkstr2);
					System.out.println(fk2);
				}
			}
		}
		
	}
	
	private String getIp(String address){
		Map<String,String> map=new HashMap<String,String>();
		map.put("cdh01.hadoop.ccic","10.1.77.160");
		map.put("cdh02.hadoop.ccic","10.1.77.161");
		map.put("cdh03.hadoop.ccic","10.1.77.162");
		map.put("cdh04.hadoop.ccic","10.1.77.163");
		map.put("cdh05.hadoop.ccic","10.1.77.164");
		map.put("cdh06.hadoop.ccic","10.1.77.165");
		map.put("cdh07.hadoop.ccic","10.1.77.166");
		map.put("cdh08.hadoop.ccic","10.1.77.167");
		map.put("cdh09.hadoop.ccic","10.1.77.168");
		map.put("cdh10.hadoop.ccic","10.1.77.169");
		map.put("cdh11.hadoop.ccic","10.1.77.170");
		map.put("cdh12.hadoop.ccic","10.1.77.171");
		map.put("cdh13.hadoop.ccic","10.1.77.172");
		map.put("cdh14.hadoop.ccic","10.1.77.173");
		map.put("cdh15.hadoop.ccic","10.1.77.174");
		map.put("cdh16.hadoop.ccic","10.1.77.175");
		map.put("cdh17.hadoop.ccic","10.1.77.176");
		map.put("cdh18.hadoop.ccic","10.1.77.177");
		map.put("cdh19.hadoop.ccic","10.1.77.178");
		map.put("cdh20.hadoop.ccic","10.1.77.179");
		map.put("cdh21.hadoop.ccic","10.1.77.180");
		map.put("cdh22.hadoop.ccic","10.1.77.181");
		map.put("cdh23.hadoop.ccic","10.1.77.182");
		map.put("cdh24.hadoop.ccic","10.1.77.183");
		map.put("cdh25.hadoop.ccic","10.1.77.184");
		map.put("cdh26.hadoop.ccic","10.1.77.185");
		map.put("cdh27.hadoop.ccic","10.1.77.186");
		map.put("cdh28.hadoop.ccic","10.1.77.187");
		map.put("cdh29.hadoop.ccic","10.1.77.188");
		map.put("cdh30.hadoop.ccic","10.1.77.189");
		map.put("cdh31.hadoop.ccic","10.1.77.190");
		map.put("cdh32.hadoop.ccic","10.1.77.191");
		map.put("cdh33.hadoop.ccic","10.1.77.200");
		map.put("cdh34.hadoop.ccic","10.1.77.201");
		map.put("cdh35.hadoop.ccic","10.1.77.202");
		map.put("cdh36.hadoop.ccic","10.1.77.203");
		map.put("cdh37.hadoop.ccic","10.1.77.204");
		map.put("cdh38.hadoop.ccic","10.1.77.205");
		map.put("cdh39.hadoop.ccic","10.1.77.206");
		map.put("cdh40.hadoop.ccic","10.1.77.207");
		map.put("cdh41.hadoop.ccic","10.1.77.224");
		map.put("cdh42.hadoop.ccic","10.1.77.225");
		map.put("cdh43.hadoop.ccic","10.1.77.226");
		map.put("cdh44.hadoop.ccic","10.1.77.227");
		map.put("cdh45.hadoop.ccic","10.1.77.228");
		map.put("cdh46.hadoop.ccic","10.1.77.229");
		map.put("cdh47.hadoop.ccic","10.1.77.230");
		map.put("cdh48.hadoop.ccic","10.1.77.231");
		map.put("cdh49.hadoop.ccic","10.1.77.232");
		map.put("cdh50.hadoop.ccic","10.1.77.233");
		map.put("cdh51.hadoop.ccic","10.1.77.234");
		map.put("cdh52.hadoop.ccic","10.1.77.235");
		map.put("cdh53.hadoop.ccic","10.1.77.236");
		map.put("cdh54.hadoop.ccic","10.1.77.237");
		map.put("cdh55.hadoop.ccic","10.1.77.238");
		map.put("cdh56.hadoop.ccic","10.1.77.239");
		map.put("cdh57.hadoop.ccic","10.1.77.240");
		return map.get(address);
	}
	@Test
	public void test2(){
		SavePhysicalRecordVO entity=new SavePhysicalRecordVO();
		System.out.println(entity.isSaveResult());
	}
	
	public void getWhere(String whereInfo,String whereValue,PhysicalRecord physicalRecord) throws Exception{
		if(StringUtil.isEmpty(whereInfo)){
			return;
		}
		if(StringUtil.isEmpty(whereValue)){
			return;
		}
		LinkedList<String> whereList=this.getWhereInfo(whereInfo);
		LinkedList<String> whereValueList=this.getWhereInfo(whereValue);
		if(whereList.size()!=whereValueList.size()){
			throw new Exception();
		}
		Set<String> whereFailSourceAlias=new HashSet<String>();
		for(int i=0;i<whereList.size();i++){
			String where=whereList.get(i);
			String whereValueStr=whereValueList.get(i);
			if(where.indexOf(".")>0){
				String[] arr=where.split("\\.");
				String alias=arr[0];
				if(whereValueStr.equals("false")){
					//map.put(alias, whereValueStr);
					whereFailSourceAlias.add(alias);
				}
			}
			else{
				continue;
			}
		}
		physicalRecord.setWhereFailSourceAlias(whereFailSourceAlias);
	}
	public LinkedList<String> getWhereInfo(String whereInfo){
		LinkedList<String> list=new LinkedList<String>();
		String[] whereArr=whereInfo.split("and");
		for(int i=0;i<whereArr.length;i++){
			String temp=whereArr[i].trim();
			temp=temp.trim();
			if(temp.contains("or")){
				temp=temp.replaceAll("\\(", "");
				temp=temp.replaceAll("\\)", "");
				String[] tempArr=temp.split("or");
				for(int x=0;x<tempArr.length;x++){
					String temp3=tempArr[x];
					temp3=temp3.trim();
					if(temp3.contains("{")){
						String temp4=temp3.substring(temp3.lastIndexOf("{")+1, temp3.indexOf("}"));
						list.add(temp4);
					}
					else{
						list.add(temp3);
					}
				}
				continue;
			}
			if(temp.contains("{")){
				String temp3=temp.substring(temp.lastIndexOf("{")+1, temp.indexOf("}"));
				list.add(temp3);
			}
			else{
				list.add(temp);
			}
		}
		return list;
	}
	@Test
	public void test_3(){
		//${PRPLREGIST.allverifytime}<>'' and ${sumclaim}<>'' and  ( ${PRPLCLAIM.endcasedate}='' or ${PRPLCLAIM_2.endcasedate}='' ) 
		//false and false and ( true or true ) 
		String str1="$${PRPLREGIST.allverifytime}<>'' and ${sumclaim}<>'' and  ( ${PRPLCLAIM.endcasedate}='' or ${PRPLCLAIM_2.endcasedate}='' ) ";
		String str2="false and false and ( true or true ) ";
		System.out.println(str1.replaceAll("\\$\\$\\{", "\\$\\{"));
		LinkedList<String> list=this.getWhereInfo(str1);
		for(String str:list){
			System.out.println(str);
		}
		System.out.println("---------------------");
		
		LinkedList<String> list2=this.getWhereInfo(str2);
		for(String str:list2){
			System.out.println(str);
		}
//		String[] str1Arr=str1.split("and");
//		String[] str2Arr=str2.split("and");
//		for(int i=0;i<str1Arr.length;i++){
//			String temp=str1Arr[i].trim();
//			String temp2=str2Arr[i].trim();
//			
//			if(temp.contains("(")){
//				temp=temp.replaceAll("\\(", "");
//				temp=temp.replaceAll("\\)", "");
//				System.out.println(temp);
//				String[] tempArr=temp.split("or");
//				for(int x=0;x<tempArr.length;x++){
//					String temp3=tempArr[x];
//					System.out.println(temp3);
//					String temp4=temp.substring(temp3.lastIndexOf("{")+1, temp3.indexOf("}"));
//					System.out.println(temp4);
//				}
//			}
//			else{
//				System.out.println(temp);
//				String temp3=temp.substring(temp.lastIndexOf("{")+1, temp.indexOf("}"));
//				System.out.println(temp3);
//			}
////			System.out.println(temp.lastIndexOf("{"));
////			System.out.println(temp.indexOf("}"));
//			
////			System.out.println(temp2);
//		}
	
	}
	@Test
	public void test_4(){
		String str="PRPLREGIST.allverifytime";
		if(str.indexOf(".")>0){
			System.out.println("1");
			String[] arr=str.split("\\.");
			for(String str1:arr){
				System.out.println(str1);
			}
		}
		else{
			System.out.println("2");
		}
	}
	@Test
	public void test_5(){
		List<TargetTableInfo> targetTableList = DwsConfigCache.getTargetRelations("CLAIM_DWD_RP_DETAIL_INFO");
		for(TargetTableInfo targetTableInfo:targetTableList){
			System.out.println(targetTableInfo.getTargetTableName()+"--"+targetTableInfo.getOrder());
		}
	}
	@Test
	public void test_6(){
		//Date dateUnified(String date)
		//Date dateUnified(String date)
		String str="2020-10-10 10:10:10";
		Date date=DateUtil.dateUnified(str);
		System.out.println(DateUtil.formatDateToString(date,DateUtil.PATTERN_DATE));
		System.out.println(str.substring(0, 10));
	}
	
	@Test 
	public void test_7(){
		SummaryReadLockServiceImpl summaryReadLockServiceImpl=new SummaryReadLockServiceImpl();
		String tableName="CLAIM_DWD_RP_DETAIL_INFO";
		String rowkey="haha";
		long signValue=summaryReadLockServiceImpl.getReadLock(PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName), rowkey, "test", 0l);
		System.out.println("hha="+signValue);
		Map<String,String> valueMap=new HashMap<String,String>();
		valueMap.put("test1", "haha1");
		HbaseOperation.checkAndPutByLong(PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName),
				"pi", rowkey, valueMap, "test", signValue, CompareOperator.GREATER_OR_EQUAL, 1, null);

		
	}
	
	/** 
	 * 组合选择 
	 * @param dataList 待选列表 
	 * @param dataIndex 待选开始索引 
	 * @param resultList 前面（resultIndex-1）个的组合结果 
	 * @param resultIndex 选择索引，从0开始 
	 */  
	private static void combinationSelect(String[] dataList, int dataIndex, String[] resultList, int resultIndex) {  
	    int resultLen = resultList.length;  
	    int resultCount = resultIndex + 1;  
	    if (resultCount > resultLen) { // 全部选择完时，输出组合结果  
	        System.out.println(Arrays.asList(resultList));  
	        return;  
	    }  
	  
	    // 递归选择下一个  
	    for (int i = dataIndex; i < dataList.length + resultCount - resultLen; i++) {  
	        resultList[resultIndex] = dataList[i];  
	        combinationSelect(dataList, i + 1, resultList, resultIndex + 1);  
	    }  
	}  
	
	@Test
	public void test_xx(){
		long d1=1606353743067l;
		String str=DateUtil.hbaseTimestampToDate(d1);
		System.out.println(str);
		
		long d2=1606353743056l;
		String str2=DateUtil.hbaseTimestampToDate(d2);
		System.out.println(str2);
		
	}
}
