package com.fulan.dwd.observer.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.CompareOperator;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.dao.IPhysicalDao;
import com.fulan.dwd.dao.impl.PhysicalHbaseDaoImpl;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
/**
 * 立案金额
 * @author Administrator
 *
 */
public class SumClaimHandler extends AbstractChainHandler{
	
	private static final long serialVersionUID = -2264899009688776048L;
	private static final String source_table_name="PRPLCLAIM";
	private static final String physical_table_name="CLAIM_DWD_RP_DETAIL_INFO";
	protected IPhysicalDao physicalDao=new PhysicalHbaseDaoImpl();
	protected IPhysicalService physicalService=new PhysicalServiceImpl();
	@Override
	protected void handler(Map<String, Object> context,
			Map<String, Object> result) {
		List<SourceRecord> sourceRecordList=(List<SourceRecord>) context.get("sourceRecordList");
		if(sourceRecordList==null||sourceRecordList.isEmpty()){
			return;
		}
		List<SavePhysicalRecordVO> majorCaseList=(List<SavePhysicalRecordVO>) context.get("majorCasesList");
		if(majorCaseList==null){
			majorCaseList=new ArrayList<SavePhysicalRecordVO>();
			context.put("majorCasesList", majorCaseList);
		}
		
		for(SourceRecord sourceRecord:sourceRecordList){
			if(sourceRecord.isExpire()||sourceRecord.isStop()){
				continue;
			}
			if(!sourceRecord.getTableName().toUpperCase().equals(source_table_name)){
				continue;
			}
			try
			{
				SavePhysicalRecordVO savePhysicalRecordVO=dealSumclaim(sourceRecord);
				if(savePhysicalRecordVO!=null){
					majorCaseList.add(savePhysicalRecordVO);
				}
			}
			catch(Exception ex){
				String[] arr={
						sourceRecord.getTableName(),
						sourceRecord.getRowkey(),
						sourceRecord.getScn()
				};
				SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "SumClaimHandler", "SOURCE-ERROR-1017", arr, ex, "");
			}
		}
	}

	private SavePhysicalRecordVO dealSumclaim(SourceRecord sourceRecord){
		PersistSourceRecord indbSource=sourceRecord.getPersistSourceRecordInDb();
		String registno=indbSource.getColVal("registno");
		PersistPhysicalRecord indbPhysical=this.find_CLAIM_DWD_RP_DETAIL_INFO(registno);
		if(indbPhysical==null){
			/**
			 * 异常重投
			 */
			String[] arr={
					sourceRecord.getTableName(),
					sourceRecord.getRowkey(),
					sourceRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "SumClaimHandler", "SOURCE-ERROR-1021", arr, null, "");
			return null;
		}
		/**
		 * 设置立案金额
		 */
		this.setSumclaim(sourceRecord, indbPhysical);
		/**
		 * 
		 */
		SavePhysicalRecordVO savePhysicalRecordVo=new SavePhysicalRecordVO();
		PhysicalRecord tempPhysicalRecord=PhysicalRecord.createPhysicalRecord(sourceRecord, indbPhysical);
		savePhysicalRecordVo.setReqeustRecord(tempPhysicalRecord);
		savePhysicalRecordVo.setSaveBeforeIndbRecord(indbPhysical);
		PersistPhysicalRecord nowIndbPhysical=physicalService.queryPhysical(indbPhysical.getTableName(), indbPhysical.getRowkey());
		savePhysicalRecordVo.setSaveAfterIndbRecord(nowIndbPhysical);
		/**
		 * 判断 CLAIM_DWD_RP_DETAIL_INFO 物理表数据是否强行入库 ，如果强行入库，不产于汇总计算和对外供数
		 * 标记:判断主表的SCN是否为空
		 * YHP 2020-12-14 去除此逻辑，改为在汇总计算时实现
		 */
		String proplregistScn=nowIndbPhysical.getColumnValue("scn_tab_clmbusi_prplregist_prplregist");
//		if(StringUtil.isEmpty(proplregistScn)){
//			return null;
//		}
		return savePhysicalRecordVo;
	}
	private void setSumclaim(SourceRecord claimRecord,PersistPhysicalRecord indbPhysical){
		String num_colName="sn_claimno_"+claimRecord.getColumnValue("claimno")+"_num";
		String scn_colName="sn_claimno_"+claimRecord.getColumnValue("claimno")+"_scn";
		String claimdate_colName="sn_claimno_"+claimRecord.getColumnValue("claimno")+"_claimdate";
		String damageflag_colName="sn_claimno_"+claimRecord.getColumnValue("claimno")+"_damageflag";
		String operationType_colName="sn_claimno_"+claimRecord.getColumnValue("claimno")+"_operationtype";
		boolean effective=this.getEffective(claimRecord);
		String value="1";
		if(effective==false){
			value="0";
		}
		
		PersistSourceRecord indbSource=claimRecord.getPersistSourceRecordInDb();
		String elt_upd_tm=DateUtil.getCurrentDateTime("");
		Map<String,String> map=new HashMap<String,String>();
		if(value.equals("1")){
			map.put(num_colName, indbSource.getColVal("sumclaim"));
		}
		else{
			map.put(num_colName, "0");
		}
		
		map.put(scn_colName, indbSource.getScn());
		map.put(claimdate_colName, indbSource.getColVal("claimdate"));
		map.put(damageflag_colName, indbSource.getColVal("damageflag"));
		map.put(operationType_colName, indbSource.getColVal("operationType"));
		map.put(Constants.ETL_UPD_TM,elt_upd_tm);
		boolean saveResult=physicalDao.checkAndUpdate(indbPhysical.getHBaseTableName(), indbPhysical.getRowkey(), 
				map, scn_colName, 
				indbSource.getScn(), CompareOperator.GREATER_OR_EQUAL);
		PrintLogUtil_V2.println_monitor("DA", "dealSumclaim-3 save only", indbPhysical.getTableInfo_brief()+" :sourceInfo="+claimRecord.getTableInfo_brief()+" :result="+saveResult);
		if(saveResult==false){
			PersistPhysicalRecord nowIndbPhysical=physicalService.queryPhysical(indbPhysical.getTableName(), indbPhysical.getRowkey());
			if(nowIndbPhysical==null){
				/**
				 * 异常重投
				 */
				//SOURCE-ERROR-1015 = Failed to calculate the number of people lost,regionno is {0},itemID is {1},physical table is {2},physical rowkey is {3},request scn is {4},
				String[] arr={
						indbPhysical.getRowkey(),
						indbPhysical.getTableName(),
						claimRecord.getTableName(),
						claimRecord.getRowkey(),
						indbSource.getScn()
				};
				SourceErrorUtil.setSourceErrorCode_continue(claimRecord, "SumClaimHandler", "SOURCE-ERROR-1015", arr, null, "");
				return;
			}
			String indbScn=nowIndbPhysical.getColumnValue(scn_colName);
			String requestScn=indbSource.getScn();
			if(requestScn.compareTo(indbScn)>=0){
				/**
				 * 异常重投
				 */
				String[] arr={
						indbPhysical.getRowkey(),
						indbPhysical.getTableName(),
						claimRecord.getTableName(),
						claimRecord.getRowkey(),
						claimRecord.getScn(),
						indbSource.getScn()
				};
				SourceErrorUtil.setSourceErrorCode_continue(claimRecord, "SumClaimHandler", "SOURCE-ERROR-1016", arr, null, "");
				return;
			}
		}
		/**
		 * 更新金额汇总字段
		 */
		PersistPhysicalRecord nowIndbPhysical=physicalService.queryPhysical(indbPhysical.getTableName(), indbPhysical.getRowkey());
		if(nowIndbPhysical==null||nowIndbPhysical.getColumnMap().isEmpty()){
			String[] arr={
					indbPhysical.getRowkey(),
					indbPhysical.getTableName(),
					claimRecord.getTableName(),
					claimRecord.getRowkey(),
					claimRecord.getScn(),
					indbSource.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(claimRecord, "SumClaimHandler", "SOURCE-ERROR-1019", arr, null, "");
			return;
		}
		Map<String,String> indbMap=nowIndbPhysical.getColumnMap();
		double num=0;
		String max_claimdate="";
		for(String colName:indbMap.keySet()){
			if(colName.startsWith("sn_claimno_")&&colName.endsWith("_num")){
				String colValue=indbMap.get(colName);
				num=num+Double.valueOf(colValue);
			}
			if(colName.startsWith("sn_claimno_")&&colName.endsWith("_claimdate")){
				String colValue=indbMap.get(colName);
				if(colValue.compareTo(max_claimdate)>=0){
					max_claimdate=colValue;
				}
			}
		}
		Map<String,String> updateMap=new HashMap<String,String>();
		updateMap.put("sumclaim", String.valueOf(num));
		updateMap.put("claimdate", max_claimdate);
		updateMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
		saveResult=physicalDao.checkAndUpdate(indbPhysical.getHBaseTableName(), indbPhysical.getRowkey(), updateMap, 
				Constants.ETL_UPD_TM, indbMap.get(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
		PrintLogUtil_V2.println_monitor("DA", "dealSumclaim-4 save sum", indbPhysical.getTableInfo_brief()+" :sourceInfo="+claimRecord.getTableInfo_brief()+" :result="+saveResult);

		if(saveResult==false){
			String[] arr={
					indbPhysical.getRowkey(),
					indbPhysical.getTableName(),
					claimRecord.getTableName(),
					claimRecord.getRowkey(),
					claimRecord.getScn(),
					indbSource.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(claimRecord, "SumClaimHandler", "SOURCE-ERROR-1020", arr, null, "");
			return;
		}
	}
	private boolean getEffective(SourceRecord claimRecord){
		PersistSourceRecord indbSource=claimRecord.getPersistSourceRecordInDb();
		boolean effective=true;
		String operationtype=indbSource.getColVal("operationType");
		if(!StringUtil.isEmpty(operationtype)&&operationtype.equals("D")){
			return false;
		}
		return effective;
	}
	/**
	 * 查询claim_dwd_rp_detail_info
	 */
	private PersistPhysicalRecord find_CLAIM_DWD_RP_DETAIL_INFO(String registno){
		String[] md5Arr={registno};
		String[] rowkeyVals={registno};
		String md5Pri = Md5Utils.getMd5Pri(md5Arr);
		String rowkeyTemp = StringUtils.join(rowkeyVals, Constants.ROWKEY_DEMILITER);
		String rowkey=md5Pri + Constants.ROWKEY_DEMILITER + rowkeyTemp;
		PersistPhysicalRecord indbPhysical=physicalService.queryPhysical(physical_table_name, rowkey);
		if(indbPhysical==null){
			/**
			 * 如果没有找到，先创建一个对象，
			 * 将相关立案的字段先入库保存,
			 * 但是这部分数据不参与汇总计算和向前端供数
			 */
			indbPhysical=new PersistPhysicalRecord(rowkey,physical_table_name,new HashMap<String,String>());
			PrintLogUtil_V2.println_monitor("DA", "dealSumclaim-1 no find", physical_table_name+":"+rowkey);
		}
		else{
			PrintLogUtil_V2.println_monitor("DA", "dealSumclaim-1 find", indbPhysical.getTableInfo_brief());
		}
		return indbPhysical;
	}
}
