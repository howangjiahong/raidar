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
import com.fulan.dwd.relation.ExtractRelationalData;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.model.PersistSourceRecord;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.source.config.cache.SourceTableConfigCache;
import com.fulan.ods.source.config.model.SourceTableConfig;
import com.fulan.ods.util.CreateRowkey;

/**
 * 人伤处理流程
 * @author Administrator
 *
 */
public class PrplpersonNumHandler extends AbstractChainHandler{
	private static final long serialVersionUID = 7101305061546013531L;
	private static final String source_table_name="PRPLPERSON";
	private static final String physical_table_name="CLAIM_DWD_RP_DETAIL_INFO";
	protected ExtractRelationalData extractRelationalData=new ExtractRelationalData();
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
				SavePhysicalRecordVO savePhysicalRecordVO=dealPrplpersonNum(sourceRecord);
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
				SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1022", arr, ex, "");
			}
		}
	}
	/**
	 * 处理人伤数
	 * @param sourceRecord
	 */
	private SavePhysicalRecordVO dealPrplpersonNum(SourceRecord sourceRecord){
		PersistSourceRecord indbSource=sourceRecord.getPersistSourceRecordInDb();
		String itemid=indbSource.getColVal("itemid");
		/**
		 * 查询prplclaimlossitems
		 */
		PersistSourceRecord lossItem=this.find_PRPLCLAIMLOSSITEMS(itemid);
		if(lossItem==null){
			/**
			 * 异常重投
			 */
			String[] arr={
					sourceRecord.getTableName(),
					sourceRecord.getRowkey(),
					sourceRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1023", arr, null, "");
			PrintLogUtil_V2.println_monitor("DA", "dealPrplpersonNum-1", "find PRPLCLAIMLOSSITEMS error:"+sourceRecord.getTableInfo_brief());
			return null;
		}
		String registno=lossItem.getColVal("registno");
		/**
		 * 查询claim_dwd_rp_detail_info
		 */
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
			SourceErrorUtil.setSourceErrorCode_continue(sourceRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1024", arr, null, "");
			return null;
		}
		
		this.setPrplpersonNum(sourceRecord, lossItem, indbPhysical);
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
		 * YHP 2020-12-14去除此部分逻辑-改为在汇总计算时添加此逻辑
		 */
		String proplregistScn=nowIndbPhysical.getColumnValue("scn_tab_clmbusi_prplregist_prplregist");
//		if(StringUtil.isEmpty(proplregistScn)){
//			return null;
//		}
		return savePhysicalRecordVo;
	}
	
	private void setPrplpersonNum(SourceRecord personRecord,PersistSourceRecord lossItem,PersistPhysicalRecord indbPhysical){
		/**
		 * pn_item_item主键_num=
		 * pn_item_item主键_scn=
		 */
		String num_colName="pn_item_"+personRecord.getColumnValue("itemid")+"_num";
		String scn_colName="pn_item_"+personRecord.getColumnValue("itemid")+"_scn";
		/**
		 * 判断当前num是否需要设置为0，还是1
		 */
		PersistSourceRecord indbSource=personRecord.getPersistSourceRecordInDb();
		boolean effective=this.getEffective(personRecord, lossItem);
		String value="1";
		if(effective==false){
			value="0";
		}
		String elt_upd_tm=DateUtil.getCurrentDateTime("");
		Map<String,String> map=new HashMap<String,String>();
		map.put(num_colName, value);
		map.put(scn_colName, indbSource.getScn());
		map.put(Constants.ETL_UPD_TM,elt_upd_tm);
		
		boolean saveResult=physicalDao.checkAndUpdate(indbPhysical.getHBaseTableName(), indbPhysical.getRowkey(), map, scn_colName, indbSource.getScn(), CompareOperator.GREATER_OR_EQUAL);
		PrintLogUtil_V2.println_monitor("DA", "dealPrplpersonNum-5 save only", indbPhysical.getTableInfo_brief()+" sourceInfo:"+personRecord.getTableInfo_brief()+" :result="+saveResult);
		if(saveResult==false){
			PersistPhysicalRecord nowIndbPhysical=physicalService.queryPhysical(indbPhysical.getTableName(), indbPhysical.getRowkey());
			if(nowIndbPhysical==null){
				/**
				 * 异常重投
				 */
				//SOURCE-ERROR-1015 = Failed to calculate the number of people lost,regionno is {0},itemID is {1},physical table is {2},physical rowkey is {3},request scn is {4},
				String[] arr={
						indbPhysical.getRowkey(),
						lossItem.getRowkey(),
						indbPhysical.getTableName(),
						indbPhysical.getRowkey(),
						personRecord.getScn()
				};
				SourceErrorUtil.setSourceErrorCode_continue(personRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1025", arr, null, "");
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
						lossItem.getRowkey(),
						indbPhysical.getTableName(),
						indbPhysical.getRowkey(),
						personRecord.getScn(),
						indbScn
				};
				SourceErrorUtil.setSourceErrorCode_continue(personRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1026", arr, null, "");
				return;
			}
		}
		/**
		 * 更新人伤汇总字段
		 */
		PersistPhysicalRecord nowIndbPhysical=physicalService.queryPhysical(indbPhysical.getTableName(), indbPhysical.getRowkey());
		if(nowIndbPhysical==null||nowIndbPhysical.getColumnMap().isEmpty()){
			String[] arr={
					indbPhysical.getRowkey(),
					lossItem.getRowkey(),
					indbPhysical.getTableName(),
					indbPhysical.getRowkey(),
					personRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(personRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1027", arr, null, "");
			return;
		}
		Map<String,String> indbMap=nowIndbPhysical.getColumnMap();
		double num=0;
		for(String colName:indbMap.keySet()){
			if(colName.startsWith("pn_item_")&&colName.endsWith("_num")){
				String colValue=indbMap.get(colName);
				num=num+Double.valueOf(colValue);
			}
		}
		Map<String,String> updateMap=new HashMap<String,String>();
		updateMap.put("loss_person_num", String.valueOf(num));
		updateMap.put(Constants.ETL_UPD_TM, DateUtil.getCurrentDateTime(""));
		saveResult=physicalDao.checkAndUpdate(indbPhysical.getHBaseTableName(), indbPhysical.getRowkey(), updateMap, 
				Constants.ETL_UPD_TM, indbMap.get(Constants.ETL_UPD_TM), CompareOperator.GREATER_OR_EQUAL);
		PrintLogUtil_V2.println_monitor("DA", "dealPrplpersonNum-6 save Sum", indbPhysical.getTableInfo_brief()+" sourceInfo:"+personRecord.getTableInfo_brief()+" :result="+saveResult);
		if(saveResult==false){
			String[] arr={
					indbPhysical.getRowkey(),
					lossItem.getRowkey(),
					indbPhysical.getTableName(),
					indbPhysical.getRowkey(),
					personRecord.getScn()
			};
			SourceErrorUtil.setSourceErrorCode_continue(personRecord, "PrplpersonNumHandler", "SOURCE-ERROR-1020", arr, null, "");
			return;
		}
		
	}
	/**
	 * 数据是否有效 true 有效 false无效
	 * @param personRecord
	 * @param lossItem
	 * @return
	 */
	private boolean getEffective(SourceRecord personRecord,PersistSourceRecord lossItem){
		PersistSourceRecord indbSource=personRecord.getPersistSourceRecordInDb();
		boolean effective=true;
		String entrysource=indbSource.getColVal("entrysource");
		if(StringUtil.isEmpty(entrysource)){
			return false;
		}
		if(!entrysource.equals("Check")&&!entrysource.equals("Regist")){
			return false;
		}
		String operationtype=indbSource.getColVal("operationType");
		if(!StringUtil.isEmpty(operationtype)&&operationtype.equals("D")){
			return false;
		}
		String validstatus=indbSource.getColVal("validstatus");
		if(StringUtil.isEmpty(validstatus)){
			return false;
		}
		if(!validstatus.equals("1")){
			return false;
		}
		operationtype=lossItem.getColVal("operationType");
		if(!StringUtil.isEmpty(operationtype)&&operationtype.equals("D")){
			return false;
		}
		return true;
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
			PrintLogUtil_V2.println_monitor("DA", "dealPrplpersonNum-2", "find_CLAIM_DWD_RP_DETAIL_INFO null:"+physical_table_name+":"+rowkey);
		}
		else{
			PrintLogUtil_V2.println_monitor("DA", "dealPrplpersonNum-3", "find_CLAIM_DWD_RP_DETAIL_INFO:"+indbPhysical.getTableInfo_brief());
		}
		return indbPhysical;
	}
	/**
	 * 查询PRPLCLAIMLOSSITEMS
	 * @param itemid
	 * @return
	 */
	private PersistSourceRecord find_PRPLCLAIMLOSSITEMS(String itemid){
		List<PersistSourceRecord> resultList=new ArrayList<>();
		 /**
         * 提取从表的关联字段
         */
		String[] slaveColumns ={"itemid"};
		/**
         * 找到对应的索引名
         */
        SourceTableConfig slaveSourceTableConfig=SourceTableConfigCache.getSourceTableConfig("CLMBUSI","PRPLCLAIMLOSSITEMS");
        String indexAlias = slaveSourceTableConfig.getIndexAlias(slaveColumns);
        String[] srcColVals={itemid};
        for(String temp:srcColVals){
            if (StringUtils.isBlank(temp)){
                return null;
            }
        }
        String rowkey = CreateRowkey.getIndexRowkey("CLMBUSI",
        		"PRPLCLAIMLOSSITEMS", indexAlias, slaveColumns,
				srcColVals);
        if(StringUtil.isEmpty(rowkey)){
        	return null;
        }
        /**
         * rowkey的前缀进行数据查询
         */
        resultList = extractRelationalData.findPersitSourceRecordByIndex("CLMBUSI", "PRPLCLAIMLOSSITEMS", indexAlias, rowkey);
        PersistSourceRecord lossItem=null;
        for(PersistSourceRecord persistSourceRecord:resultList){
        	lossItem=persistSourceRecord;
    		break;
//        	if(!persistSourceRecord.getColVal("operationtype").equals("D")){
//        		lossItem=persistSourceRecord;
//        		break;
//        	}
        }
        return lossItem;
	}
	
}
