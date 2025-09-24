package com.fulan.dws.util;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.Column;
import com.fulan.dwd.json.model.Relation;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.dwd.util.PhysicalTableNameUtil;
import com.fulan.dws.cache.DwsConfigCache;
import com.fulan.ods.constants.SourceContants;

public class CreateSummaryExternalTableUtil implements Serializable{
	//private static String hiveBaseName = "ch_zyy_zhlp.ex_dws_";
	private static String hivedataBaseName = "ch_zyy_zhlp_dev";
	private static String hiveBaseName = hivedataBaseName+".ex_dws_";
	
	public static String columnsPhysical = "key rowlock src_sys "+Constants.UPD_SYS+" "+Constants.ETL_CRT_TM+" etl_req_tb etl_req_tm "+Constants.ETL_UPD_TM+" first_crt_tm etl_bat beg_tm end_tm";
	public static void createExternalSQL(){
		Map<String, TargetTableInfo> targetTableConfigCache = DwsConfigCache.getTargetTableConfigCache();
		/**
		 * 整合为  map(REL_PTY_CON, List<TargetTableInfo>)
		 */
		Map<String, List<TargetTableInfo>> unionTargetTableByPhysicalName = new HashMap<String, List<TargetTableInfo>>();
		for (String tableNameAndOrder:targetTableConfigCache.keySet()) {
			TargetTableInfo targetTableInfo = targetTableConfigCache.get(tableNameAndOrder);
			String tableName = targetTableInfo.getTargetTableName();
			List<TargetTableInfo> list = unionTargetTableByPhysicalName.get(tableName);
			if(list == null){
                list = new ArrayList<TargetTableInfo>();
                unionTargetTableByPhysicalName.put(tableName,list);
            }
            list.add(targetTableInfo);
		}
		/**
		 * 遍历需要生成外表的表名
		 */
		for(String tableName:unionTargetTableByPhysicalName.keySet()){
			List<TargetTableInfo> list = unionTargetTableByPhysicalName.get(tableName);
			Set<String> columnSet = new LinkedHashSet<String>();
            Set<String> scnColumnSet = new LinkedHashSet<String>();
            Map<String,Set<String>> sysMap=new HashMap<String,Set<String>>();
            /**
             * 遍历所有配置获取目标字段
             */
            for (TargetTableInfo targetTableInfo : list){
            	for(Column column : targetTableInfo.getColumnList()){
            		if(!StringUtil.isEmpty(column.getAccumulativeTag())&&column.getAccumulativeTag().toLowerCase().equals("true")){
            			columnSet.add(column.getDstColumnName().toLowerCase()+"#b");
            		}
            		else{
            			columnSet.add(column.getDstColumnName().toLowerCase());
            		}
                    
                }
            	
            	String scnKeyPri = Constants.SK_LOCK_PRI + targetTableInfo.getSourcePrimaryTable().getPrimaryTableSystem() +
                        SourceContants.UNDERLINE_JOIN + targetTableInfo.getSourcePrimaryTable().getSimplePrimaryTableName()
                        + SourceContants.UNDERLINE_JOIN + targetTableInfo.getSourcePrimaryTable().getAlias();
                String sourceScnPri = Constants.SCN_LOCK_PRI + targetTableInfo.getSourcePrimaryTable().getPrimaryTableSystem() +
                        SourceContants.UNDERLINE_JOIN + targetTableInfo.getSourcePrimaryTable().getSimplePrimaryTableName()
                        + SourceContants.UNDERLINE_JOIN + targetTableInfo.getSourcePrimaryTable().getAlias();
                scnColumnSet.add(scnKeyPri.toLowerCase());
                scnColumnSet.add(sourceScnPri.toLowerCase());
                for(Relation relation : targetTableInfo.getRelations()){
                    String scnKey = Constants.SK_LOCK_PRI + relation.getSourceTableSystem() +
                            SourceContants.UNDERLINE_JOIN + relation.getSimpleSourceTableName()
                            + SourceContants.UNDERLINE_JOIN + relation.getAlias();
                    String sourceScn = Constants.SCN_LOCK_PRI + relation.getSourceTableSystem() +
                            SourceContants.UNDERLINE_JOIN + relation.getSimpleSourceTableName()
                            + SourceContants.UNDERLINE_JOIN + relation.getAlias();
                    scnColumnSet.add(scnKey.toLowerCase());
                    scnColumnSet.add(sourceScn.toLowerCase());
                }
            }
            columnSet.addAll(Arrays.asList(columnsPhysical.split(" ")));
            columnSet.addAll(scnColumnSet);
            // 打印
            printCreateTableSql(tableName,columnSet);
		}
	}
	
	private static void printCreateTableSql(String tableName, Set<String> columns){
		String hiveName = hiveBaseName+""+tableName;
		String hbaseName=SummaryTableNameUtil.getSummaryHBaseTableName(tableName);
		StringBuffer sb = new StringBuffer();
		StringBuffer hiveCol=new StringBuffer("");
		StringBuffer hbaseCol=new StringBuffer("");
		for (String col:columns){
            if(StringUtils.isNotBlank(col) && !"key".equals(col.toLowerCase())){
                sb.append("pi:`").append(col.toLowerCase()).append("` ").append(",");
                String tempHbase=",pi:"+col+"";
                hbaseCol.append(tempHbase);
                String tempHive=",`"+col+"` string COMMENT ''";
                if(col.contains("#b")){
                	col=col.replaceAll("#b", "");
                	tempHive=",`"+col+"` bigint COMMENT ''";
                }
                hiveCol.append(tempHive);
            }
        }
        String strCol = sb.toString().replace("pi:","");
        strCol = strCol.replace(",", "string,");
        String piCol = sb.toString().replace("pi:`","pi:").replace("` ,",", ");
        strCol = strCol.substring(0,strCol.length()-1);
        piCol = piCol.substring(0, piCol.length()-2);


		System.out.println("drop table " + hiveName + ";");
       	System.out.println("create EXTERNAL table " + hiveName + "(");
       	System.out.println("key string");
       	System.out.println(hiveCol.toString());
       	System.out.println(")");
       	System.out.println("ROW FORMAT SERDE 'org.apache.hadoop.hive.hbase.HBaseSerDe'");
       	System.out.println("STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'");
       	System.out.println("WITH SERDEPROPERTIES ('hbase.columns.mapping'=':key");
       	System.out.println(hbaseCol.toString());
       	System.out.println("')");
       	System.out.println("TBLPROPERTIES (");
       	System.out.println("'hbase.table.name'='"+ hbaseName + "'");
       	System.out.println(");");
       	System.out.println("\n");
	}
	/**
	 * 创建物化语句
	 */
	public static void createLandingSQL(){
		Map<String, TargetTableInfo> targetTableConfigCache = DwsConfigCache.getTargetTableConfigCache();
		/**
		 * 整合为  map(REL_PTY_CON, List<TargetTableInfo>)
		 */
		Map<String, List<TargetTableInfo>> unionTargetTableByPhysicalName = new HashMap<String, List<TargetTableInfo>>();
		for (String tableNameAndOrder:targetTableConfigCache.keySet()) {
			TargetTableInfo targetTableInfo = targetTableConfigCache.get(tableNameAndOrder);
			String tableName = targetTableInfo.getTargetTableName();
			List<TargetTableInfo> list = unionTargetTableByPhysicalName.get(tableName);
			if(list == null){
                list = new ArrayList<TargetTableInfo>();
                unionTargetTableByPhysicalName.put(tableName,list);
            }
            list.add(targetTableInfo);
		}
		for(String tableName:unionTargetTableByPhysicalName.keySet()){
			/**
			 *  create table CH_ZYY_ZHLP.TMP_RD_dwd_tableName stored as parquet as 
			 *  select * from hiveBaseName+""+tableName;;
			 */
			PrintLogUtil.println("drop table "+hivedataBaseName+".TMP_RD_dws_"+tableName+";");
			StringBuffer sql=new StringBuffer("");
			sql.append("create table "+hivedataBaseName+".TMP_RD_dws_"+tableName);
			sql.append(" stored as parquet as ");
			sql.append(" select * from "+hiveBaseName+""+tableName+";");
			PrintLogUtil.println(sql);
			//PrintLogUtil.println("\n");
		}
	}
	
	public static void createHBase_truncate_preserve(){
		Map<String, TargetTableInfo> targetTableConfigCache = DwsConfigCache.getTargetTableConfigCache();
		/**
		 * 整合为  map(REL_PTY_CON, List<TargetTableInfo>)
		 */
		Map<String, List<TargetTableInfo>> unionTargetTableByPhysicalName = new HashMap<String, List<TargetTableInfo>>();
		for (String tableNameAndOrder:targetTableConfigCache.keySet()) {
			TargetTableInfo targetTableInfo = targetTableConfigCache.get(tableNameAndOrder);
			String tableName = targetTableInfo.getTargetTableName();
			List<TargetTableInfo> list = unionTargetTableByPhysicalName.get(tableName);
			if(list == null){
                list = new ArrayList<TargetTableInfo>();
                unionTargetTableByPhysicalName.put(tableName,list);
            }
            list.add(targetTableInfo);
		}
		for(String tableName:unionTargetTableByPhysicalName.keySet()){
			/**
			 *  create table CH_ZYY_ZHLP.TMP_RD_dwd_tableName stored as parquet as 
			 *  select * from hiveBaseName+""+tableName;;
			 */
			PrintLogUtil.println("truncate_preserve "+"\""+SummaryTableNameUtil.getSummaryHBaseTableName(tableName)+"\"");
		}
	}
	/**
	 * create 'CB_ZYY_ZHLP_DEV:IDX_CLMBUSI_MAX_T_EDF_TASK_INBOX_INDEX_M',{NAME =>'pi', COMPRESSION => 'SNAPPY'}
grant 'bigdata_zhlp', 'RWXCA','CB_ZYY_ZHLP_DEV:IDX_CLMBUSI_MAX_T_EDF_TASK_INBOX_INDEX_M','pi'
grant 'bigdata_zhlp', 'RWXCA','CB_ZYY_ZHLP_DEV:IDX_CLMBUSI_MAX_T_EDF_TASK_INBOX_INDEX_M'

	 */
	public static void createHBase_create_table(){
		Map<String, TargetTableInfo> targetTableConfigCache = DwsConfigCache.getTargetTableConfigCache();
		/**
		 * 整合为  map(REL_PTY_CON, List<TargetTableInfo>)
		 */
		Map<String, List<TargetTableInfo>> unionTargetTableByPhysicalName = new HashMap<String, List<TargetTableInfo>>();
		for (String tableNameAndOrder:targetTableConfigCache.keySet()) {
			TargetTableInfo targetTableInfo = targetTableConfigCache.get(tableNameAndOrder);
			String tableName = targetTableInfo.getTargetTableName();
			List<TargetTableInfo> list = unionTargetTableByPhysicalName.get(tableName);
			if(list == null){
                list = new ArrayList<TargetTableInfo>();
                unionTargetTableByPhysicalName.put(tableName,list);
            }
            list.add(targetTableInfo);
		}
		for(String tableName:unionTargetTableByPhysicalName.keySet()){
			/**
			 *  create table CH_ZYY_ZHLP.TMP_RD_dwd_tableName stored as parquet as 
			 *  select * from hiveBaseName+""+tableName;;
			 */
			PrintLogUtil.println("create "+"'"+SummaryTableNameUtil.getSummaryHBaseTableName(tableName)+"',{NAME =>'pi', COMPRESSION => 'SNAPPY'}");
			PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+SummaryTableNameUtil.getSummaryHBaseTableName(tableName)+"','pi'");
			PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+SummaryTableNameUtil.getSummaryHBaseTableName(tableName)+"'");
		}
	}
	
	public static void main(String[] args){
		createExternalSQL();
		//createLandingSQL();
		//createHBase_truncate_preserve();
//		createHBase_create_table();
	}
}
