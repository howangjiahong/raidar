package com.fulan.dwd.util;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.LinkedHashSet;

import org.apache.commons.lang3.StringUtils;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.cache.ConfigCache;
import com.fulan.dwd.json.model.Column;
import com.fulan.dwd.json.model.SourcePrimaryTable;
import com.fulan.dwd.json.model.TargetTableInfo;
import com.fulan.ods.constants.SourceContants;
import com.fulan.dwd.json.model.Relation;
/**
 * 创建物理表的外关联表
 * @author Administrator
 *
 */
public class CreatePhysicalExternalTableUtil implements Serializable{
	private static String hiveBaseName = "ch_zyy_zhlp_dev.ex_dwd_";
	
	
	public static String columnsPhysical = "key rowlock src_sys "+Constants.UPD_SYS+" "+Constants.ETL_CRT_TM+" etl_req_tb etl_req_tm "+Constants.ETL_UPD_TM+" first_crt_tm etl_bat beg_tm end_tm";
	public static void createExternalSQL(){
		Map<String, TargetTableInfo> targetTableConfigCache = ConfigCache.getTargetTableConfigCache();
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
                    columnSet.add(column.getDstColumnName().toLowerCase());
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
		String hbaseName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
		StringBuffer sb = new StringBuffer();
		for (String col:columns){
            if(StringUtils.isNotBlank(col) && !"key".equals(col.toLowerCase())){
                sb.append("pi:`").append(col.toLowerCase()).append("` ").append(",");
            }
        }
        String strCol = sb.toString().replace("pi:","");
        strCol = strCol.replace(",", "string,");
        String piCol = sb.toString().replace("pi:`","pi:").replace("` ,",", ");
        strCol = strCol.substring(0,strCol.length()-1);
        piCol = piCol.substring(0, piCol.length()-2);


		System.out.println("drop table " + hiveName + ";");
        System.out.println("create EXTERNAL table " + hiveName + "(");
        System.out.println("key string,");
        System.out.println(strCol);
        System.out.println(")");
        System.out.println("ROW FORMAT SERDE 'org.apache.hadoop.hive.hbase.HBaseSerDe'");
        System.out.println("STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'");
        System.out.println("WITH SERDEPROPERTIES ('hbase.columns.mapping'=':key,");
        System.out.println(piCol);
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
		Map<String, TargetTableInfo> targetTableConfigCache = ConfigCache.getTargetTableConfigCache();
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
			PrintLogUtil.println("drop table "+hiveBaseName+""+tableName+";");
			StringBuffer sql=new StringBuffer("");
			sql.append("create table "+hiveBaseName+""+tableName);
			sql.append(" stored as parquet as ");
			sql.append(" select * from "+hiveBaseName+""+tableName+";");
			PrintLogUtil.println(sql);
			//PrintLogUtil.println("\n");
		}
	}
	
	public static void createHBase_truncate_preserve(){
		Map<String, TargetTableInfo> targetTableConfigCache = ConfigCache.getTargetTableConfigCache();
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
			PrintLogUtil.println("truncate_preserve "+"\""+PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName)+"\"");
		}
	}
	public static void createHBase_create_table(){
		Map<String, TargetTableInfo> targetTableConfigCache = ConfigCache.getTargetTableConfigCache();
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
			String hbaseName=PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName);
			//PrintLogUtil.println("truncate_preserve "+"\""+PhysicalTableNameUtil.getPhysicalHBaseTableName(tableName)+"\"");
			
			/*PrintLogUtil.println("create "+"'"+hbaseName+"',{NAME =>'pi', COMPRESSION => 'SNAPPY'}");
			PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseName+"','pi'");
			PrintLogUtil.println("grant 'bigdata_zhlp', 'RWXCA',"+"'"+hbaseName+"'");*/
			//select count(1) from ch_zyy_zhlp_dev.ex2_tech_physical_process_exception t;
			//invalidate metadata CH_ZYY_ZHLP_DEV.ex_dwd_claim_dwd_rploss_delay_carinfo;
			//refresh CH_ZYY_ZHLP_DEV.ex_dwd_claim_dwd_rploss_delay_carinfo;
			PrintLogUtil.println("invalidate metadata ch_zyy_zhlp_dev.ex2_dwd_"+""+tableName+";");
			PrintLogUtil.println("refresh ch_zyy_zhlp_dev.ex2_dwd_"+""+tableName+";");
		}
	}
	public static void main(String[] args){
		createExternalSQL();
		//createLandingSQL();
		//createHBase_truncate_preserve();
//		createHBase_create_table();
	}
}
