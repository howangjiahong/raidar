package com.fulan.hbase.util;

import java.util.HashMap;
import java.util.Map;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.hbase.dao.HbaseOperation;

public class PrintLogUtil_V2 extends PrintLogUtil{
	public static void println_monitor(String stage1,String stage2,Object message){
		
	}
	public static void println_monitor_2(String stage1,String stage2,Object message){
//		if(message==null){
//			return;
//		}
//		String temp=(String)message;
//		if(StringUtil.isEmpty(temp)){
//			return;
//		}
//		temp=temp.toUpperCase();
//		String time=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
//		String time1=time;
//		String stage1_old=stage1;
//		String stage2_old=stage2;
//
//		String threadID=Thread.currentThread().getName()+":"+Thread.currentThread().getId();
//		time=threadID+"--"+time;
//		if(StringUtil.isEmpty(stage1)){
//			stage1="";
//		}
//		stage1=stage1.toUpperCase();
//		stage1="*-"+stage1+"-*";
//		if(StringUtil.isEmpty(stage2)){
//			stage2="";
//		}
//		stage2=StringUtil.fillString_front(stage2,"-",26);
//		StringBuffer sb=new StringBuffer("");
//		sb.append(time);
//		sb.append(":");
//		sb.append(stage1);
//		sb.append(stage2);
//		sb.append("=");
//		sb.append(message);
//		System.out.println(sb.toString());
	}
	public static void println_monitor_1(String stage1,String stage2,Object message){
//		if(message==null){
//			return;
//		}
//		String temp=(String)message;
//		if(StringUtil.isEmpty(temp)){
//			return;
//		}
//		temp=temp.toUpperCase();
//		String time=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
//		String time1=time;
//		String stage1_old=stage1;
//		String stage2_old=stage2;
//
//		String threadID=Thread.currentThread().getName()+":"+Thread.currentThread().getId();
//		time=threadID+"--"+time;
//		if(StringUtil.isEmpty(stage1)){
//			stage1="";
//		}
//		stage1=stage1.toUpperCase();
//		stage1="*-"+stage1+"-*";
//		if(StringUtil.isEmpty(stage2)){
//			stage2="";
//		}
//		stage2=StringUtil.fillString_front(stage2,"-",26);
//		StringBuffer sb=new StringBuffer("");
//		sb.append(time);
//		sb.append(":");
//		sb.append(stage1);
//		sb.append(stage2);
//		sb.append("=");
//		sb.append(message);
//
//		Map<String,String> map=new HashMap<String,String>();
//		map.put("threadInfo", threadID);
//		map.put(Constants.ETL_CRT_TM, time1);
//		map.put("stage1", stage1_old);
//		map.put("stage2", stage2_old);
//		map.put("message", message.toString());
//		String rowkey=Md5Utils.md5(sb.toString());
//		String tableName=Constants.TECH_MONITOR_LOG;
//		HbaseOperation.putOne(tableName, "pi", rowkey, map, 3);
	}
}
