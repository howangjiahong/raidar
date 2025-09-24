package com.fulan.core.base.util;


import java.util.HashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fulan.core.base.constants.Constants;

public class PrintLogUtil {
	private static Logger logger = LoggerFactory.getLogger(PrintLogUtil.class);
	public static  void printLog(String message){
		 println(message);
		 PrintLogUtil.println(message);
		 PrintLogUtil.println(message);
	}
	
	public static void println_monitor(String stage1,String stage2,Object message){
		if(message==null){
			return;
		}
		String temp=(String)message;
		if(StringUtil.isEmpty(temp)){
			return;
		}
		temp=temp.toUpperCase();
		String time=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
		String time1=time;
		String stage1_old=stage1;
		String stage2_old=stage2;

		String threadID=Thread.currentThread().getName()+":"+Thread.currentThread().getId();
		time=threadID+"--"+time;
		if(StringUtil.isEmpty(stage1)){
			stage1="";
		}
		stage1=stage1.toUpperCase();
		stage1="*-"+stage1+"-*";
		if(StringUtil.isEmpty(stage2)){
			stage2="";
		}
		stage2=StringUtil.fillString_front(stage2,"-",26);
		StringBuffer sb=new StringBuffer("");
		sb.append(time);
		sb.append(":");
		sb.append(stage1);
		sb.append(stage2);
		sb.append("=");
		sb.append(message);
//		logger.info(sb.toString());
     	System.out.println(sb.toString());


	}
	public static void println_1(Object message){
		System.out.println(message);
	}

	public static void println(Object message){
		if(message==null){
			//System.out.println("");
			//System.out.println("");
			return;
		}
		String temp=(String)message;
		if(StringUtil.isEmpty(temp)){
			//System.out.println("");
			//System.out.println("");
			return;
		}
		temp=temp.toUpperCase();
		String time=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
		String threadID=Thread.currentThread().getName()+":"+Thread.currentThread().getId();
		time=threadID+"--"+time;
		if(temp.contains("EXCEPTION")){
//			logger.info(time+":"+message);
			System.out.println(time+":"+message);
		}
		else if(temp.contains("ERROR")){
//			logger.info(time+":"+message);
			System.out.println(time+":"+message);
		}
		else if(temp.contains("OFFSET")){
			//System.out.println(time+":"+message);
		}
		// 新增
/*		else if(temp.contains("PUTONE")){
			System.out.println(time+":"+message);
		} else if(temp.contains("CHECKANDINSERT")){
			System.out.println(time+":"+message);
		}else if(temp.contains("CHECKANDPUT")){
			System.out.println(time+":"+message);
		} */
		else {
			//System.out.println(time+":"+message);
		}
	}
	public static void println_2(Object message){
		if(message==null){
			System.out.println("");
			System.out.println("");
			return;
		}
		String temp=(String)message;
		if(StringUtil.isEmpty(temp)){
			System.out.println("");
			System.out.println("");
			return;
		}
		temp=temp.toUpperCase();
		String time=DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT);
		String threadID=Thread.currentThread().getName()+":"+Thread.currentThread().getId();
		time=threadID+"--"+time;
		if(temp.contains("OFFSET")){
			
		}
		else{
			System.out.println(time+":"+message);
		}
//		else if(temp.contains("CHECKANDINSERT")){
//			String str=(String) message;
//			str=str.replaceAll("checkAndInsert=============", "");
//			System.out.println(str);
//		}
//		else if(temp.contains("CHECKANDPUT")){
//			String str=(String) message;
//			str=str.replaceAll("checkAndPut=============", "");
//			System.out.println(str);
//		}
//		else if(temp.contains("*-ODS-*")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("*-DWD-*")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("*ODS*")){
//			//System.out.println(time+":"+message);
//		}
//		else{
//			System.out.println(time+":"+message);
//		}
//		if(temp.contains("-ODS-")){
//			System.out.println(time+":"+message);
//		}
//		if(temp.contains("*DWD*")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("EXCEPTION")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("ERROR")){
//			System.out.println(time+":"+message);
//		}
//		if(temp.contains("_DWD_")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("_DWS_")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("EXCEPTION")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("-DWD-")){
//			System.out.println(time+":"+message);
//		}
//		else if(temp.contains("-DWS-")){
//			System.out.println(time+":"+message);
//		}
//		System.out.println(message);
//		logger.info(message.toString());
	}
	
	public static void println2(Object message){
		PrintLogUtil.println(message);
//		logger.debug(message.toString());
	}

	public static void printErr(Object message){
		PrintLogUtil.println(message);
//		logger.error(message.toString());
	}

	public static void printErr(String var1, Object... var2){
//		PrintLogUtil.println(message);
//		logger.error(var1,var2);
	}

	public static void printStackTrace(Exception e){
		e.printStackTrace();
	}
	public static void printTrack(){
		System.out.println("XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX");
		StackTraceElement[] st = Thread.currentThread().getStackTrace();
		if(st==null){
			System.out.println("无堆栈...");
			return;
		}
		StringBuffer sbf =new StringBuffer();
		for(StackTraceElement e:st){
			if(sbf.length()>0){
				sbf.append(" <- ");
				sbf.append(System.getProperty("line.separator"));
			}
			sbf.append(java.text.MessageFormat.format("{0}.{1}() {2}"
					,e.getClassName()
					,e.getMethodName()
					,e.getLineNumber()));
		}
//		logger.info(sbf.toString());
		System.out.println(sbf.toString());
	}

}
