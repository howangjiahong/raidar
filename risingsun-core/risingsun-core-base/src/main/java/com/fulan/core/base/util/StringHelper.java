package com.fulan.core.base.util;

import java.util.List;

import org.apache.commons.lang3.StringUtils;

 

public class StringHelper extends StringUtils {
	public static String join(String [] vals,String sep){
		if(vals == null || vals.length ==0){
			return "";
		}
		String [] convertVals = new String[vals.length];
		for(int i=0;i<vals.length;i++){
			String val = vals[i];
			if(StringHelper.isBlank(val)){
				val = "";
			}
			convertVals[i] = val;
		}
		
		return StringUtils.join(convertVals,sep);
	}
	
	public static boolean isContains(String [] strArry,String ele){
		boolean result = false;
		if(strArry != null && strArry.length > 0){
			for(String str:strArry){
				if(StringHelper.equals(str, ele)){
					return true;
				}
			}
		}
		return result;
	}
	
	public static boolean isNotBlank(String str){
		return StringUtils.isNotBlank(str) && !"NULL".equals(str) && !"null".equals(str);
	}
	
	public static boolean isBlank(String str){
		return !isNotBlank(str);
	}
	
	public static boolean isContainsBlankElement(String [] strs){
		if(strs == null){
			return true;
		}
		for(String str:strs){
			if(isBlank(str)){
				return true;
			}
		}
		return false;
	}

	public static boolean isContainsNotBlankElement(String [] strs){
		if(strs == null){
			return false;
		}
		for(String str:strs){
			if(isBlank(str)){
				return false;

			}
		}
		return true;
	}

	public static boolean isNotEmpty(String str){
		return StringUtils.isNotEmpty(str) && !"NULL".equals(str.toUpperCase()) && !"null".equals(str.toLowerCase());
	}

	public static String nullToEmpty(String str){
		if(isEmpty(str)){
			return "";
		}
		return str;
	}
	
	public static boolean isEmpty(String str){
		return !isNotEmpty(str);
	}
	
	public static void main(String[] args) {
		String [] test = new String [3];
		test[0]="1";
		test[1]="2";
		
		PrintLogUtil.println(StringHelper.join(test, ","));
	}

	public static boolean hasSameElement(String[] cols, List<String> changedColNames) {
		return false;
	}

}
