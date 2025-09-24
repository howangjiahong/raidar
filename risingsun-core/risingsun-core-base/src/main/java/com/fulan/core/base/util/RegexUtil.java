package com.fulan.core.base.util;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;





/**
 * 正则表达式工具类
 * @author yuhaipeng
 *
 */
public class RegexUtil {
	public static void main(String[] args) {
		String str="";
		str=str.toUpperCase();
		String rgex="\"TABLENAME\":\"(.*?)\"";
		//PrintLogUtil.println((new RegexUtilTest()).getSubUtil(str,rgex)); 
	    List<String> lists = getSubUtil(str,rgex);
	    for (String string : lists) {
			PrintLogUtil.println("TT="+string);
		}
	    
	    String rgex2="\"TABLE_NAME\":\"(.*?)\"";
		//PrintLogUtil.println((new RegexUtilTest()).getSubUtil(str,rgex)); 
	    List<String> lists2 = getSubUtil(str,rgex2);
	    for (String string : lists2) {
			PrintLogUtil.println("SS="+string);
		}
	    //PrintLogUtil.println("XX"+(new RegexUtilTest()).getSubUtilSimple(str, rgex));  
	}
	
	/** 
     * 正则表达式匹配两个指定字符串中间的内容 
     * @param soap 
     * @return 
     */  
    public static List<String> getSubUtil(String soap,String rgex){  
        List<String> list = new ArrayList<String>();  
        Pattern pattern = Pattern.compile(rgex);// 匹配的模式  
        Matcher m = pattern.matcher(soap);  
        while (m.find()) {  
            int i = 1;  
            list.add(m.group(i));  
            i++;  
        }  
        return list;  
    }  
      
    /** 
     * 返回单个字符串，若匹配到多个的话就返回第一个，方法与getSubUtil一样 
     * @param soap 
     * @param rgex 
     * @return 
     */  
    public static String getSubUtilSimple(String soap,String rgex){  
        Pattern pattern = Pattern.compile(rgex);// 匹配的模式  
        Matcher m = pattern.matcher(soap);  
        while(m.find()){  
            return m.group(1);  
        }  
        return "";  
    }  
}
