package com.fulan.core.base.util;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.regex.Pattern;

import com.fulan.core.base.constants.Constants;
import org.apache.commons.lang3.StringUtils;
//import org.apache.hadoop.hbase.util.Bytes;




 



public class StringUtil {


	/**
	 * 字符串拼接
	 * 
	 * @param strs
	 */
	public static String concat(String... strs) {
		if (null == strs) {
			return null;
		}
		StringBuffer sb = new StringBuffer();
		for (String str : strs) {
			sb.append(str);
		}
		return sb.toString();
	}

	public static String trim(String sour, String f) {
		if (StringUtils.isBlank(sour)) {
			return sour;
		}
		if (sour.startsWith(f)) {
			sour = sour.substring(f.length());
		}
		if (sour.endsWith(f)) {
			sour = sour.substring(0, sour.length() - f.length());
		}
		return sour;
	}

	/**
	 * 根据main函数args参数 获取spring.profiles.active
	 * @param args
	 * @return
	 */
	public static String getProfilesByArgs(String[] args, String keyType) {
		String profile = "";
		for (String str : args) {
			if (str.contains(keyType)) {
				profile = str;
				break;
			}
		}
		if (StringUtils.isNotBlank(profile)) {
			String trim = profile.split("=")[1].trim();
			return trim;
		} else {
			return null;
		}
	}
	
	
	/**
	 * 字符串转换为float : 太保静态扫描bug,废弃
	 * @param value
	 * @return
	 */
	/*
	 * public static Float stringToFloat(String value){ try {
	 * if(StringHelper.isEmpty(value)){ return null; } Float f=Float.valueOf(value);
	 * return f; } catch(Exception ex){ return null; } }
	 */
	public static BigDecimal stringToBigDecimal(String value){
		try
		{
			if(StringHelper.isEmpty(value)){
				return null;
			}
			BigDecimal f=new BigDecimal(value);
			return f;
		}
		catch(Exception ex){
			return null;
		}
	}
	
	/**
	 * 用于解决创建客户时三要素包含回车换行的问题
	 * 将回车换行替换为一个固定的字符串signStr
	 * @param sourceStr
	 * @param signStr
	 * @return
	 */
	public static String dealRN(String sourceStr,String signStr){
		if(signStr==null||signStr.equals("")){
			return sourceStr;
		}
		String nowStr=sourceStr.replaceAll("\\\\r", signStr);
		nowStr=nowStr.replaceAll("\\\\r",signStr);
		nowStr=nowStr.replaceAll("\\r", signStr);
		nowStr=nowStr.replaceAll("\\n",signStr);
		nowStr=nowStr.replaceAll("\r", signStr);
		nowStr=nowStr.replaceAll("\n",signStr);
		return nowStr;
	}
	
	/**
	 * 判断字符组是否为空，
	 * @param str
	 * @return 空=true 非空=false
	 */
	public static boolean isEmpty(String str){
		if(str==null){
			return true;
		}
		if(str.trim().equals("")){
			return true;
		}
		return false;
	}
	
	
	public static long longFrom8Bytes(byte[] input, int offset, boolean littleEndian){
        if(offset <0 || offset+8>input.length)
            throw new IllegalArgumentException(String.format("less than 8 bytes from index %d  is insufficient for long",offset));
        long value=0;
        for(int  count=0;count<8;++count){
            int shift=(littleEndian?count:(7-count))<<3;
            value |=((long)0xff<< shift) & ((long)input[offset+count] << shift);
        }
        return value;
    }
	

    public static long stringToLong(String str){
    	try
    	{
	    	if(str==null||str.equals("")){
	    		return 0;
	    	}
	    	long value=Long.valueOf(str);
	    	return value;
    	}
    	catch(Exception ex){
    		return 0;
    	}
    }
	public static String maskNumString(String scn,int length){
		if(StringHelper.isEmpty(scn)){
			scn = "0";
		}
		StringBuilder sb = new StringBuilder();
		for(int i=scn.length();i<length;i++){
			sb.append("0");
		}
		sb.append(scn);
		return sb.toString();
	}
	/**
	 * 如果 scn为空 使用!填充 length长度
	 * 如果 scn不为空 使用0填充length长度
	 * @param scn 需要填充的字符串
	 * @param length 填充完成后 字符串的长度
	 * @return
	 */
	public static String maskNumString_ath(String scn,int length){
		String b_str="0";
		if(StringUtil.isEmpty(scn)){
			scn="!";
			b_str="!";
		}
		StringBuilder sb = new StringBuilder();
		for(int i=scn.length();i<length;i++){
			sb.append(b_str);
		}
		sb.append(scn);
		return sb.toString();
	}
	/**
	 * 判断字符串中是否包含中文
	 * @param str
	 * @return
	 * wz
	 */
	public static boolean isContainChinese(String str) {
		Pattern p = Pattern.compile("[\u4e00-\u9fa5]");
		if (p.matcher(str).find()) {
			return true;
		}
		return false;
	}
	/**
	 * 去除字符串所有空白字符
	 * @param str
	 * @return
	 */
	public static String deleteWhitespace(String str) {
		if (str == null || str.length() == 0) {
			return str;
		} else {
			int sz = str.length();
			char[] chs = new char[sz];
			int count = 0;

			for (int i = 0; i < sz; ++i) {
				char chr = str.charAt(i);
				if (!Character.isWhitespace(chr) && Constants.WHITE_SPACE_CHAR!=chr) {
					chs[count++] = chr;
				}
			}

			if (count == sz) {
				return str;
			} else {
				return new String(chs, 0, count);
			}
		}
	}

	/**
	 * 校验空白字符
	 * @param str
	 * @return
	 */
	public static boolean isBlank(String str) {
		int strLen;
		if (str != null && (strLen = str.length()) != 0) {
			for (int i = 0; i < strLen; ++i) {
				char chr = str.charAt(i);
				if (!Character.isWhitespace(chr) && Constants.WHITE_SPACE_CHAR!=chr) {
					return false;
				}
			}

			return true;
		} else {
			return true;
		}
	}

	/**
	 *
	 * @param str
	 * @return
	 * 如果包含中文的，去所有空格，如果不包含中文的，去首尾空格
	 */
	public static String removeAllSpace(String str){
		if (isBlank(str)) {
			return Constants.EMPTY_STR;
		}
		if (isContainChinese(str)) {// 含有中文
//			str = str.replaceAll("#", "");
			return deleteWhitespace(str);
		}
		return str.trim();
	}
	
	public static String fillString_front(String oriStr,String fillStr,int length){
		if(StringHelper.isEmpty(fillStr)){
			fillStr = " ";
		}
		if(StringHelper.isEmpty(oriStr)){
			oriStr = "";
		}
		StringBuilder sb = new StringBuilder();
		for(int i=oriStr.length();i<length;i++){
			sb.append(fillStr);
		}
		sb.append(oriStr);
		return sb.toString();
	}
	
	
	
	
	
}
