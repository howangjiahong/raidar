package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.dao.HbaseOperation;

import java.util.Calendar;
import java.util.Date;
import java.util.Map;

/**
 * 获取汇率
 * @author Administrator
 *
 */
public class GetExchrateHandler extends AbstractSpecialHandler {
	String tableName= Constants.SOURCE_PARTION+"SYS0001_COD_DIC_EXCHANGE";
	@Override
	public String getHandlerName() {
		return "getExchrage";
	}
	@Override
	public String executeHandlerMethod(PhysicalRecord physicalRecord,
									   String[]... params) {
		String baseCurrency=params[0][0];
		String exchCurrency=params[1][0];
		String date=params[2][0];
		String exchrateStr=this.getExchangeBaseYear(baseCurrency, exchCurrency, date);
		if(StringUtil.isEmpty(exchrateStr)==false){
			return exchrateStr;
		}
		exchrateStr=this.getExchangeBaseMonth(baseCurrency, exchCurrency, date);
		if(StringUtil.isEmpty(exchrateStr)==false){
			return exchrateStr;
		}
		exchrateStr=this.getExchangeBaseDay(baseCurrency, exchCurrency, date);
		if(StringUtil.isEmpty(exchrateStr)==false){
			return exchrateStr;
		}
		return "1";
	}
	
	/**
	 * 根据年来获取汇率
	 * @param baseCurrency
	 * @param exchCurrency
	 * @param date
	 * @return
	 */
	private String getExchangeBaseYear(String baseCurrency,String exchCurrency,String date){
		Date requestDate= DateUtil.dateUnified(date);
		Date nowDate=DateUtil.getFirstTime(requestDate);
		Date currentYearFirstDay=DateUtil.getCurrentYearFirstDay(requestDate);
		String firstDay=DateUtil.formatDateToString(currentYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		Date nextYearFirstDay=DateUtil.getNextYearFirstDay(requestDate);
		String nextDay=DateUtil.formatDateToString(nextYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		String rowkey=baseCurrency+"|"+firstDay+"|"+nextDay+"|"+exchCurrency;
		String md5= Md5Utils.md5(rowkey).substring(0,6);
		rowkey=md5+"|"+rowkey;
		
		Map<String,String> map= HbaseOperation.getRowMap(tableName, rowkey);
		if(map==null||map.isEmpty()){
			return "";
		}
		String exchrate=map.get("exchrate");
		if(StringUtil.isEmpty(exchrate)){
			return "";
		}
		return exchrate;
	}
	/**
	 * 根据月来获取汇率
	 * @param baseCurrency
	 * @param exchCurrency
	 * @param date
	 * @return
	 */
	private String getExchangeBaseMonth(String baseCurrency,String exchCurrency,String date){
		Date requestDate=DateUtil.dateUnified(date);
		Date nowDate=DateUtil.getFirstTime(requestDate);
		Date currentYearFirstDay=DateUtil.getFirstDayOfMonth(requestDate);
		String firstDay=DateUtil.formatDateToString(currentYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		Date nextYearFirstDay=DateUtil.getNextMonth(requestDate);
		String nextDay=DateUtil.formatDateToString(nextYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		String rowkey=baseCurrency+"|"+firstDay+"|"+nextDay+"|"+exchCurrency;
		String md5=Md5Utils.md5(rowkey).substring(0,6);
		rowkey=md5+"|"+rowkey;
		
		Map<String,String> map=HbaseOperation.getRowMap(tableName, rowkey);
		if(map==null||map.isEmpty()){
			return "";
		}
		String exchrate=map.get("exchrate");
		if(StringUtil.isEmpty(exchrate)){
			return "";
		}
		return exchrate;
	}
	/**
	 * 根据天来获取汇率
	 * @param baseCurrency
	 * @param exchCurrency
	 * @param date
	 * @return
	 */
	private String getExchangeBaseDay(String baseCurrency,String exchCurrency,String date){
		Date requestDate=DateUtil.dateUnified(date);
		Date nowDate=DateUtil.getFirstTime(requestDate);
		Date currentYearFirstDay=nowDate;//DateUtil.getFirstDayOfMonth(requestDate);
		String firstDay=DateUtil.formatDateToString(currentYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		Date nextYearFirstDay=DateUtil.getNextDay(requestDate);
		String nextDay=DateUtil.formatDateToString(nextYearFirstDay, DateUtil.DEFAULT_DATE_FORMAT);
		
		String rowkey=baseCurrency+"|"+firstDay+"|"+nextDay+"|"+exchCurrency;
		String md5=Md5Utils.md5(rowkey).substring(0,6);
		rowkey=md5+"|"+rowkey;
		
		Map<String,String> map=HbaseOperation.getRowMap(tableName, rowkey);
		if(map==null||map.isEmpty()){
			return "";
		}
		String exchrate=map.get("exchrate");
		if(StringUtil.isEmpty(exchrate)){
			return "";
		}
		return exchrate;
	}
	public static Date getNextYearFirstDay(final Date nowDate) {
		Calendar returnCal = Calendar.getInstance();
		returnCal.setTime(nowDate);
		returnCal.set(Calendar.DATE, 1);// 设为当前月的1号
		returnCal.set(Calendar.MONTH, 0);// 设为当前月的1号
		returnCal.add(Calendar.YEAR, 1);
		return returnCal.getTime();
	}
}
