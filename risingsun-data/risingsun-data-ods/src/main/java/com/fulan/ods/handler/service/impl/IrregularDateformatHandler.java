package com.fulan.ods.handler.service.impl;

import com.alibaba.fastjson.JSON;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.ods.handler.service.ISourceSpecialHandler;
import com.fulan.ods.source.config.enumeration.SpecialHandlerTypeEnum;
import com.fulan.ods.source.config.model.SourceTableSpecialHandlerConfig;
import com.google.common.base.Strings;
import org.apache.commons.lang3.StringUtils;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

// TODO: 2020/8/24 暂时未重构 wz 
public class IrregularDateformatHandler implements ISourceSpecialHandler {

	@Override
	public void execute(SourceTableSpecialHandlerConfig sourceTableSpecialHandlerConfig, Map<String, String> columnMap) {

		String[] configCols = sourceTableSpecialHandlerConfig.getCols();
		if (configCols==null||configCols.length==0) {
			return ;
		}

		IrregularDateformatHandler irr = new IrregularDateformatHandler();
		/*配置数组中，第一个为列名，第二个为需转的日期格式，第三个为正则表达式*/
		for (int i=0;i<configCols.length;i=i+3) {
			String colName = configCols[i];
			List<String> formatList = JSON.parseArray(configCols[i+1], String.class);
			List<String> patternList = JSON.parseArray(configCols[i+2], String.class);
			//存在日期两个字段拼接的情况 36系统,配置时以,号分隔
			String[] colNames = colName.toLowerCase().split(",");
			String colValue = "";
			if(colNames.length == 1){
				colValue = columnMap.get(colNames[0]) == null ? "" : columnMap.get(colNames[0]);
				colValue = irr.getDateFormat(configCols[i],colValue,formatList,patternList);
				columnMap.put(colName.toLowerCase(), colValue);
			}else{
				String oriColValue1 = columnMap.get(colNames[0]);
				String oriColValue2 = columnMap.get(colNames[1]);
				colValue = oriColValue1 + " " + oriColValue2;
				colValue = irr.getDateFormat(configCols[i],colValue,formatList,patternList);
				if(Strings.isNullOrEmpty(colValue)){
					columnMap.put(colNames[0], Constants.EMPTY_STR);
					columnMap.put(colNames[1], Constants.EMPTY_STR);
				}else{
					columnMap.put(colNames[0], colValue.substring(0,10));
					columnMap.put(colNames[1], colValue.substring(10).trim());
				}
			}
		}
	}

	@Override
	public String getHandlerName() {
		return SpecialHandlerTypeEnum.IRREGULAR_DATEFORMAT.getSpecialHandlerNameStr();
	}

	public String getDateFormat(String clums,String value,List<String> formatList,List<String> patternList){
		if(formatList==null||patternList==null||formatList.size()==0||patternList.size()==0||formatList.size()!=patternList.size())	return "";
		
		if(StringUtils.isBlank(value)||"null".equalsIgnoreCase(value)){
			return Constants.EMPTY_STR;
		}
		value=value.trim();
		//特殊数据 特殊处理
		if(value.startsWith("0000")){
			return Constants.EMPTY_STR;
		}else if(value.startsWith("9999")){
			return "9999-12-31 00:00:00.000";
		}
		
		SimpleDateFormat sdf = new SimpleDateFormat(DateUtil.DEFAULT_DATE_FORMAT3);
		DateUtil.setTimeZone(sdf);
		for(int i=0;i<patternList.size();i++){
				// 创建 Pattern 对象
		      Pattern pattern = Pattern.compile(patternList.get(i));
				if(pattern.matcher(value).matches()){
					SimpleDateFormat localsdf = new SimpleDateFormat(formatList.get(i));
					DateUtil.setTimeZone(localsdf);
					try {
						return sdf.format(localsdf.parse(value));
					} catch (ParseException e) {
						if (i==patternList.size()-1) {
							return value;
						}else{
							continue;
						}
					}
				}
		}
		//最后确认是否是标准日期格式，如果是标准日期格式，则不用转换。多用于hive数据重新转json导致的
		String[] s = {"^(\\d{4})-(\\d{1,2})-(\\d{1,2})\\s(\\d{1,2}):(\\d{1,2}):(\\d{1,2})\\.(\\d{1,3})\\D*$",
					  "^(\\d{4})-(\\d{1,2})-(\\d{1,2})\\s(\\d{1,2}):(\\d{1,2}):(\\d{1,2})\\D*$"};
		
		for(int i=0;i<s.length;i++){
			Pattern p = Pattern.compile(s[i]);
			if(p.matcher(value).matches()){
				return  value;
			}
		}
		return value;
	}
	
	
	public static boolean isContainChinese(String str) {
		
        Pattern p = Pattern.compile("[\u4e00-\u9fa5]");
        if (p.matcher(str).matches()) {
            return true;
        }
        return false;
    }
	
	private static boolean isContainEnglish(String date) {
		// {"JAN","FEB","MAR","APR","MAY","JUN","JUL","AUG","SEP","OCT","NOV","DEC"}
		Pattern p = Pattern.compile("[a-zA-Z]");
        if (p.matcher(date).matches()) {
        	return true;
        }
        return false;
	}

}
