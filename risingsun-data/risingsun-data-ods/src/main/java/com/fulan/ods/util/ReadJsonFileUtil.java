package com.fulan.ods.util;

import org.apache.log4j.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

public class ReadJsonFileUtil {
	private static final Logger logger = Logger.getLogger(ReadJsonFileUtil.class);
	/**
	 * 读取JSON文件
	 * @param path 本地路径
	 * @return JSON字符串
	 */
	public static String ReadJsonFile(String path) {
		String laststr = "";
		BufferedReader reader = null;
		try {
			reader = new BufferedReader(new InputStreamReader(ReadJsonFileUtil.class.getClassLoader()
					.getResourceAsStream(path)));
			String tempString = null;
			while ((tempString = reader.readLine()) != null) {
				laststr = laststr + tempString;
			}
			reader.close();
		} catch (IOException e) {
			logger.error(e);
		} finally {
			if (reader != null) {
				try {
					reader.close();
				} catch (IOException el) {
					logger.error(el);
				}
			}
		}
		return laststr;
	}
}
