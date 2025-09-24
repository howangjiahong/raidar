package com.fulan.ods.util;

import org.apache.log4j.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

public class ReadJsonFile {
	private static Logger logger = Logger.getLogger(ReadJsonFile.class);
	/**
	 * 读取JSON文件
	 * @param path 本地路径
	 * @return JSON字符串
	 */
	public static String ReadJsonFile(String path) {
		String laststr = "";
		BufferedReader reader = null;
		//PrintLogUtil.println(path);
		try {
			reader = new BufferedReader(new InputStreamReader(ReadJsonFile.class.getClassLoader()
					.getResourceAsStream(path)));
			String tempString = null;
			// int line=1;
			while ((tempString = reader.readLine()) != null) {
				// PrintLogUtil.println("line"+line+":"+tempString);
				laststr = laststr + tempString;
				// line++;
			}
			reader.close();
		} catch (IOException e) {
			logger.error(e.getMessage(), e);
		} finally {
			if (reader != null) {
				try {
					reader.close();
				} catch (IOException el) {
					logger.error(el.getMessage(), el);
				}
			}
		}
		return laststr;
	}
}
