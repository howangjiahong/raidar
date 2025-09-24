package com.fulan.ads.test.common;

import com.fulan.core.base.util.PrintLogUtil;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

public class ReadJsonFile {
	
	/**
	 * 读取JSON文件
	 * @param path 本地路径
	 * @return JSON字符串
	 */
	public static String ReadJsonFile(String path) {
		PrintLogUtil.printLog("测试数据路径为:"+path);
		String laststr = "";
		BufferedReader reader = null;
		//System.out.println(path);
		try {
			reader = new BufferedReader(new InputStreamReader(ReadJsonFile.class.getClassLoader()
					.getResourceAsStream(path)));
			String tempString = null;
			// int line=1;
			while ((tempString = reader.readLine()) != null) {
				// System.out.println("line"+line+":"+tempString);
				laststr = laststr + tempString;
				// line++;
			}
			reader.close();
		} catch (IOException e) {
			e.printStackTrace();
		} finally {
			if (reader != null) {
				try {
					reader.close();
				} catch (IOException el) {
					el.printStackTrace();
				}
			}
		}
		return laststr;
	}
}
