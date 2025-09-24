package com.fulan.monitor.Util;

import org.apache.commons.lang3.StringUtils;


import java.net.URL;
import java.net.URLDecoder;

/**
 * 
 * @author hubo
 *
 */
public class ClassLoaderUtil {
	private static ClassLoader loader = Thread.currentThread().getContextClassLoader();
	private static String classPath = "";

	static {
		if (loader == null) {
			loader = ClassLoader.getSystemClassLoader();
		}

		try {
			URL url = loader.getResource("");
			// get class path
			if (url != null) {
				classPath = url.getPath();
				classPath = URLDecoder.decode(classPath, "utf-8");
			}

			// 如果是jar包内的，则返回当前路径
			if (StringUtils.isEmpty(classPath) || classPath.contains(".jar!")) {
				classPath = System.getProperty("user.dir");
			}
		} catch (Throwable ex) {
			classPath = System.getProperty("user.dir");
		}
	}

	public static ClassLoader getLoader() {
		return loader;
	}

	public static String getClassPath() {
		return classPath;
	}
}
