package com.fulan.core.base.util;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Properties;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

 

/**
 * 
 * @author hubo
 *
 */
public class ResourceUtil {
	private static final Logger logger = LoggerFactory.getLogger(ResourceUtil.class);
	private static final String[] DEFAULT_FILE_SEARCH_LOCATIONS = new String[]{"./","./config"};
	
	/**
	 * 哪个路劲先读取到就返回
	 * 
	 * 先读取启动程序的相对目录
	 * 
	 * 再读取类路劲下的目录的配置
	 * 
	 * 最后读取 getProperty("user.dir")目录下的配置
	 * 
	 * @param configPath
	 * @return
	 * @throws FileNotFoundException 
	 * @throws IOException
	 */
	public static InputStream getConfigPathAsStream(String... configPath) throws FileNotFoundException {
		for (String path : configPath) {
			// load from default search locations
			for (String searchLocation : DEFAULT_FILE_SEARCH_LOCATIONS) {
				File candidate = Paths.get(searchLocation, path).toFile();
				if (candidate.exists() && candidate.isFile() && candidate.canRead()) {
					logger.debug("Reading config from resource {}", candidate.getAbsolutePath());
					return new FileInputStream(candidate);
				}
			}
			URL url =ClassLoaderUtil.getLoader().getResource(path);
			if(url == null){
				url = ResourceUtil.class.getClassLoader().getResource(path);
			}
			if(url == null){
				url = ResourceUtil.class.getResource(path);
			}
			if (url != null) {
				InputStream in = getResourceAsStream(url);
				if (in != null) {
					logger.debug("Reading config from resource {}", url.getPath());
					return in;
				}
			}
			// load outside resource under current user path
			File candidate = new File(System.getProperty("user.dir"), path);
			if (candidate.exists() && candidate.isFile() && candidate.canRead()) {
				logger.debug("Reading config from resource {}", candidate.getAbsolutePath());
				return new FileInputStream(candidate);
			}
		}
		return null;
	}
	
	private static InputStream getResourceAsStream(URL url) {
		try {
			return url != null ? url.openStream() : null;
		} catch (IOException e) {
			return null;
		}
	}

	public static String getFileResourePath(String... configPath){
		for (String path : configPath) {
			for (String searchLocation : DEFAULT_FILE_SEARCH_LOCATIONS) {
				// load from default search locations
				File candidate = Paths.get(searchLocation, path).toFile();
				if (candidate.exists() && candidate.isFile() && candidate.canRead()) {
					logger.debug("Reading config from resource {}", candidate.getAbsolutePath());
					return candidate.getAbsolutePath();
				}
			}
			URL url =ClassLoaderUtil.getLoader().getResource(path);
			if(url == null){
				url = ResourceUtil.class.getClassLoader().getResource(path);
			}
			if(url == null){
				url = ResourceUtil.class.getResource(path);
			}
			if (url != null) {
				InputStream in = getResourceAsStream(url);
				if (in != null) {
					logger.debug("Reading config from resource {}", url.getPath());
					return url.getPath();
				}
			}
			// load outside resource under current user path
			File candidate = new File(System.getProperty("user.dir"), path);
			if (candidate.exists() && candidate.isFile() && candidate.canRead()) {
				logger.debug("Reading config from resource {}", candidate.getAbsolutePath());
				return candidate.getAbsolutePath();
			}
		}
		return null;
	}

	/**
	 * 读取Properties 配置文件，支持多路劲读取，哪个先读到就加载
	 * 
	 * @param defaults 默认的Properties
	 * @param configPath 配置路劲
	 * @return
	 */
	public static Properties loadPropertiesConfig(Properties defaults,String...configPath){
		Properties props = new Properties();
		if (defaults != null) {
			props.putAll(defaults);
		}
		InputStream in=null;
		try {
			in = getConfigPathAsStream(configPath);
			props.load(in);
		} catch (Exception e) {
			logger.error("load properties error! properties not find for path: {}",Arrays.toString(configPath));
		} finally {
			if (in != null) {
				try {
					in.close();
				} catch (IOException e) {
				}
			}
		}
		return props;
	}
	
	/**
	 * 缓冲流 多路劲读取json配置返回json串
	 * 
	 * @param configPath 配置路劲
	 * @return
	 */
	public static String loadJsonConfig(String...configPath){
//		BufferedReader reader = null;
		StringBuilder sb = new StringBuilder();

		try (BufferedReader reader = new BufferedReader(new InputStreamReader(getConfigPathAsStream(configPath)));){
			char[] buffer = new char[1024];
			int len = 0;
			while ((len = reader.read(buffer)) > 0) {
				sb.append(new String(buffer, 0, len));
			}
		} catch (Exception e) {
			PrintLogUtil.printErr(String.format("load source config from %s error", Arrays.toString(configPath)));
			logger.error(e.getMessage(), e);
		}
		return sb.toString();
	}
	
	public static void main(String[] args) {
		PrintLogUtil.println(loadPropertiesConfig(null,"/hobart.properties"));
	}
}
