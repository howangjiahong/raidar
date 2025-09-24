package com.fulan.hbase.pool;

import com.fulan.hbase.dao.HBaseConnection;

public class ConnectionGet {

//	private static HBaseConnectionPool pool;
	
//	static {
//		//初始化连接池
//		initPool();
//	}

	/**
	 * 获取一个空闲的Hbase 连接.<br>
	 * 如果没有空闲连接，则会阻塞等待 超时时间3秒
	 */
//	public static Connection getHbaseConnection() throws RuntimeException {
//		Connection conn = pool.getConnection();
//		return conn;
//	}
//
//	private static void initPool() {
//		PoolInitialization poolInit = new PoolInitialization();
//		pool = poolInit.genPool();
//	}
	
	/**
	 * 归还 Hbase 连接.<br> 
	 */
	public static boolean returnHbaseConnection(HBaseConnection conn) throws RuntimeException {
//		pool.returnConnection(conn);
		return true;
	}

}
